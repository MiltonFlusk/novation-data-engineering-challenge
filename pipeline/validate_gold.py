"""
Independent Gold Layer Validation and Analytical Reporting.

Reads published Silver and Gold Delta tables without modifying
pipeline outputs.

Validation areas:
    1. Table availability
    2. Schema integrity
    3. Silver-to-Gold reconciliation
    4. Official challenge query validation
    5. Required-field completeness
    6. Primary-key uniqueness
    7. Business-rule validation
    8. Referential integrity
    9. Analytical reporting

Designed for the challenge runtime:
    - 2 GB memory
    - 2 CPUs
    - Network disabled
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F

from pipeline.config_loader import (
    load_pipeline_config,
    resolve_path,
)

from pipeline.spark_session import (
    create_spark_session,
    stop_spark_session,
)


# ---------------------------------------------------------------------------
# Expected schemas
# ---------------------------------------------------------------------------

EXPECTED_SCHEMAS = {
    "dim_customers": [
        ("customer_sk", "bigint"),
        ("customer_id", "string"),
        ("gender", "string"),
        ("province", "string"),
        ("income_band", "string"),
        ("segment", "string"),
        ("risk_score", "int"),
        ("kyc_status", "string"),
        ("age_band", "string"),
    ],

    "dim_accounts": [
        ("account_sk", "bigint"),
        ("account_id", "string"),
        ("customer_id", "string"),
        ("account_type", "string"),
        ("account_status", "string"),
        ("open_date", "date"),
        ("product_tier", "string"),
        ("digital_channel", "string"),
        ("credit_limit", "decimal(18,2)"),
        ("current_balance", "decimal(18,2)"),
        ("last_activity_date", "date"),
    ],

    "fact_transactions": [
        ("transaction_sk", "bigint"),
        ("transaction_id", "string"),
        ("account_sk", "bigint"),
        ("customer_sk", "bigint"),
        ("transaction_date", "date"),
        ("transaction_timestamp", "timestamp"),
        ("transaction_type", "string"),
        ("merchant_category", "string"),
        ("merchant_subcategory", "string"),
        ("amount", "decimal(18,2)"),
        ("currency", "string"),
        ("channel", "string"),
        ("province", "string"),
        ("dq_flag", "string"),
        ("ingestion_timestamp", "timestamp"),
    ],
}


# ---------------------------------------------------------------------------
# Required fields
# ---------------------------------------------------------------------------

REQUIRED_COLUMNS = {
    "dim_customers": [
        "customer_sk",
        "customer_id",
        "gender",
        "province",
        "income_band",
        "segment",
        "risk_score",
        "kyc_status",
        "age_band",
    ],

    "dim_accounts": [
        "account_sk",
        "account_id",
        "customer_id",
        "account_type",
        "account_status",
        "open_date",
        "product_tier",
        "digital_channel",
        "current_balance",
    ],

    "fact_transactions": [
        "transaction_sk",
        "transaction_id",
        "account_sk",
        "customer_sk",
        "transaction_date",
        "transaction_timestamp",
        "transaction_type",
        "amount",
        "currency",
        "channel",
        "ingestion_timestamp",
    ],
}


# ---------------------------------------------------------------------------
# Business rules
# ---------------------------------------------------------------------------

ALLOWED_VALUES = {
    "dim_customers": {
        "gender": {"M", "F", "NB", "UNKNOWN"},
        "kyc_status": {"VERIFIED", "PENDING", "FAILED"},
    },

    "dim_accounts": {
        "account_type": {"SAVINGS", "TRANSACTIONAL", "CREDIT"},
        "account_status": {
            "ACTIVE",
            "DORMANT",
            "CLOSED",
            "SUSPENDED",
        },
        "product_tier": {"BASIC", "STANDARD", "PREMIUM"},
    },

    "fact_transactions": {
        "transaction_type": {"DEBIT", "CREDIT", "FEE", "REVERSAL"},
        "channel": {"POS", "APP", "ATM", "EFT", "USSD", "INTERNAL"},
        "dq_flag": {
            "ORPHANED_ACCOUNT",
            "DUPLICATE_DEDUPED",
            "TYPE_MISMATCH",
            "DATE_FORMAT",
            "CURRENCY_VARIANT",
            "NULL_REQUIRED",
        },
    },
}

# ---------------------------------------------------------------------------
# Official challenge query expectations
# ---------------------------------------------------------------------------

EXPECTED_TRANSACTION_TYPES = {
    "DEBIT",
    "CREDIT",
    "FEE",
    "REVERSAL",
}

EXPECTED_PROVINCES = {
    "EASTERN CAPE",
    "FREE STATE",
    "GAUTENG",
    "KWAZULU-NATAL",
    "LIMPOPO",
    "MPUMALANGA",
    "NORTH WEST",
    "NORTHERN CAPE",
    "WESTERN CAPE",
}


# ---------------------------------------------------------------------------
# Validation reporting
# ---------------------------------------------------------------------------

RESULTS = []


def record_result(name, passed, detail=""):
    status = "PASS" if passed else "FAIL"

    RESULTS.append({
        "check": name,
        "status": status,
        "detail": detail,
    })

    print(f"[{status}] {name}")

    if detail:
        print(f"       {detail}")


def run_check(name, function):
    try:
        detail = function()
        record_result(name, True, detail or "")

    except Exception as exc:
        record_result(name, False, str(exc))


def assert_no_rows(df, message):
    if df.limit(1).count() > 0:
        raise ValueError(message)


# ---------------------------------------------------------------------------
# Schema validation
# ---------------------------------------------------------------------------

def validate_schema(df, table_name):
    expected = EXPECTED_SCHEMAS[table_name]

    actual = [
        (field.name, field.dataType.simpleString())
        for field in df.schema.fields
    ]

    if actual != expected:
        raise ValueError(
            f"Schema mismatch.\n"
            f"Expected: {expected}\n"
            f"Actual:   {actual}"
        )

    return f"{len(expected)} columns and data types verified"


# ---------------------------------------------------------------------------
# Record-count validation
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Record-count validation
# ---------------------------------------------------------------------------

def validate_record_counts(gold_tables, silver_tables):
    """
    Reconcile published Gold table counts against their Silver sources.

    No fixed historical row-count benchmarks are assumed because the
    challenge does not publish exact expected record counts.
    """

    counts = {}

    for name, gold_df in gold_tables.items():
        gold_count = gold_df.count()
        silver_count = silver_tables[name].count()

        counts[name] = gold_count

        if gold_count == silver_count:
            record_result(
                f"{name}: Silver-to-Gold row count",
                True,
                f"Gold={gold_count:,}; Silver={silver_count:,}",
            )
        else:
            record_result(
                f"{name}: Silver-to-Gold row count",
                False,
                f"Gold={gold_count:,}; Silver={silver_count:,}",
            )

    return counts


# ---------------------------------------------------------------------------
# Consolidated completeness and business-rule validation
# ---------------------------------------------------------------------------

def violation_count(condition):
    return F.coalesce(
        F.sum(
            F.when(condition, 1).otherwise(0)
        ),
        F.lit(0),
    )


def validate_table_quality(df, table_name):
    """
    Evaluate required-field completeness and business rules using
    one aggregate action per table.
    """

    expressions = {}
    check_descriptions = {}

    # Required-field null checks.

    for column in REQUIRED_COLUMNS[table_name]:
        alias = f"null_{column}"

        expressions[alias] = violation_count(
            F.col(column).isNull()
        )

        check_descriptions[alias] = (
            f"{table_name}: required field {column}"
        )

    # Allowed-value checks.

    for column, allowed in ALLOWED_VALUES.get(
        table_name, {}
    ).items():

        alias = f"invalid_{column}"

        normalized = F.upper(
            F.trim(F.col(column).cast("string"))
        )

        invalid_condition = (
            F.col(column).isNotNull()
            & ~normalized.isin(sorted(allowed))
        )

        expressions[alias] = violation_count(
            invalid_condition
        )

        check_descriptions[alias] = (
            f"{table_name}: allowed values for {column}"
        )

    # Customer risk-score validation.

    if table_name == "dim_customers":
        expressions["invalid_risk_score"] = violation_count(
            ~F.col("risk_score").between(1, 10)
        )

        check_descriptions["invalid_risk_score"] = (
            "dim_customers: risk-score range"
        )

    # Transaction currency validation.

    if table_name == "fact_transactions":
        expressions["invalid_currency"] = violation_count(
            F.col("currency").isNull()
            | (F.col("currency") != "ZAR")
        )

        check_descriptions["invalid_currency"] = (
            "fact_transactions: ZAR currency"
        )

    result = df.agg(
        *[
            expression.alias(alias)
            for alias, expression in expressions.items()
        ]
    ).first()

    for alias, description in check_descriptions.items():
        violations = int(result[alias] or 0)

        if violations == 0:
            record_result(
                description,
                True,
                "No violations found",
            )
        else:
            record_result(
                description,
                False,
                f"{violations:,} violating records",
            )


# ---------------------------------------------------------------------------
# Primary-key uniqueness
# ---------------------------------------------------------------------------

def validate_unique_key(df, column, table_name):
    duplicates = (
        df.groupBy(column)
        .count()
        .where(F.col("count") > 1)
    )

    assert_no_rows(
        duplicates,
        f"{table_name}.{column} contains duplicate values",
    )

    return f"{column} is unique"


# ---------------------------------------------------------------------------
# Referential integrity
# ---------------------------------------------------------------------------

def validate_referential_integrity(fact, accounts, customers):
    """
    Validate account/customer relationships and transaction
    relationships using a consolidated fact-table join.

    The account/customer lookup is built once and reused.
    """

    account_customer = (
        accounts.alias("a")
        .join(
            customers.alias("c"),
            F.col("a.customer_id") == F.col("c.customer_id"),
            "left",
        )
        .select(
            F.col("a.account_sk").alias("account_sk"),
            F.col("c.customer_sk").alias("expected_customer_sk"),
            F.col("c.province").alias("customer_province"),
        )
    )

    # Account -> Customer relationship.

    missing_customers = (
        accounts.alias("a")
        .join(
            customers.select("customer_id").alias("c"),
            F.col("a.customer_id") == F.col("c.customer_id"),
            "left_anti",
        )
    )

    assert_no_rows(
        missing_customers,
        "Accounts reference customers absent from dim_customers",
    )

    record_result(
        "Accounts -> Customers",
        True,
        "Every account references an existing customer",
    )

    # Join the fact table once to the account/customer lookup.

    joined = (
        fact.alias("f")
        .join(
            account_customer.alias("ac"),
            F.col("f.account_sk") == F.col("ac.account_sk"),
            "left",
        )
    )

    # Consolidate transaction relationship checks into one action.

    relationship_metrics = joined.agg(
        violation_count(
            F.col("ac.account_sk").isNull()
        ).alias("missing_account"),

        violation_count(
            F.col("ac.expected_customer_sk").isNull()
        ).alias("missing_linked_customer"),

        violation_count(
            F.col("ac.expected_customer_sk").isNotNull()
            & (
                F.col("f.customer_sk")
                != F.col("ac.expected_customer_sk")
            )
        ).alias("inconsistent_customer_key"),

        violation_count(
            F.col("f.province").isNotNull()
            & F.col("ac.customer_province").isNotNull()
            & (
                F.upper(F.trim(F.col("f.province")))
                != F.upper(F.trim(F.col("ac.customer_province")))
            )
        ).alias("province_mismatch"),
    ).first()

    relationship_checks = {
        "missing_account": (
            "Transactions -> Accounts",
            "Every transaction references an existing account",
        ),
        "missing_linked_customer": (
            "Transactions -> Customers",
            "Every transaction has a valid linked customer",
        ),
        "inconsistent_customer_key": (
            "Transaction account/customer key consistency",
            "Transaction surrogate keys match the linked account",
        ),
        "province_mismatch": (
            "Transaction/customer province consistency",
            "Transaction provinces agree with linked customers",
        ),
    }

    for metric, (name, description) in relationship_checks.items():
        violations = int(relationship_metrics[metric] or 0)

        if violations == 0:
            record_result(name, True, description)
        else:
            record_result(
                name,
                False,
                f"{violations:,} violating records",
            )

# ---------------------------------------------------------------------------
# Official challenge query validation
# ---------------------------------------------------------------------------

def account_province_distribution(accounts, customers):
    """
    Calculate distinct account counts by the linked customer's province.
    """

    return (
        accounts.alias("a")
        .join(
            customers.alias("c"),
            F.col("a.customer_id") == F.col("c.customer_id"),
            "inner",
        )
        .select(
            F.upper(
                F.trim(F.col("c.province"))
            ).alias("province"),
            F.col("a.account_id"),
        )
        .groupBy("province")
        .agg(
            F.countDistinct("account_id").alias("account_count")
        )
    )


def validate_official_queries(fact, accounts, customers):
    """
    Validate the published challenge query categories and aggregations.

    Exact hidden answer-key counts are not published, so this validates
    category coverage and the required aggregation structure rather
    than claiming answer-key reconciliation.
    """

    # Official Query 1: transaction volume by transaction type.

    observed_types = {
        row["transaction_type"]
        for row in (
            fact.select(
                F.upper(
                    F.trim(F.col("transaction_type"))
                ).alias("transaction_type")
            )
            .distinct()
            .collect()
        )
    }

    missing_types = EXPECTED_TRANSACTION_TYPES - observed_types
    unexpected_types = observed_types - EXPECTED_TRANSACTION_TYPES

    transaction_types_valid = (
        not missing_types and not unexpected_types
    )

    record_result(
        "Official Query 1: four recognised transaction types",
        transaction_types_valid,
        (
            f"Observed={sorted(str(value) for value in observed_types)}; "
            f"Missing={sorted(missing_types)}; "
            f"Unexpected={sorted(str(value) for value in unexpected_types)}"
        ),
    )

    # Official Query 3: account distribution across nine provinces.

    province_distribution = account_province_distribution(
        accounts,
        customers,
    )

    province_rows = province_distribution.collect()

    observed_provinces = {
        row["province"] for row in province_rows
    }

    missing_provinces = EXPECTED_PROVINCES - observed_provinces
    unexpected_provinces = observed_provinces - EXPECTED_PROVINCES

    province_valid = (
        len(observed_provinces) == 9
        and not missing_provinces
        and not unexpected_provinces
    )

    record_result(
        "Official Query 3: nine-province account distribution",
        province_valid,
        (
            f"Observed provinces={len(observed_provinces)}; "
            f"Missing={sorted(missing_provinces)}; "
            f"Unexpected={sorted(str(value) for value in unexpected_provinces)}"
        ),
    )

    print("\nOFFICIAL QUERY 3: ACCOUNT COUNTS BY PROVINCE")

    province_distribution.orderBy("province").show(
        truncate=False
    )
# ---------------------------------------------------------------------------
# Analytical reporting
# ---------------------------------------------------------------------------

def analytical_reporting(fact, accounts, customers):
    print("\n" + "=" * 75)
    print("GOLD LAYER ANALYTICAL REPORT")
    print("=" * 75)

    print("\n1. TRANSACTION VOLUME AND VALUE BY TYPE")

    (
        fact.groupBy("transaction_type")
        .agg(
            F.count("*").alias("transaction_count"),
            F.round(F.sum("amount"), 2).alias("total_amount"),
            F.round(F.avg("amount"), 2).alias("average_amount"),
        )
        .orderBy("transaction_type")
        .show(truncate=False)
    )

    print("\n2. TRANSACTION VOLUME BY CHANNEL")

    (
        fact.groupBy("channel")
        .agg(
            F.count("*").alias("transaction_count"),
            F.round(F.sum("amount"), 2).alias("total_amount"),
        )
        .orderBy(F.desc("transaction_count"))
        .show(truncate=False)
    )

    print("\n3. ACCOUNT DISTRIBUTION BY PROVINCE")

    (
        account_province_distribution(accounts, customers)
        .orderBy(F.desc("account_count"))
        .show(20, truncate=False)
    )

    print("\n4. ACCOUNT DISTRIBUTION BY ACCOUNT TYPE")

    (
        accounts.groupBy("account_type")
        .agg(
            F.count("*").alias("account_count"),
            F.round(
                F.avg("current_balance"), 2
            ).alias("average_balance"),
        )
        .orderBy("account_type")
        .show(truncate=False)
    )


# ---------------------------------------------------------------------------
# Main validation process
# ---------------------------------------------------------------------------

def main():
    RESULTS.clear()

    print("=" * 75)
    print("INDEPENDENT GOLD LAYER VALIDATION")
    print("=" * 75)

    spark = None

    try:
        config = load_pipeline_config()

        silver_path = resolve_path(
            config["output"]["silver_path"]
        )

        gold_path = resolve_path(
            config["output"]["gold_path"]
        )

        table_mapping = {
            "dim_customers": "customers",
            "dim_accounts": "accounts",
            "fact_transactions": "transactions",
        }

        spark = create_spark_session(
            "Gold Layer Independent Validation"
        )

        # ---------------------------------------------------------------
        # Read published Delta tables
        # ---------------------------------------------------------------

        gold_tables = {}
        silver_tables = {}

        print("\nLOADING PUBLISHED DELTA TABLES")

        for gold_name, silver_name in table_mapping.items():
            gold_table_path = gold_path / gold_name
            silver_table_path = silver_path / silver_name

            if not gold_table_path.is_dir():
                raise FileNotFoundError(
                    f"Gold table not found: {gold_table_path}"
                )

            if not silver_table_path.is_dir():
                raise FileNotFoundError(
                    f"Silver table not found: {silver_table_path}"
                )

            gold_tables[gold_name] = (
                spark.read.format("delta")
                .load(str(gold_table_path))
            )

            silver_tables[gold_name] = (
                spark.read.format("delta")
                .load(str(silver_table_path))
            )

        customers = gold_tables["dim_customers"]
        accounts = gold_tables["dim_accounts"]
        fact = gold_tables["fact_transactions"]

        # ---------------------------------------------------------------
        # Section 1: Schema integrity
        # ---------------------------------------------------------------

        print("\nSECTION 1: SCHEMA INTEGRITY")

        for name, df in gold_tables.items():
            run_check(
                f"{name}: exact schema",
                lambda df=df, name=name:
                    validate_schema(df, name),
            )

        # ---------------------------------------------------------------
        # Section 2: Record reconciliation
        # ---------------------------------------------------------------

        print("\nSECTION 2: SILVER-TO-GOLD RECONCILIATION")

        validate_record_counts(
            gold_tables,
            silver_tables,
        )

        # ---------------------------------------------------------------
        # Section 3: Required fields and business rules
        # ---------------------------------------------------------------

        print("\nSECTION 3: COMPLETENESS AND BUSINESS RULES")

        for name, df in gold_tables.items():
            validate_table_quality(df, name)

        # ---------------------------------------------------------------
        # Section 4: Primary-key uniqueness
        # ---------------------------------------------------------------

        print("\nSECTION 4: PRIMARY-KEY UNIQUENESS")

        unique_keys = {
            "dim_customers": [
                "customer_sk",
                "customer_id",
            ],
            "dim_accounts": [
                "account_sk",
                "account_id",
            ],
            "fact_transactions": [
                "transaction_sk",
                "transaction_id",
            ],
        }

        for name, keys in unique_keys.items():
            for key in keys:
                df = gold_tables[name]

                run_check(
                    f"{name}: unique {key}",
                    lambda df=df, key=key, name=name:
                        validate_unique_key(df, key, name),
                )

        # ---------------------------------------------------------------
        # Section 5: Referential integrity
        # ---------------------------------------------------------------

        print("\nSECTION 5: REFERENTIAL INTEGRITY")

        validate_referential_integrity(
            fact,
            accounts,
            customers,
        )

        # ---------------------------------------------------------------
        # Section 6: Official challenge query validation
        # ---------------------------------------------------------------

        print("\nSECTION 6: OFFICIAL CHALLENGE QUERY VALIDATION")

        validate_official_queries(
            fact,
            accounts,
            customers,
        )

        # ---------------------------------------------------------------
        # Section 7: Analytical reporting
        # ---------------------------------------------------------------

        print("\nSECTION 7: ANALYTICAL REPORTING")

        analytical_reporting(
            fact,
            accounts,
            customers,
        )

        # ---------------------------------------------------------------
        # Final report
        # ---------------------------------------------------------------

        print("\n" + "=" * 75)
        print("VALIDATION SUMMARY")
        print("=" * 75)

        passed = sum(
            result["status"] == "PASS"
            for result in RESULTS
        )

        failed = sum(
            result["status"] == "FAIL"
            for result in RESULTS
        )

        print(f"Total checks: {len(RESULTS)}")
        print(f"Passed:       {passed}")
        print(f"Failed:       {failed}")

        if failed:
            print("\nFAILED CHECKS:")

            for result in RESULTS:
                if result["status"] == "FAIL":
                    print(
                        f"- {result['check']}: "
                        f"{result['detail']}"
                    )

            print("\nGOLD VALIDATION FAILED")
            return 1

        print("\nALL GOLD VALIDATION CHECKS PASSED")
        return 0

    except Exception as exc:
        print(f"\nVALIDATION EXECUTION ERROR: {exc}")
        return 1

    finally:
        if spark is not None:
            stop_spark_session()


if __name__ == "__main__":
    sys.exit(main())