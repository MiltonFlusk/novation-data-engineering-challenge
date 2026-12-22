"""Build, validate, and publish the Nedbank challenge Gold layer.

Gold is built from the validated Silver Delta tables. Surrogate keys are
deterministic and stable across reruns because they are generated from
SHA-256 hashes of the corresponding natural keys. The existing Silver
DQ report is preserved; Gold metrics are added to it rather than
replacing its detailed metrics.
"""

import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F
from pyspark import StorageLevel
from pyspark.sql.types import DateType, StructType

from pipeline.config_loader import load_pipeline_config, resolve_path
from pipeline.spark_session import create_spark_session


CUSTOMER_COLUMNS = [
    "customer_sk", "customer_id", "gender", "province", "income_band",
    "segment", "risk_score", "kyc_status", "age_band",
]

ACCOUNT_COLUMNS = [
    "account_sk", "account_id", "customer_id", "account_type",
    "account_status", "open_date", "product_tier", "digital_channel",
    "credit_limit", "current_balance", "last_activity_date",
]

FACT_COLUMNS = [
    "transaction_sk", "transaction_id", "account_sk", "customer_sk",
    "transaction_date", "transaction_timestamp", "transaction_type",
    "merchant_category", "merchant_subcategory", "amount", "currency",
    "channel", "province", "dq_flag", "ingestion_timestamp",
]

VALID_DQ_FLAGS = {
    "ORPHANED_ACCOUNT",
    "DUPLICATE_DEDUPED",
    "TYPE_MISMATCH",
    "DATE_FORMAT",
    "CURRENCY_VARIANT",
    "NULL_REQUIRED",
}

VALID_TRANSACTION_TYPES = {"DEBIT", "CREDIT", "FEE", "REVERSAL"}
VALID_CHANNELS = {"POS", "APP", "ATM", "EFT", "USSD", "INTERNAL"}


# ---------------------------------------------------------------------------
# General helpers
# ---------------------------------------------------------------------------

def _timed(label, operation):
    started = time.monotonic()

    print(f"[GOLD] Starting {label}...", flush=True)

    result = operation()

    print(
        f"[PERFORMANCE] Gold {label}: "
        f"{time.monotonic() - started:.2f} seconds",
        flush=True,
    )

    return result

def _resolved_path(value):
    return Path(resolve_path(str(value)))


def _require_columns(df, names, table_name):
    missing = [name for name in names if name not in df.columns]
    if missing:
        raise ValueError(
            f"{table_name} is missing required Silver column(s): {missing}"
        )


def _column(df, name, data_type="string", alias=None):
    """Return a typed column, or a typed null for an optional absent field."""
    if name not in df.columns:
        return F.lit(None).cast(data_type)
    reference = F.col(f"{alias}.{name}") if alias else F.col(name)
    return reference.cast(data_type)


def _parse_date(expression):
    """Parse supported date representations without inventing replacement dates."""
    value = F.trim(expression.cast("string"))
    digits = F.regexp_extract(value, r"^([0-9]+)$", 1)

    epoch_timestamp = (
        F.when(
            F.length(digits) == 10,
            F.to_timestamp(F.from_unixtime(digits.cast("long"))),
        )
        .when(
            F.length(digits) == 13,
            F.to_timestamp(
                F.from_unixtime(
                    (digits.cast("long") / F.lit(1000)).cast("long")
                )
            ),
        )
    )

    return F.coalesce(
        F.to_date(value, "yyyy-MM-dd"),
        F.to_date(value, "dd/MM/yyyy"),
        F.to_date(value, "yyyy/MM/dd"),
        F.to_date(value, "dd-MM-yyyy"),
        F.to_date(value, "MM/dd/yyyy"),
        F.to_date(epoch_timestamp),
    )


def _stable_surrogate_key(df, natural_key, surrogate_key):
    """Create a deterministic, positive BIGINT from a SHA-256 natural-key hash.

    The first 15 hexadecimal characters form a 60-bit integer, which safely
    fits in a signed BIGINT. A uniqueness check follows every key generation.
    This avoids a single-partition global row_number window on multi-million-row
    transaction data while remaining stable for identical natural keys.
    """
    _require_columns(df, [natural_key], "Surrogate-key input")
    digest_prefix = F.substring(
        F.sha2(F.col(natural_key).cast("string"), 256), 1, 15
    )
    return df.withColumn(
        surrogate_key,
        F.conv(digest_prefix, 16, 10).cast("long"),
    )


def _assert_empty(df, message):
    sample = df.limit(5).collect()
    if sample:
        raise ValueError(f"{message}. Example row(s): {sample}")


def _assert_not_null(df, columns, table_name):
    _require_columns(df, columns, table_name)

    null_condition = None

    for name in columns:
        condition = F.col(name).isNull()
        null_condition = (
            condition
            if null_condition is None
            else null_condition | condition
        )

    _assert_empty(
        df.where(null_condition),
        f"{table_name} contains null values in required columns: "
        f"{columns}",
    )

def _assert_unique(df, column, table_name):
    _assert_empty(
        df.groupBy(column)
        .count()
        .where(F.col("count") > 1),
        f"{table_name}.{column} is not unique",
    )


def _assert_exact_columns(df, expected, table_name):
    if df.columns != expected:
        raise ValueError(
            f"{table_name} schema/order mismatch.\n"
            f"Expected: {expected}\n"
            f"Actual:   {df.columns}"
        )


def _assert_allowed_values(df, column, allowed, table_name):
    invalid = df.where(
        F.col(column).isNotNull()
        & ~F.upper(F.trim(F.col(column).cast("string"))).isin(sorted(allowed))
    )
    _assert_empty(
        invalid.select(column),
        f"{table_name}.{column} contains values outside {sorted(allowed)}",
    )


def _read_silver_delta(spark, path):
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(
            f"Required Silver Delta table not found: {path}")
    # Deliberately do not fall back to Parquet: a broken Delta table must fail
    # visibly rather than being mistaken for a valid Silver output.
    return spark.read.format("delta").load(str(path))


def _assert_natural_key(df, key, table_name):
    _assert_not_null(df, [key], table_name)
    _assert_unique(df, key, table_name)


# ---------------------------------------------------------------------------
# Customer dimension
# ---------------------------------------------------------------------------


def build_dim_customers(customers, pipeline_run_date, bronze_customers=None):
    _require_columns(
        customers,
        [
            "customer_id", "gender", "province", "income_band", "segment",
            "risk_score", "kyc_status",
        ],
        "Silver customers",
    )
    dob_column = next(
        (name for name in ("dob", "date_of_birth") if name in customers.columns),
        None,
    )
    if dob_column is None:
        raise ValueError("Silver customers must contain dob or date_of_birth.")

    _assert_natural_key(customers, "customer_id", "Silver customers")

    dob = _parse_date(F.col(dob_column))
    if bronze_customers is not None:
        bronze_dob_column = next(
            (name for name in ("dob", "date_of_birth")
             if name in bronze_customers.columns),
            None,
        )
        if bronze_dob_column is not None:
            _require_columns(bronze_customers, [
                             "customer_id"], "Bronze customers")
            _assert_natural_key(
                bronze_customers, "customer_id", "Bronze customers")
            raw_dobs = bronze_customers.select(
                F.col("customer_id").cast("string").alias(
                    "_bronze_customer_id"),
                F.col(bronze_dob_column).alias("_bronze_dob"),
            )
            staged_customers = customers.join(
                raw_dobs,
                customers.customer_id.cast(
                    "string") == raw_dobs._bronze_customer_id,
                "left",
            ).drop("_bronze_customer_id")
            dob = F.coalesce(dob, _parse_date(F.col("_bronze_dob")))
        else:
            staged_customers = customers
    else:
        staged_customers = customers

    age_years = F.floor(
        F.datediff(F.lit(pipeline_run_date).cast(DateType()), dob)
        / F.lit(365.25)
    )

    staged = staged_customers.withColumn(
        "_dob_date", dob).withColumn("_age", age_years)
    staged = staged.withColumn(
        "age_band",
        F.when(F.col("_age").between(18, 25), F.lit("18-25"))
        .when(F.col("_age").between(26, 35), F.lit("26-35"))
        .when(F.col("_age").between(36, 45), F.lit("36-45"))
        .when(F.col("_age").between(46, 55), F.lit("46-55"))
        .when(F.col("_age").between(56, 64), F.lit("56-65"))
        .when(F.col("_age") >= 65, F.lit("65+"))
        .otherwise(F.lit(None).cast("string")),
    )

    result = _stable_surrogate_key(staged, "customer_id", "customer_sk").select(
        F.col("customer_sk").cast("long").alias("customer_sk"),
        F.col("customer_id").cast("string").alias("customer_id"),
        F.upper(F.trim(F.col("gender").cast("string"))).alias("gender"),
        F.upper(F.trim(F.col("province").cast("string"))).alias("province"),
        F.col("income_band").cast("string").alias("income_band"),
        F.col("segment").cast("string").alias("segment"),
        F.col("risk_score").cast("int").alias("risk_score"),
        F.upper(F.trim(F.col("kyc_status").cast("string"))).alias("kyc_status"),
        F.col("age_band").cast("string").alias("age_band"),
    )

    _assert_exact_columns(result, CUSTOMER_COLUMNS, "dim_customers")
    _assert_not_null(result, CUSTOMER_COLUMNS, "dim_customers")
    _assert_unique(result, "customer_id", "dim_customers")
    _assert_unique(result, "customer_sk", "dim_customers")
    _assert_allowed_values(
        result, "gender", {"M", "F", "NB", "UNKNOWN"}, "dim_customers"
    )
    _assert_allowed_values(
        result, "kyc_status", {"VERIFIED", "PENDING", "FAILED"},
        "dim_customers",
    )
    _assert_empty(
        result.where(~F.col("risk_score").between(1, 10)),
        "dim_customers.risk_score must be between 1 and 10",
    )
    return result


# ---------------------------------------------------------------------------
# Account dimension
# ---------------------------------------------------------------------------


def build_dim_accounts(accounts, dim_customers, bronze_accounts=None):
    _require_columns(
        accounts,
        [
            "account_id", "account_type", "account_status", "open_date",
            "product_tier", "digital_channel", "current_balance",
        ],
        "Silver accounts",
    )
    customer_reference = next(
        (name for name in ("customer_ref", "customer_id") if name in accounts.columns),
        None,
    )
    if customer_reference is None:
        raise ValueError(
            "Silver accounts must contain customer_ref or customer_id.")

    _assert_natural_key(accounts, "account_id", "Silver accounts")

    staged = accounts.withColumn(
        "customer_id", F.col(customer_reference).cast("string")
    )
    _assert_not_null(
        staged, ["account_id", "customer_id"], "Silver accounts"
    )

    missing_customers = staged.select("customer_id").join(
        dim_customers.select("customer_id"), "customer_id", "left_anti"
    )
    _assert_empty(
        missing_customers,
        "Silver accounts contain customer references absent from dim_customers",
    )

    open_date = _parse_date(F.col("open_date"))
    if bronze_accounts is not None and "open_date" in bronze_accounts.columns:
        # Silver is authoritative for accepted account rows. If its date parser
        # yielded null, recover the original value from the matching Bronze row
        # and parse it with the same explicit format list. Never fabricate dates.
        _require_columns(bronze_accounts, ["account_id"], "Bronze accounts")
        raw_accounts = bronze_accounts.select(
            F.col("account_id").cast("string").alias("_bronze_account_id"),
            F.col("open_date").alias("_bronze_open_date"),
        )
        raw_open_dates = raw_accounts.groupBy("_bronze_account_id").agg(
            F.first("_bronze_open_date", ignorenulls=True).alias(
                "_bronze_open_date")
        )
        staged = staged.join(
            raw_open_dates,
            staged.account_id.cast(
                "string") == raw_open_dates._bronze_account_id,
            "left",
        ).drop("_bronze_account_id")
        open_date = F.coalesce(
            open_date,
            _parse_date(F.col("_bronze_open_date")),
        )

    last_activity_date = (
        _parse_date(F.col("last_activity_date"))
        if "last_activity_date" in staged.columns
        else F.lit(None).cast("date")
    )

    result = _stable_surrogate_key(staged, "account_id", "account_sk").select(
        F.col("account_sk").cast("long").alias("account_sk"),
        F.col("account_id").cast("string").alias("account_id"),
        F.col("customer_id").cast("string").alias("customer_id"),
        F.upper(F.trim(F.col("account_type").cast("string"))
                ).alias("account_type"),
        F.upper(F.trim(F.col("account_status").cast("string"))
                ).alias("account_status"),
        open_date.cast("date").alias("open_date"),
        F.upper(F.trim(F.col("product_tier").cast("string"))
                ).alias("product_tier"),
        F.col("digital_channel").cast("string").alias("digital_channel"),
        _column(staged, "credit_limit", "decimal(18,2)").alias("credit_limit"),
        F.col("current_balance").cast(
            "decimal(18,2)").alias("current_balance"),
        last_activity_date.cast("date").alias("last_activity_date"),
    )

    _assert_exact_columns(result, ACCOUNT_COLUMNS, "dim_accounts")
    _assert_not_null(
        result,
        [
            "account_sk", "account_id", "customer_id", "account_type",
            "account_status", "open_date", "product_tier", "digital_channel",
            "current_balance",
        ],
        "dim_accounts",
    )
    _assert_unique(result, "account_id", "dim_accounts")
    _assert_unique(result, "account_sk", "dim_accounts")
    _assert_allowed_values(
        result, "account_type", {"SAVINGS", "TRANSACTIONAL", "CREDIT"},
        "dim_accounts",
    )
    _assert_allowed_values(
        result, "account_status", {"ACTIVE", "DORMANT", "CLOSED", "SUSPENDED"},
        "dim_accounts",
    )
    _assert_allowed_values(
        result, "product_tier", {"BASIC", "STANDARD", "PREMIUM"},
        "dim_accounts",
    )
    return result


# ---------------------------------------------------------------------------
# Transaction fact
# ---------------------------------------------------------------------------


def _transaction_timestamp(date_expression, time_expression):
    date_text = F.date_format(date_expression, "yyyy-MM-dd")
    time_text = F.trim(time_expression.cast("string"))

    # Normalise single-digit hours, e.g. 9:05 -> 09:05.
    time_text = F.when(
        time_text.rlike(r"^\d:\d{2}(:\d{2})?$"),
        F.concat(F.lit("0"), time_text),
    ).otherwise(time_text)

    combined = F.concat_ws(" ", date_text, time_text)

    return F.coalesce(
        F.try_to_timestamp(
            combined, F.lit("yyyy-MM-dd HH:mm:ss")
        ),
        F.try_to_timestamp(
            combined, F.lit("yyyy-MM-dd HH:mm")
        ),
    )


def _transaction_province(source):
    if "location" in source.columns:
        location_type = source.schema["location"].dataType
        if isinstance(location_type, StructType) and "province" in location_type.fieldNames():
            return F.upper(F.trim(F.col("t.location.province").cast("string")))
    if "province" in source.columns:
        return F.upper(F.trim(F.col("t.province").cast("string")))
    return F.lit(None).cast("string")


def build_fact_transactions(transactions, dim_accounts, dim_customers):
    _require_columns(
        transactions,
        [
            "transaction_id", "account_id", "transaction_date",
            "transaction_time", "transaction_type", "amount", "channel",
            "ingestion_timestamp",
        ],
        "Silver transactions",
    )
    _timed(
        "fact input natural-key validation",
        lambda: _assert_natural_key(
            transactions, "transaction_id", "Silver transactions"
        ),
    )

    accounts_lookup = dim_accounts.select(
        "account_id", "account_sk", "customer_id"
    ).alias("a")
    customers_lookup = dim_customers.select(
        "customer_id", "customer_sk", "province"
    ).alias("c")

    joined = (
        transactions.alias("t")
        .join(
            accounts_lookup,
            F.col("t.account_id") == F.col("a.account_id"),
            "left",
        )
        .join(
            customers_lookup,
            F.col("a.customer_id") == F.col("c.customer_id"),
            "left",
        )
    )

    tx_date = _parse_date(F.col("t.transaction_date"))
    tx_timestamp = _transaction_timestamp(
        tx_date,
        F.col("t.transaction_time"),
    )
    tx_province = _transaction_province(transactions)
    dq_flag = _column(transactions, "dq_flag", alias="t")

    missing_account_condition = F.col("a.account_sk").isNull()

    missing_customer_condition = F.col("c.customer_sk").isNull()

    province_mismatch_condition = (
        tx_province.isNotNull()
        & F.col("c.province").isNotNull()
        & (
            tx_province
            != F.upper(F.trim(F.col("c.province")))
        )
    )

    invalid_dq_flag_condition = (
        dq_flag.isNotNull()
        & ~F.upper(F.trim(dq_flag)).isin(
            sorted(VALID_DQ_FLAGS)
        )
    )

    validation_counts = _timed(
        "fact joined-reference validation",
        lambda: (
            joined.agg(
                F.count(
                    F.when(missing_account_condition, 1)
                ).alias("missing_accounts"),

                F.count(
                    F.when(missing_customer_condition, 1)
                ).alias("missing_customers"),

                F.count(
                    F.when(province_mismatch_condition, 1)
                ).alias("province_mismatches"),

                F.count(
                    F.when(invalid_dq_flag_condition, 1)
                ).alias("invalid_dq_flags"),
            )
            .first()
            .asDict()
        ),
    )

    validation_errors = {
        "missing_accounts": (
            "Silver transactions reference accounts absent from dim_accounts"
        ),
        "missing_customers": (
            "Silver transactions reference customers absent from dim_customers"
        ),
        "province_mismatches": (
            "Transaction location province differs from the linked customer's province"
        ),
        "invalid_dq_flags": (
            "Silver transactions contain an unrecognised dq_flag"
        ),
    }

    for check_name, error_message in validation_errors.items():
        error_count = validation_counts[check_name]

        if error_count:
            raise ValueError(
                f"{error_message}. "
                f"Found {error_count:,} affected rows."
            )

    merchant_subcategory = (
        F.col("t.merchant_subcategory").cast("string")
        if "merchant_subcategory" in transactions.columns
        else F.lit(None).cast("string")
    )

    result = joined.select(
        F.col("t.transaction_id").cast("string").alias("transaction_id"),
        F.col("a.account_sk").cast("long").alias("account_sk"),
        F.col("c.customer_sk").cast("long").alias("customer_sk"),
        tx_date.cast("date").alias("transaction_date"),
        tx_timestamp.cast("timestamp").alias("transaction_timestamp"),
        F.upper(F.trim(F.col("t.transaction_type").cast("string"))
                ).alias("transaction_type"),
        _column(transactions, "merchant_category",
                alias="t").alias("merchant_category"),
        merchant_subcategory.alias("merchant_subcategory"),
        F.col("t.amount").cast("decimal(18,2)").alias("amount"),
        F.lit("ZAR").cast("string").alias("currency"),
        F.upper(F.trim(F.col("t.channel").cast("string"))).alias("channel"),
        tx_province.alias("province"),
        F.upper(F.trim(dq_flag)).alias("dq_flag"),
        F.col("t.ingestion_timestamp").cast(
            "timestamp").alias("ingestion_timestamp"),
    )

    result = _stable_surrogate_key(
        result, "transaction_id", "transaction_sk"
    ).select(*FACT_COLUMNS)

    _assert_exact_columns(result, FACT_COLUMNS, "fact_transactions")
    result = result.persist(StorageLevel.DISK_ONLY)

    _timed(
        "fact output required-field validation",
        lambda: _assert_not_null(
            result,
            [
                "transaction_sk", "transaction_id", "account_sk", "customer_sk",
                "transaction_date", "transaction_timestamp", "transaction_type",
                "amount", "currency", "channel", "ingestion_timestamp",
            ],
            "fact_transactions",
        ),
    )

    _timed(
        "fact output transaction-id uniqueness",
        lambda: _assert_unique(result, "transaction_id", "fact_transactions"),
    )

    _timed(
        "fact output surrogate-key uniqueness",
        lambda: _assert_unique(result, "transaction_sk", "fact_transactions"),
    )

    _timed(
        "fact output transaction-type validation",
        lambda: _assert_allowed_values(
            result, "transaction_type", VALID_TRANSACTION_TYPES, "fact_transactions"
        ),
    )

    _timed(
        "fact output channel validation",
        lambda: _assert_allowed_values(
            result, "channel", VALID_CHANNELS, "fact_transactions"
        ),
    )

    _timed(
        "fact output currency validation",
        lambda: _assert_empty(
            result.where(F.col("currency") != "ZAR"),
            "fact_transactions contains a currency other than ZAR",
        ),
    )
    return result


# ---------------------------------------------------------------------------
# DQ report update and Delta publication
# ---------------------------------------------------------------------------


def _update_existing_dq_report(report_path, gold_counts):
    """Preserve Silver DQ metrics and update Gold record counts."""

    if not report_path.exists():
        raise FileNotFoundError(
            f"Silver DQ report not found: {report_path}. "
            "Run/validate Silver before Gold; Gold will not create a replacement "
            "that discards the Silver issue metrics."
        )

    with report_path.open("r", encoding="utf-8") as handle:
        report = json.load(handle)

    if not isinstance(report, dict):
        raise ValueError(
            f"DQ report must contain a JSON object: {report_path}"
        )

    report["gold_layer_record_counts"] = gold_counts

    temporary_path = report_path.with_suffix(
        report_path.suffix + ".tmp"
    )

    with temporary_path.open("w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=4)
        handle.write("\n")

    temporary_path.replace(report_path)

    print(
        f"Updated Gold record counts in DQ report: {report_path}",
        flush=True,
    )

def _write_delta(df, path, table_name):
    print(f"Writing {table_name} -> {path}")
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("compression", "snappy")
        .save(str(path))
    )
    print(f"Published {table_name}.")


def run_provisioning():
    started = time.monotonic()
    pipeline_run_date = datetime.now(timezone.utc).date().isoformat()

    print("=" * 68)
    print("STARTING GOLD PROVISIONING")
    print("=" * 68)

    config = load_pipeline_config()
    spark = create_spark_session()
    fact_transactions = None

    try:
        output_config = config["output"]
        silver_path = _resolved_path(output_config["silver_path"])
        bronze_path = _resolved_path(output_config["bronze_path"])
        gold_path = _resolved_path(output_config["gold_path"])
        report_path = _resolved_path(output_config["dq_report_path"])
        if not report_path.is_file():
            raise FileNotFoundError(
                f"Silver DQ report not found: {report_path}. "
                "Run/validate Silver before Gold."
            )

        accounts = _read_silver_delta(spark, silver_path / "accounts")
        bronze_accounts = _read_silver_delta(spark, bronze_path / "accounts")
        customers = _read_silver_delta(spark, silver_path / "customers")
        bronze_customers = _read_silver_delta(spark, bronze_path / "customers")
        transactions = _read_silver_delta(spark, silver_path / "transactions")

        silver_counts = {}

        for table_name, dataframe in [
            ("accounts", accounts),
            ("customers", customers),
            ("transactions", transactions),
        ]:
            count_started = time.monotonic()

            print(
                f"Starting Silver {table_name} count...",
                flush=True,
            )

            silver_counts[table_name] = int(dataframe.count())

            count_duration = time.monotonic() - count_started

            print(
                f"[PERFORMANCE] Silver {table_name} count: "
                f"{count_duration:.2f} seconds",
                flush=True,
            )
        print(
            "Validated Silver inputs: "
            f"accounts={silver_counts['accounts']:,}; "
            f"customers={silver_counts['customers']:,}; "
            f"transactions={silver_counts['transactions']:,}"
        )

        # Build and validate every table before publishing any Gold output.
        dim_customers = _timed(
            "build dim_customers",
            lambda: build_dim_customers(
                customers,
                pipeline_run_date,
                bronze_customers=bronze_customers,
            ),
        )

        dim_accounts = _timed(
            "build dim_accounts",
            lambda: build_dim_accounts(
                accounts,
                dim_customers,
                bronze_accounts=bronze_accounts,
            ),
        )

        fact_transactions = _timed(
            "build fact_transactions",
            lambda: build_fact_transactions(
                transactions,
                dim_accounts,
                dim_customers,
            ),
        )

        _timed(
            "validate fact account references",
            lambda: _assert_empty(
                fact_transactions.join(
                    dim_accounts.select("account_sk"),
                    "account_sk",
                    "left_anti",
                ),
                "fact_transactions contains account_sk values absent from dim_accounts",
            ),
        )

        _timed(
            "validate fact customer references",
            lambda: _assert_empty(
                fact_transactions.join(
                    dim_customers.select("customer_sk"),
                    "customer_sk",
                    "left_anti",
                ),
                "fact_transactions contains customer_sk values absent from dim_customers",
            ),
        )

        _timed(
            "validate account customer references",
            lambda: _assert_empty(
                dim_accounts.join(
                    dim_customers.select("customer_id"),
                    "customer_id",
                    "left_anti",
                ),
                "dim_accounts contains customer_id values absent from dim_customers",
            ),
        )
        gold_counts = {
            "dim_customers": _timed(
                "count dim_customers",
                lambda: int(dim_customers.count()),
            ),
            "dim_accounts": _timed(
                "count dim_accounts",
                lambda: int(dim_accounts.count()),
            ),
            "fact_transactions": _timed(
                "count fact_transactions",
                lambda: int(fact_transactions.count()),
            ),
        }

        # The Gold row counts must reconcile to the accepted Silver records.
        expected_counts = {
            "dim_customers": silver_counts["customers"],
            "dim_accounts": silver_counts["accounts"],
            "fact_transactions": silver_counts["transactions"],
        }
        if gold_counts != expected_counts:
            raise ValueError(
                "Gold/Silver record-count reconciliation failed. "
                f"Expected {expected_counts}; got {gold_counts}."
            )

        gold_path.mkdir(parents=True, exist_ok=True)

        _timed(
            "write dim_customers",
            lambda: _write_delta(
                dim_customers,
                gold_path / "dim_customers",
                "dim_customers",
            ),
        )

        _timed(
            "write dim_accounts",
            lambda: _write_delta(
                dim_accounts,
                gold_path / "dim_accounts",
                "dim_accounts",
            ),
        )

        _timed(
            "write fact_transactions",
            lambda: _write_delta(
                fact_transactions,
                gold_path / "fact_transactions",
                "fact_transactions",
            ),
        )

        duration = int(time.monotonic() - started)
        _update_existing_dq_report(
            report_path,
            gold_counts,
        )

        print("=" * 68)
        print("GOLD PROVISIONING COMPLETED")
        print(f"Gold record counts: {gold_counts}")
        print(f"Execution time: {duration} seconds")
        print("=" * 68)

    finally:
        if fact_transactions is not None:
            fact_transactions.unpersist(blocking=True)

        spark.stop()


if __name__ == "__main__":
    run_provisioning()
