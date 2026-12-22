"""
Silver transformation pipeline.

Responsibilities:
1. Read Bronze Delta tables.
2. Standardise data types and source variations.
3. Resolve duplicate transactions deterministically.
4. Validate referential integrity.
5. Separate valid and quarantined records.
6. Preserve excluded duplicate transactions in an audit table.
7. Produce a machine-readable data-quality report.

All transformations use Spark DataFrames. No large dataset is
collected into Python or converted to Pandas.

Performance notes:
- Customer and account lineages are persisted with DISK_ONLY.
- Ranked transactions are materialised to temporary Parquet storage
  to avoid Spark cached-batch memory pressure.
- Every write and every DQ aggregation is timed ([PERFORMANCE] lines).
"""

from __future__ import annotations

import json
import shutil
import time
from uuid import uuid4
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from pipeline.config_loader import (
    get_data_root,
    get_pipeline_config_path,
    load_dq_rules,
    load_pipeline_config,
    resolve_path,
)

from pipeline.spark_session import (
    create_spark_session,
    stop_spark_session,
)


# ============================================================
# CONSTANTS
# ============================================================

DQ_CODES = [
    "DUPLICATE_DEDUPED",
    "ORPHANED_ACCOUNT",
    "TYPE_MISMATCH",
    "DATE_FORMAT",
    "CURRENCY_VARIANT",
    "NULL_REQUIRED",
]

FATAL_DQ_CODES = [
    "ORPHANED_ACCOUNT",
    "TYPE_MISMATCH",
    "NULL_REQUIRED",
]

DECIMAL_TYPE = DecimalType(18, 2)

PERSIST_LEVEL = StorageLevel.DISK_ONLY


# ============================================================
# GENERAL HELPERS
# ============================================================

@contextmanager
def timed(label: str):
    """Time any block of work and print the duration."""
    start_time = time.perf_counter()
    try:
        yield
    finally:
        elapsed = time.perf_counter() - start_time
        print(
            f"[PERFORMANCE] {label}: {elapsed:.2f} seconds",
            flush=True,
        )


def timed_first(label: str, dataframe: DataFrame):
    """Execute a Spark action (.first()) and report its duration."""
    with timed(label):
        return dataframe.first()


def require_columns(
    df: DataFrame,
    required_columns: list[str],
    dataset_name: str,
) -> None:
    """Fail clearly if an expected source column is missing."""

    missing = sorted(
        set(required_columns) - set(df.columns)
    )

    if missing:
        raise ValueError(
            f"{dataset_name} is missing required columns: {missing}"
        )


def assert_unique(
    df: DataFrame,
    key: str,
    dataset_name: str,
) -> None:
    """
    Check uniqueness of a natural key.

    Null keys are excluded because they are handled separately
    by the data-quality process.
    """

    with timed(f"assert_unique {dataset_name}"):
        duplicate = (
            df
            .filter(F.col(key).isNotNull())
            .groupBy(key)
            .count()
            .filter(F.col("count") > 1)
            .limit(1)
            .collect()
        )

    if duplicate:
        raise ValueError(
            f"{dataset_name} contains duplicate values for {key}. "
            f"Example: {duplicate[0][key]}"
        )


def clean_text(column_name: str):
    """Trim strings and convert empty strings to null."""

    value = F.trim(F.col(column_name).cast("string"))

    return F.when(
        value == "",
        F.lit(None).cast("string"),
    ).otherwise(value)


def parse_date(raw_column):
    """
    Parse supported date representations safely.

    Supported formats:
    - ISO: YYYY-MM-DD
    - Slash: DD/MM/YYYY
    - Unix timestamp: positive or negative seconds since epoch

    Numeric strings are explicitly excluded from generic date parsing
    to prevent Spark interpreting them as extended calendar years.
    """

    raw = F.trim(raw_column.cast("string"))

    iso_date = F.when(
        raw.rlike(r"^\d{4}-\d{2}-\d{2}$"),
        F.to_date(raw, "yyyy-MM-dd"),
    )

    slash_date = F.when(
        raw.rlike(r"^\d{2}/\d{2}/\d{4}$"),
        F.to_date(raw, "dd/MM/yyyy"),
    )

    unix_date = F.when(
        raw.rlike(r"^-?\d{1,10}$"),
        F.to_date(
            F.from_unixtime(raw.cast("long"))
        ),
    )

    return F.coalesce(
        iso_date,
        slash_date,
        unix_date,
    )


def is_date_variant(raw_column, parsed_column):
    """Identify successfully parsed non-ISO date representations."""

    raw = F.trim(raw_column.cast("string"))

    return (
        raw.isNotNull()
        & (raw != "")
        & parsed_column.isNotNull()
        & (
            raw
            != F.date_format(parsed_column, "yyyy-MM-dd")
        )
    )


def is_blank(column_name: str):
    """Return a condition identifying null or blank values."""

    value = F.trim(F.col(column_name).cast("string"))

    return (
        F.col(column_name).isNull()
        | (value == "")
    )


def decimal_expression(raw_column):
    """
    Convert decimal strings to DECIMAL(18,2).

    Recognised Rand prefixes are removed before conversion.
    """

    cleaned = F.regexp_replace(
        F.trim(raw_column.cast("string")),
        r"^[Rr]\s*",
        "",
    )

    return cleaned.cast(DECIMAL_TYPE)


def null_safe(condition):
    """Treat a NULL condition as False so no row escapes both outputs."""
    return F.coalesce(condition, F.lit(False))


def add_dq_flags(
    df: DataFrame,
    conditions: list[tuple[str, object]],
) -> DataFrame:
    """
    Attach all applicable DQ codes to each record.

    dq_flags stores every applicable issue.
    dq_flag stores the first issue according to the
    defined priority order for downstream Gold compatibility.
    """

    expressions = [
        F.when(condition, F.lit(code))
        for code, condition in conditions
    ]

    flags = F.filter(
        F.array(*expressions),
        lambda value: value.isNotNull(),
    )

    return (
        df
        .withColumn("dq_flags", flags)
        .withColumn(
            "dq_flag",
            F.when(
                F.size(F.col("dq_flags")) > 0,
                F.element_at(F.col("dq_flags"), 1),
            ).otherwise(F.lit(None).cast("string")),
        )
    )


def add_quarantine_detail(df: DataFrame) -> DataFrame:
    """Add a human-readable explanation when a record is rejected."""

    return df.withColumn(
        "dq_detail",
        F.when(
            F.col("_is_quarantined"),
            F.concat(
                F.lit("Validation failed. Assigned codes: "),
                F.concat_ws(", ", F.col("dq_flags")),
            ),
        ).otherwise(F.lit(None).cast("string")),
    )


def write_delta(df: DataFrame, output_path: Path) -> None:
    """Write a DataFrame as a Snappy-compressed Delta table."""

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    print(f"Writing Delta table: {output_path}", flush=True)

    with timed(f"write {output_path.parent.name}/{output_path.name}"):
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .option("compression", "snappy")
            .save(str(output_path))
        )

    print("Write completed.", flush=True)


def write_json_report(
    report: dict,
    output_path: Path,
) -> None:
    """Write the DQ report as formatted JSON."""

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("w", encoding="utf-8") as file:
        json.dump(
            report,
            file,
            indent=4,
            default=str,
        )

    print(f"DQ report written: {output_path}", flush=True)


# ============================================================
# CUSTOMER TRANSFORMATION
# ============================================================

def standardise_customers(
    customers: DataFrame,
) -> DataFrame:
    """Standardise customer records and assign DQ classifications."""

    print("\nSTANDARDISING CUSTOMERS", flush=True)

    required = [
        "customer_id",
        "dob",
        "gender",
        "province",
        "income_band",
        "segment",
        "risk_score",
        "kyc_status",
    ]

    require_columns(
        customers,
        required,
        "Customers",
    )

    df = customers

    # Preserve source representations for traceability.
    df = (
        df
        .withColumn("dob_raw", F.col("dob"))
        .withColumn("risk_score_raw", F.col("risk_score"))
    )

    # Standardise identifiers and text.
    for field in [
        "customer_id",
        "first_name",
        "last_name",
        "gender",
        "province",
        "income_band",
        "segment",
        "kyc_status",
        "product_flags",
    ]:
        if field in df.columns:
            df = df.withColumn(
                field,
                clean_text(field),
            )

    df = (
        df
        .withColumn("gender", F.upper("gender"))
        .withColumn("income_band", F.upper("income_band"))
        .withColumn("segment", F.upper("segment"))
        .withColumn("kyc_status", F.upper("kyc_status"))
    )

    # Standardise date of birth.
    df = df.withColumn(
        "dob",
        parse_date(F.col("dob_raw")),
    )

    # Standardise risk score.
    df = df.withColumn(
        "risk_score",
        F.col("risk_score_raw").cast("integer"),
    )

    # Required field checks.
    missing_required = (
        is_blank("customer_id")
        | is_blank("dob_raw")
        | is_blank("gender")
        | is_blank("province")
        | is_blank("income_band")
        | is_blank("segment")
        | is_blank("risk_score_raw")
        | is_blank("kyc_status")
    )

    invalid_date = (
        F.col("dob_raw").isNotNull()
        & (F.trim("dob_raw") != "")
        & F.col("dob").isNull()
    )

    invalid_risk_score = (
        F.col("risk_score_raw").isNotNull()
        & (F.trim("risk_score_raw") != "")
        & (
            F.col("risk_score").isNull()
            | (F.col("risk_score") < 1)
            | (F.col("risk_score") > 10)
        )
    )

    future_dob = F.col("dob") > F.current_date()

    date_variant = is_date_variant(
        F.col("dob_raw"),
        F.col("dob"),
    )

    conditions = [
        ("NULL_REQUIRED", missing_required),

        (
            "TYPE_MISMATCH",
            invalid_risk_score | future_dob,
        ),

        (
            "DATE_FORMAT",
            invalid_date | date_variant,
        ),
    ]

    df = add_dq_flags(df, conditions)

    df = df.withColumn(
        "_is_quarantined",
        null_safe(
            missing_required
            | invalid_date
            | invalid_risk_score
            | future_dob
        ),
    )

    df = add_quarantine_detail(df)

    # Materialise once. assert_unique triggers the computation, and every
    # later consumer (accounts join, writes, DQ report) reads the cache.
    df = df.persist(PERSIST_LEVEL)

    assert_unique(
        df,
        "customer_id",
        "Customers",
    )

    return df


# ============================================================
# ACCOUNT TRANSFORMATION
# ============================================================

def standardise_accounts(
    accounts: DataFrame,
    customers: DataFrame,
) -> DataFrame:
    """Standardise accounts and validate customer references."""

    print("\nSTANDARDISING ACCOUNTS", flush=True)

    required = [
        "account_id",
        "customer_ref",
        "account_type",
        "account_status",
        "open_date",
        "product_tier",
        "digital_channel",
        "credit_limit",
        "current_balance",
        "last_activity_date",
    ]

    require_columns(
        accounts,
        required,
        "Accounts",
    )

    df = accounts

    # Preserve source representations.
    df = (
        df
        .withColumn("open_date_raw", F.col("open_date"))
        .withColumn("credit_limit_raw", F.col("credit_limit"))
        .withColumn("current_balance_raw", F.col("current_balance"))
        .withColumn(
            "last_activity_date_raw",
            F.col("last_activity_date"),
        )
    )

    # Standardise strings.
    for field in [
        "account_id",
        "customer_ref",
        "account_type",
        "account_status",
        "product_tier",
        "digital_channel",
        "mobile_number",
    ]:
        if field in df.columns:
            df = df.withColumn(
                field,
                clean_text(field),
            )

    df = (
        df
        .withColumn("account_type", F.upper("account_type"))
        .withColumn("account_status", F.upper("account_status"))
    )

    # Standardise dates.
    df = (
        df
        .withColumn(
            "open_date",
            parse_date(F.col("open_date_raw")),
        )
        .withColumn(
            "last_activity_date",
            parse_date(F.col("last_activity_date_raw")),
        )
    )

    # Standardise financial fields.
    df = (
        df
        .withColumn(
            "credit_limit",
            decimal_expression(F.col("credit_limit_raw")),
        )
        .withColumn(
            "current_balance",
            decimal_expression(F.col("current_balance_raw")),
        )
    )

    missing_required = (
        is_blank("account_id")
        | is_blank("customer_ref")
        | is_blank("account_type")
        | is_blank("account_status")
        | is_blank("open_date_raw")
        | is_blank("product_tier")
        | is_blank("digital_channel")
        | is_blank("current_balance_raw")
    )

    missing_credit_limit = (
        (F.col("account_type") == "CREDIT")
        & is_blank("credit_limit_raw")
    )

    invalid_numeric = (
        (
            F.col("current_balance_raw").isNotNull()
            & (F.trim("current_balance_raw") != "")
            & F.col("current_balance").isNull()
        )
        |
        (
            F.col("credit_limit_raw").isNotNull()
            & (F.trim("credit_limit_raw") != "")
            & F.col("credit_limit").isNull()
        )
    )

    invalid_open_date = (
        F.col("open_date_raw").isNotNull()
        & (F.trim("open_date_raw") != "")
        & F.col("open_date").isNull()
    )

    invalid_activity_date = (
        F.col("last_activity_date_raw").isNotNull()
        & (F.trim("last_activity_date_raw") != "")
        & F.col("last_activity_date").isNull()
    )

    date_variant = (
        is_date_variant(
            F.col("open_date_raw"),
            F.col("open_date"),
        )
        |
        is_date_variant(
            F.col("last_activity_date_raw"),
            F.col("last_activity_date"),
        )
    )

    # Identify valid customer references (reads the persisted customers).
    valid_customer_ids = (
        customers
        .filter(~F.col("_is_quarantined"))
        .select(
            F.col("customer_id").alias("_valid_customer_id")
        )
    )

    df = df.join(
        valid_customer_ids,
        df.customer_ref == F.col("_valid_customer_id"),
        "left",
    )

    orphan_customer = (
        F.col("customer_ref").isNotNull()
        & F.col("_valid_customer_id").isNull()
    )

    df = df.withColumn(
        "_orphan_customer",
        orphan_customer,
    )
    # The challenge permits only six DQ codes and does not define
    # ORPHANED_CUSTOMER. Invalid customer references are therefore
    # quarantined under TYPE_MISMATCH, with the actual reason retained
    # in dq_detail and the original customer_ref preserved.

    conditions = [
        (
            "NULL_REQUIRED",
            missing_required | missing_credit_limit,
        ),

        (
            "TYPE_MISMATCH",
            invalid_numeric | orphan_customer,
        ),

        (
            "DATE_FORMAT",
            invalid_open_date
            | invalid_activity_date
            | date_variant,
        ),
    ]

    df = add_dq_flags(df, conditions)

    df = df.withColumn(
        "_is_quarantined",
        null_safe(
            missing_required
            | missing_credit_limit
            | invalid_numeric
            | invalid_open_date
            | invalid_activity_date
            | orphan_customer
        ),
    )

    df = add_quarantine_detail(df)

    df = df.drop("_valid_customer_id")

    # Materialise once (see standardise_customers).
    df = df.persist(PERSIST_LEVEL)

    assert_unique(
        df,
        "account_id",
        "Accounts",
    )

    return df


# ============================================================
# TRANSACTION TRANSFORMATION
# ============================================================

def standardise_transactions(
    transactions: DataFrame,
    accounts: DataFrame,
    staging_path: Path,
) -> tuple[DataFrame, DataFrame]:
    """
    Standardise transactions, resolve duplicate IDs and
    validate account references.

    Returns:
        transactions_all: retained transactions with DQ flags
        duplicate_audit: excluded duplicate records
    """

    print("\nSTANDARDISING TRANSACTIONS", flush=True)

    required = [
        "account_id",
        "amount",
        "channel",
        "currency",
        "location",
        "metadata",
        "transaction_date",
        "transaction_id",
        "transaction_time",
        "transaction_type",
        # Produced by pipeline/ingest.py and used below.
        "amount_is_string",
        "ingestion_timestamp",
        "source_file",
    ]

    require_columns(
        transactions,
        required,
        "Transactions",
    )

    df = transactions

    # Preserve source representations.
    df = (
        df
        .withColumn(
            "transaction_date_raw",
            F.col("transaction_date"),
        )
        .withColumn(
            "transaction_time_raw",
            F.col("transaction_time"),
        )
        .withColumn(
            "amount_raw",
            F.col("amount"),
        )
        .withColumn(
            "currency_raw",
            F.col("currency"),
        )
        .withColumn(
            "province",
            clean_text("location.province"),
        )
    )

    # Standardise identifiers and text.
    for field in [
        "account_id",
        "transaction_id",
        "channel",
        "currency",
        "transaction_type",
        "merchant_category",
        "merchant_subcategory",
    ]:
        if field in df.columns:
            df = df.withColumn(
                field,
                clean_text(field),
            )

    df = (
        df
        .withColumn(
            "transaction_type",
            F.upper("transaction_type"),
        )
        .withColumn(
            "channel",
            F.upper("channel"),
        )
    )

    # Standardise transaction date.
    df = df.withColumn(
        "transaction_date",
        parse_date(F.col("transaction_date_raw")),
    )

    # Standardise amount.
    df = df.withColumn(
        "amount",
        decimal_expression(F.col("amount_raw")),
    )

    # Standardise currency.
    currency_upper = F.upper(
        F.trim(F.col("currency_raw"))
    )

    recognised_currencies = [
        "ZAR",
        "R",
        "RAND",
        "RANDS",
        "710",
    ]

    df = df.withColumn(
        "_currency_recognised",
        currency_upper.isin(recognised_currencies),
    )

    df = df.withColumn(
        "currency",
        F.when(
            F.col("_currency_recognised"),
            F.lit("ZAR"),
        ).otherwise(currency_upper),
    )

    # Extract nested metadata and build the transaction timestamp.
    df = (
        df
        .withColumn(
            "retry_flag",
            F.col("metadata.retry_flag"),
        )
        .withColumn(
            "transaction_timestamp",
            F.to_timestamp(
                F.concat(
                    F.date_format(
                        F.col("transaction_date"),
                        "yyyy-MM-dd",
                    ),
                    F.lit(" "),
                    F.col("transaction_time"),
                ),
                "yyyy-MM-dd HH:mm:ss",
            ),
        )
    )

    # --------------------------------------------------------
    # SOURCE-LEVEL DQ CLASSIFICATION
    # Run before duplicate resolution so excluded records
    # remain included in source issue counts.
    # --------------------------------------------------------

    valid_source_account_ids = (
        accounts
        .filter(~F.col("_is_quarantined"))
        .select(
            F.col("account_id").alias("_source_valid_account_id")
        )
        .distinct()
    )

    df = df.join(
        valid_source_account_ids,
        df.account_id == F.col("_source_valid_account_id"),
        "left",
    )

    source_orphan_account = (
        F.col("account_id").isNotNull()
        & F.col("_source_valid_account_id").isNull()
    )

    source_missing_required = (
        is_blank("transaction_id")
        | is_blank("account_id")
        | is_blank("transaction_date_raw")
        | is_blank("transaction_time_raw")
        | is_blank("amount_raw")
        | is_blank("currency_raw")
        | is_blank("channel")
        | is_blank("transaction_type")
    )

    amount_is_string = F.coalesce(
        F.col("amount_is_string"),
        F.lit(False),
    )

    invalid_amount = (
        F.col("amount_raw").isNotNull()
        & (F.trim("amount_raw") != "")
        & F.col("amount").isNull()
    )

    invalid_currency = (
        F.col("currency_raw").isNotNull()
        & (F.trim("currency_raw") != "")
        & ~F.col("_currency_recognised")
    )

    invalid_date = (
        F.col("transaction_date_raw").isNotNull()
        & (F.trim("transaction_date_raw") != "")
        & F.col("transaction_date").isNull()
    )

    invalid_timestamp = (
        F.col("transaction_time_raw").isNotNull()
        & (F.trim("transaction_time_raw") != "")
        & F.col("transaction_timestamp").isNull()
    )

    source_date_variant = is_date_variant(
        F.col("transaction_date_raw"),
        F.col("transaction_date"),
    )

    source_currency_variant = (
        F.col("_currency_recognised")
        & (currency_upper != "ZAR")
    )

    df = (
        df
        .withColumn(
            "_dq_null_required",
            null_safe(source_missing_required),
        )
        .withColumn(
            "_dq_orphan_account",
            null_safe(source_orphan_account),
        )
        .withColumn(
            "_dq_type_mismatch",
            null_safe(
                amount_is_string
                | invalid_amount
                | invalid_currency
            ),
        )
        .withColumn(
            "_dq_date_format",
            null_safe(
                invalid_date
                | invalid_timestamp
                | source_date_variant
            ),
        )
        .withColumn(
            "_dq_currency_variant",
            null_safe(source_currency_variant),
        )
    )

    df = df.drop("_source_valid_account_id")

    # --------------------------------------------------------
    # DUPLICATE RESOLUTION
    # --------------------------------------------------------

    print("Resolving duplicate transaction IDs...", flush=True)

    # Missing IDs cannot be safely grouped. They are retained
    # separately so they can be quarantined with NULL_REQUIRED.

    identified = df.filter(
        F.col("transaction_id").isNotNull()
    )

    missing_id = (
        df
        .filter(F.col("transaction_id").isNull())
        .withColumn(
            "_duplicate_group_size",
            F.lit(1).cast("long"),
        )
        .withColumn("_duplicate_rank", F.lit(1))
    )

    # Ordering: non-retry first, earlier transaction timestamp, earlier
    # ingestion timestamp, source filename. The last two keys are
    # additional stable tie-breakers; they only decide records that were
    # previously tied (and therefore arbitrarily ordered).
    ranking_window = (
        Window
        .partitionBy("transaction_id")
        .orderBy(
            F.col("retry_flag").asc_nulls_last(),
            F.col("transaction_timestamp").asc_nulls_last(),
            F.col("ingestion_timestamp").asc_nulls_last(),
            F.col("source_file").asc_nulls_last(),
            F.col("account_id").asc_nulls_last(),
            F.col("amount_raw").cast("string").asc_nulls_last(),
        )
    )

    partition_window = ranking_window.rowsBetween(
        Window.unboundedPreceding,
        Window.unboundedFollowing,
    )

    ranked = (
        identified
        .withColumn(
            "_duplicate_rank",
            F.row_number().over(ranking_window),
        )
        .withColumn(
            "_duplicate_group_size",
            F.count("*").over(partition_window),
        )
    )

    # Materialise the expensive window result to Parquet so the
    # retained and audit branches can read it without Spark caching.
    ranked_all = ranked.unionByName(
        missing_id,
        allowMissingColumns=True,
    )

    print(
        f"Materialising ranked transactions to {staging_path}",
        flush=True,
    )

    with timed("Ranked transactions Parquet staging write"):
        ranked_all.write.mode("errorifexists").parquet(
            str(staging_path)
        )

    with timed("Ranked transactions Parquet staging read"):
        ranked_all = transactions.sparkSession.read.parquet(
            str(staging_path)
        )

    # Keep the preferred record (missing-ID rows have rank 1).
    retained = ranked_all.filter(
        F.col("_duplicate_rank") == 1
    )

    # Preserve all excluded records.
    duplicate_audit = (
        ranked_all
        .filter(F.col("_duplicate_rank") > 1)
        .withColumn(
            "retained_transaction_id",
            F.col("transaction_id"),
        )
        .withColumn(
            "investigation_required",
            F.col("_duplicate_group_size") > 2,
        )
        .withColumn(
            "audit_reason",
            F.lit(
                "Excluded by deterministic retry and timestamp policy"
            ),
        )
    )
    # Retain duplicate group information on the selected record.
    retained = retained.withColumn(
        "_duplicate_detected",
        F.col("_duplicate_group_size") > 1,
    )

    retained = retained.drop("_duplicate_rank")

    # --------------------------------------------------------
    # DATA QUALITY CLASSIFICATION
    # --------------------------------------------------------

    # Reuse source-level indicators calculated before deduplication.
    missing_required = F.col("_dq_null_required")
    orphan_account = F.col("_dq_orphan_account")

    conditions = [
        ("NULL_REQUIRED", F.col("_dq_null_required")),
        ("ORPHANED_ACCOUNT", F.col("_dq_orphan_account")),
        ("TYPE_MISMATCH", F.col("_dq_type_mismatch")),
        ("DATE_FORMAT", F.col("_dq_date_format")),
        ("CURRENCY_VARIANT", F.col("_dq_currency_variant")),
        ("DUPLICATE_DEDUPED", F.col("_duplicate_detected")),
    ]

    retained = add_dq_flags(
        retained,
        conditions,
    )

    retained = retained.withColumn(
        "_is_quarantined",
        null_safe(
            missing_required
            | orphan_account
            | amount_is_string
            | invalid_amount
            | invalid_currency
            | invalid_date
            | invalid_timestamp
        ),
    )

    # Provide specific explanations for quarantined transactions.
    quarantine_reasons = [
        F.when(
            is_blank("transaction_id"),
            F.lit("Missing transaction_id"),
        ),
        F.when(
            is_blank("account_id"),
            F.lit("Missing account_id"),
        ),
        F.when(
            is_blank("transaction_date_raw"),
            F.lit("Missing transaction date"),
        ),
        F.when(
            is_blank("transaction_time_raw"),
            F.lit("Missing transaction time"),
        ),
        F.when(
            is_blank("amount_raw"),
            F.lit("Missing transaction amount"),
        ),
        F.when(
            is_blank("currency_raw"),
            F.lit("Missing transaction currency"),
        ),
        F.when(
            is_blank("channel"),
            F.lit("Missing transaction channel"),
        ),
        F.when(
            is_blank("transaction_type"),
            F.lit("Missing transaction type"),
        ),
        F.when(
            orphan_account,
            F.lit("Account reference does not exist or is invalid"),
        ),
        F.when(
            amount_is_string,
            F.lit(
                "Transaction amount was supplied as a JSON string "
                "instead of a numeric value"
            ),
        ),
        F.when(
            invalid_amount,
            F.lit("Transaction amount cannot be converted to DECIMAL(18,2)"),
        ),
        F.when(
            invalid_currency,
            F.lit("Transaction currency is not recognised"),
        ),
        F.when(
            invalid_date,
            F.lit("Transaction date cannot be parsed"),
        ),
        F.when(
            invalid_timestamp,
            F.lit("Transaction time cannot be parsed"),
        ),
    ]

    retained = retained.withColumn(
        "dq_detail",
        F.when(
            F.col("_is_quarantined"),
            F.concat_ws("; ", *quarantine_reasons),
        ).otherwise(F.lit(None).cast("string")),
    )

    retained = retained.drop(
        "_valid_account_id",
        "_currency_recognised",
        "_orphan_account",
        "_duplicate_detected",
    )

    return retained, duplicate_audit


# ============================================================
# DATA QUALITY REPORT
# ============================================================

def _sum_if(condition) -> F.Column:
    """Conditional count expression (NULL conditions count as 0)."""
    return F.sum(F.when(condition, 1).otherwise(0))


def build_dq_report(
    accounts_all: DataFrame,
    customers_all: DataFrame,
    transactions_all: DataFrame,
    duplicate_audit: DataFrame,
    input_counts: dict,
    dq_config: dict,
    execution_duration_seconds: int,
) -> dict:
    """
    Build the official challenge DQ report.

    One aggregation per source table. Silver-level metrics are derived in
    the same pass using the ~_is_quarantined condition, which is exactly
    the population that is written to Silver.
    """

    print("\nBUILDING DATA QUALITY REPORT", flush=True)

    rules = dq_config["dq_rules"]

    # --------------------------------------------------------
    # TRANSACTIONS: original source population = retained rows
    # + excluded duplicates. One pass yields source AND Silver
    # metrics.
    # --------------------------------------------------------

    retained_part = transactions_all.select(
        F.lit(0).alias("_is_duplicate_audit"),
        (~F.col("_is_quarantined")).alias("_in_silver"),
        "_dq_orphan_account",
        "_dq_null_required",
        "_dq_type_mismatch",
        "amount_is_string",
        "_dq_date_format",
        "_dq_currency_variant",
    )

    audit_part = duplicate_audit.select(
        F.lit(1).alias("_is_duplicate_audit"),
        F.lit(False).alias("_in_silver"),
        "_dq_orphan_account",
        "_dq_null_required",
        "_dq_type_mismatch",
        "amount_is_string",
        "_dq_date_format",
        "_dq_currency_variant",
    )

    transaction_source = retained_part.unionByName(audit_part)

    orphan = F.col("_dq_orphan_account")
    type_mismatch = F.col("_dq_type_mismatch")
    null_required = F.col("_dq_null_required")
    date_format = F.col("_dq_date_format")
    currency = F.col("_dq_currency_variant")
    in_silver = F.col("_in_silver")

    txn = timed_first(
        "DQ transaction metrics (source + Silver)",
        transaction_source.agg(
            _sum_if(F.col("_is_duplicate_audit") == 1)
            .alias("duplicate_count"),
            _sum_if(orphan).alias("orphan_count"),
            _sum_if(type_mismatch).alias("type_mismatch_count"),
            _sum_if(date_format).alias("transaction_date_count"),
            _sum_if(currency).alias("currency_count"),
            _sum_if(null_required).alias("null_required_count"),
            _sum_if(in_silver & orphan).alias("orphan_output"),
            _sum_if(in_silver & type_mismatch)
            .alias("type_mismatch_output"),
            _sum_if(in_silver & date_format)
            .alias("transaction_date_output"),
            _sum_if(in_silver & currency).alias("currency_output"),
            _sum_if(in_silver & null_required)
            .alias("null_required_output"),
        ),
    )

    duplicate_count = int(txn["duplicate_count"] or 0)
    orphan_count = int(txn["orphan_count"] or 0)
    type_mismatch_count = int(txn["type_mismatch_count"] or 0)
    transaction_date_count = int(txn["transaction_date_count"] or 0)
    currency_count = int(txn["currency_count"] or 0)
    transaction_null_required_count = int(
        txn["null_required_count"] or 0
    )
    orphan_output = int(txn["orphan_output"] or 0)
    type_mismatch_output = int(txn["type_mismatch_output"] or 0)
    transaction_date_output = int(txn["transaction_date_output"] or 0)
    currency_output = int(txn["currency_output"] or 0)
    transaction_null_required_output = int(
        txn["null_required_output"] or 0
    )

    # --------------------------------------------------------
    # ACCOUNTS AND CUSTOMERS (source + Silver in one pass each)
    # --------------------------------------------------------

    def date_counts(df: DataFrame, label: str) -> tuple[int, int]:
        has_date_flag = F.array_contains(
            F.col("dq_flags"),
            "DATE_FORMAT",
        )

        row = timed_first(
            label,
            df.agg(
                _sum_if(has_date_flag).alias("source_count"),
                _sum_if(
                    ~F.col("_is_quarantined") & has_date_flag
                ).alias("silver_count"),
            ),
        )

        return (
            int(row["source_count"] or 0),
            int(row["silver_count"] or 0),
        )
    def null_required_counts(
        df: DataFrame,
        label: str,
    ) -> tuple[int, int]:

        has_null_required = F.array_contains(
            F.col("dq_flags"),
            "NULL_REQUIRED",
        )

        row = timed_first(
            label,
            df.agg(
                _sum_if(has_null_required).alias("source_count"),
                _sum_if(
                    ~F.col("_is_quarantined") & has_null_required
                ).alias("silver_count"),
            ),
        )

        return (
            int(row["source_count"] or 0),
            int(row["silver_count"] or 0),
        )

    account_date_count, account_date_output = date_counts(
        accounts_all,
        "DQ account metrics (source + Silver)",
    )

    customer_date_count, customer_date_output = date_counts(
        customers_all,
        "DQ customer metrics (source + Silver)",
    )

    account_null_required_count, account_null_required_output = (
        null_required_counts(
            accounts_all,
            "DQ account NULL_REQUIRED metrics",
        )
    )

    customer_null_required_count, customer_null_required_output = (
        null_required_counts(
            customers_all,
            "DQ customer NULL_REQUIRED metrics",
        )
    )

    null_required_count = (
        transaction_null_required_count
        + account_null_required_count
        + customer_null_required_count
    )

    null_required_output = (
        transaction_null_required_output
        + account_null_required_output
        + customer_null_required_output
    )

    date_format_count = (
        transaction_date_count
        + account_date_count
        + customer_date_count
    )

    date_format_output = (
        transaction_date_output
        + account_date_output
        + customer_date_output
    )



    # --------------------------------------------------------
    # MAP SOURCE COUNTS TO CONFIGURED DQ RULES
    # --------------------------------------------------------

    issue_metrics = {
        "duplicate_transactions": (
            duplicate_count,
            0,
            input_counts["transactions"],
        ),
        "orphaned_transactions": (
            orphan_count,
            orphan_output,
            input_counts["transactions"],
        ),
        "invalid_types": (
            type_mismatch_count,
            type_mismatch_output,
            input_counts["transactions"],
        ),
        "invalid_dates": (
            date_format_count,
            date_format_output,
            sum(input_counts.values()),
        ),
        "currency_variants": (
            currency_count,
            currency_output,
            input_counts["transactions"],
        ),
        "missing_required_fields": (
            null_required_count,
            null_required_output,
            sum(input_counts.values()),
        ),
    }

    dq_issues = []

    for issue_type, rule in rules.items():

        if issue_type not in issue_metrics:
            continue

        if not rule.get("enabled", True):
            continue

        records_affected, records_in_output, denominator = (
            issue_metrics[issue_type]
        )

        if records_affected == 0:
            continue

        percentage = (
            records_affected / denominator * 100
            if denominator
            else 0.0
        )

        dq_issues.append({
            "issue_type": issue_type,
            "records_affected": int(records_affected),
            "percentage_of_total": round(percentage, 2),
            "handling_action": rule["action"],
            "records_in_output": int(records_in_output),
        })

    # --------------------------------------------------------
    # OFFICIAL REPORT STRUCTURE
    # --------------------------------------------------------

    report = {
        "$schema": "nedbank-de-challenge/dq-report/v1",

        "run_timestamp": datetime.now(
            timezone.utc
        ).isoformat(),

        "stage": "2",

        "source_record_counts": {
            "accounts_raw": int(input_counts["accounts"]),
            "transactions_raw": int(input_counts["transactions"]),
            "customers_raw": int(input_counts["customers"]),
        },

        "dq_issues": dq_issues,

        "gold_layer_record_counts": {
            "fact_transactions": 0,
            "dim_accounts": 0,
            "dim_customers": 0,
        },

        "execution_duration_seconds": int(
            execution_duration_seconds
        ),
    }

    return report


# ============================================================
# MAIN PIPELINE
# ============================================================

def run_transformation() -> None:

    transformation_started = datetime.now(timezone.utc)

    print("=" * 70, flush=True)
    print("STARTING SILVER TRANSFORMATION", flush=True)
    print("=" * 70, flush=True)

    config = load_pipeline_config()
    dq_rules = load_dq_rules(config)

    print(f"Pipeline config: {get_pipeline_config_path()}", flush=True)
    print(f"Data root: {get_data_root()}", flush=True)

    configured_codes = set(
        dq_rules.get("valid_dq_flags", [])
    )

    if configured_codes and configured_codes != set(DQ_CODES):
        raise ValueError(
            "DQ codes in dq_rules.yaml do not match the "
            "approved six-code list."
        )

    spark = create_spark_session(
        "nedbank-silver-transformation"
    )
    transaction_staging_path: Path | None = None
    try:

        # ----------------------------------------------------
        # PATHS
        # ----------------------------------------------------

        bronze_base = resolve_path(
            config["output"]["bronze_path"]
        )

        silver_base = resolve_path(
            config["output"]["silver_path"]
        )

        transaction_staging_path = (
            silver_base.parent
            / "_staging"
            / f"transactions_{uuid4().hex}"
        )

        transaction_staging_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        quarantine_base = resolve_path(
            config["output"]["quarantine_path"]
        )

        duplicate_audit_path = resolve_path(
            config["output"]["duplicate_audit_path"]
        )

        dq_report_path = resolve_path(
            config["output"]["dq_report_path"]
        )

        # ----------------------------------------------------
        # READ BRONZE DELTA TABLES
        # ----------------------------------------------------

        print("\nREADING BRONZE DELTA TABLES", flush=True)

        accounts_bronze = (
            spark.read
            .format("delta")
            .load(str(bronze_base / "accounts"))
        )

        customers_bronze = (
            spark.read
            .format("delta")
            .load(str(bronze_base / "customers"))
        )

        transactions_bronze = (
            spark.read
            .format("delta")
            .load(str(bronze_base / "transactions"))
        )

        with timed("Bronze input counts"):
            input_counts = {
                "accounts": accounts_bronze.count(),
                "customers": customers_bronze.count(),
                "transactions": transactions_bronze.count(),
            }

        print("\nBRONZE INPUT COUNTS", flush=True)

        for name, count in input_counts.items():
            print(f"{name}: {count:,}", flush=True)

        # ----------------------------------------------------
        # CUSTOMERS FIRST (persisted inside the function)
        # ----------------------------------------------------

        customers_all = standardise_customers(
            customers_bronze
        )

        customers_silver = customers_all.filter(
            ~F.col("_is_quarantined")
        )

        customers_quarantine = customers_all.filter(
            F.col("_is_quarantined")
        )

        # ----------------------------------------------------
        # ACCOUNTS SECOND (persisted inside the function)
        # ----------------------------------------------------

        accounts_all = standardise_accounts(
            accounts_bronze,
            customers_all,
        )
        accounts_silver = accounts_all.filter(
            ~F.col("_is_quarantined")
        )

        accounts_quarantine = accounts_all.filter(
            F.col("_is_quarantined")
        )

        # ----------------------------------------------------
        # TRANSACTIONS THIRD (ranked window result staged to Parquet)
        # ----------------------------------------------------

        transactions_all, duplicate_audit = (
            standardise_transactions(
                transactions_bronze,
                accounts_all,
                transaction_staging_path,
            )
        )

        transactions_silver = transactions_all.filter(
            ~F.col("_is_quarantined")
        )

        transactions_quarantine = transactions_all.filter(
            F.col("_is_quarantined")
        )

        # ----------------------------------------------------
        # REMOVE INTERNAL PROCESSING COLUMNS (output only)
        # The *_all frames keep the flags for the DQ report.
        # ----------------------------------------------------

        internal_columns = [
            "_is_quarantined",
            "_duplicate_group_size",
            "amount_is_string",
            "_dq_null_required",
            "_dq_orphan_account",
            "_dq_type_mismatch",
            "_dq_date_format",
            "_dq_currency_variant",
        ]

        def clean_output(df: DataFrame) -> DataFrame:
            return df.drop(
                *[
                    column
                    for column in internal_columns
                    if column in df.columns
                ]
            )

        # ----------------------------------------------------
        # WRITE SILVER DELTA TABLES
        # ----------------------------------------------------

        print("\nWRITING SILVER TABLES", flush=True)

        write_delta(
            clean_output(accounts_silver),
            silver_base / "accounts",
        )

        write_delta(
            clean_output(customers_silver),
            silver_base / "customers",
        )

        write_delta(
            clean_output(transactions_silver),
            silver_base / "transactions",
        )

        # ----------------------------------------------------
        # WRITE QUARANTINE TABLES
        # ----------------------------------------------------

        print("\nWRITING QUARANTINE TABLES", flush=True)

        write_delta(
            clean_output(accounts_quarantine),
            quarantine_base / "accounts",
        )

        write_delta(
            clean_output(customers_quarantine),
            quarantine_base / "customers",
        )

        write_delta(
            clean_output(transactions_quarantine),
            quarantine_base / "transactions",
        )

        # ----------------------------------------------------
        # WRITE DUPLICATE AUDIT
        # ----------------------------------------------------

        print("\nWRITING DUPLICATE AUDIT", flush=True)

        write_delta(
            clean_output(duplicate_audit),
            duplicate_audit_path,
        )

        # ----------------------------------------------------
        # BUILD DQ REPORT
        # ----------------------------------------------------

        with timed("DQ report (total)"):
            report = build_dq_report(
                accounts_all,
                customers_all,
                transactions_all,
                duplicate_audit,
                input_counts,
                dq_rules,
                int(
                    (
                        datetime.now(timezone.utc)
                        - transformation_started
                    ).total_seconds()
                ),
            )

        write_json_report(
            report,
            dq_report_path,
        )

        # ----------------------------------------------------
        # SUMMARY
        # ----------------------------------------------------

        print("\n" + "=" * 70, flush=True)
        print("SILVER TRANSFORMATION SUMMARY", flush=True)
        print("=" * 70, flush=True)

        print("\nSOURCE RECORD COUNTS", flush=True)

        for dataset, count in report[
            "source_record_counts"
        ].items():
            print(
                f"{dataset}: {count:,}",
                flush=True,
            )

        print("\nDATA QUALITY ISSUES", flush=True)

        if report["dq_issues"]:
            for issue in report["dq_issues"]:
                print(
                    f"{issue['issue_type']}: "
                    f"{issue['records_affected']:,} affected "
                    f"({issue['percentage_of_total']:.2f}%) | "
                    f"Action: {issue['handling_action']} | "
                    f"Silver output: {issue['records_in_output']:,}",
                    flush=True,
                )
        else:
            print("No data quality issues detected.", flush=True)

        print("\nGOLD LAYER RECORD COUNTS", flush=True)

        for dataset, count in report[
            "gold_layer_record_counts"
        ].items():
            print(
                f"{dataset}: {count:,}",
                flush=True,
            )

        total_seconds = int(
            (
                datetime.now(timezone.utc)
                - transformation_started
            ).total_seconds()
        )

        print(
            f"\nTransformation execution time: {total_seconds} seconds",
            flush=True,
        )

        print("\nSILVER TRANSFORMATION COMPLETED", flush=True)

    finally:
        try:
            if (
                transaction_staging_path is not None
                and transaction_staging_path.exists()
            ):
                shutil.rmtree(transaction_staging_path)
                print(
                    "Removed transaction staging directory: "
                    f"{transaction_staging_path}",
                    flush=True,
                )
        except Exception as error:
            print(
                "WARNING: Could not remove transaction staging "
                f"directory ({type(error).__name__}): {error}",
                flush=True,
            )

        finally:
            stop_spark_session()

if __name__ == "__main__":
    run_transformation()
