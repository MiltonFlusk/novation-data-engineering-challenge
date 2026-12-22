"""Stage 3: Incremental transaction stream ingestion using Delta Lake."""

from __future__ import annotations

import os
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipeline.config_loader import (
    load_dq_rules,
    load_pipeline_config,
    resolve_path,
)
from pipeline.spark_session import (
    create_spark_session,
    stop_spark_session,
)


MONEY_TYPE = DecimalType(18, 2)

SUPPORTED_TRANSACTION_TYPES = [
    "DEBIT",
    "CREDIT",
    "FEE",
    "REVERSAL",
]


def stream_schema() -> StructType:
    """Return the expected Stage 3 JSONL event schema."""

    return StructType([
        StructField("transaction_id", StringType(), True),
        StructField("account_id", StringType(), True),
        StructField("transaction_date", StringType(), True),
        StructField("transaction_time", StringType(), True),
        StructField("transaction_type", StringType(), True),
        StructField("merchant_category", StringType(), True),
        StructField("merchant_subcategory", StringType(), True),
        StructField("amount", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("channel", StringType(), True),
        StructField(
            "location",
            StructType([
                StructField("province", StringType(), True),
                StructField("city", StringType(), True),
                StructField(
                    "coordinates",
                    StringType(),
                    True,
                ),
            ]),
            True,
        ),
        StructField(
            "metadata",
            StructType([
                StructField("device_id", StringType(), True),
                StructField("session_id", StringType(), True),
                StructField("retry_flag", BooleanType(), True),
            ]),
            True,
        ),
    ])


def current_balances_schema() -> StructType:
    """Return the required current_balances output schema."""

    return StructType([
        StructField("account_id", StringType(), False),
        StructField("current_balance", MONEY_TYPE, False),
        StructField("last_transaction_timestamp", TimestampType(), False),
        StructField("updated_at", TimestampType(), False),
    ])


def recent_transactions_schema() -> StructType:
    """Return the required recent_transactions output schema."""

    return StructType([
        StructField("account_id", StringType(), False),
        StructField("transaction_id", StringType(), False),
        StructField("transaction_timestamp", TimestampType(), False),
        StructField("amount", MONEY_TYPE, False),
        StructField("transaction_type", StringType(), False),
        StructField("channel", StringType(), True),
        StructField("updated_at", TimestampType(), False),
    ])


def delta_exists(path: Path) -> bool:
    """Check whether a Delta table exists at a path."""

    return (path / "_delta_log").is_dir()


def write_delta_overwrite(
    dataframe: DataFrame,
    path: Path,
    compression: str,
) -> None:
    """Write a Delta table using the configured Parquet compression."""

    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("compression", compression)
        .save(str(path))
    )


def create_empty_tables(
    spark: SparkSession,
    current_balances_path: Path,
    recent_transactions_path: Path,
    compression: str,
) -> None:
    """Create the two output tables if they do not already exist."""

    current_balances_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )
    recent_transactions_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    if not delta_exists(current_balances_path):
        empty_balances = spark.createDataFrame(
            [],
            current_balances_schema(),
        )
        write_delta_overwrite(
            empty_balances,
            current_balances_path,
            compression,
        )
        print("Created empty current_balances Delta table.")

    if not delta_exists(recent_transactions_path):
        empty_recent = spark.createDataFrame(
            [],
            recent_transactions_schema(),
        )
        write_delta_overwrite(
            empty_recent,
            recent_transactions_path,
            compression,
        )
        print("Created empty recent_transactions Delta table.")


def load_dim_accounts(
    spark: SparkSession,
    gold_path: Path,
) -> DataFrame:
    """Load the Gold account dimension required by streaming."""

    accounts_path = gold_path / "dim_accounts"

    if not delta_exists(accounts_path):
        raise FileNotFoundError(
            f"Gold account dimension not found: {accounts_path}"
        )

    accounts = (
        spark.read
        .format("delta")
        .load(str(accounts_path))
    )

    required_columns = {
        "account_id",
        "current_balance",
        "last_activity_date",
        "open_date",
    }

    missing_columns = required_columns - set(accounts.columns)

    if missing_columns:
        raise ValueError(
            "Gold dim_accounts is missing required columns: "
            f"{sorted(missing_columns)}"
        )

    return accounts.select(
        F.col("account_id").cast("string").alias("account_id"),
        F.col("current_balance").cast(MONEY_TYPE).alias(
            "snapshot_balance"
        ),
        F.col("last_activity_date"),
        F.col("open_date"),
    )


def initialise_current_balances(
    spark: SparkSession,
    dim_accounts: DataFrame,
    current_balances_path: Path,
    compression: str,
) -> None:
    """
    Seed current_balances with every Gold account.

    Existing streaming balances are preserved on reruns. Only accounts
    not already present in the target table are inserted.
    """

    if not delta_exists(current_balances_path):
        empty_balances = spark.createDataFrame(
            [],
            current_balances_schema(),
        )
        write_delta_overwrite(
            empty_balances,
            current_balances_path,
            compression,
        )

    baseline = (
        dim_accounts
        .select(
            "account_id",
            F.col("snapshot_balance").alias("current_balance"),
            F.coalesce(
                F.to_timestamp("last_activity_date"),
                F.to_timestamp("open_date"),
                F.current_timestamp(),
            ).alias("last_transaction_timestamp"),
            F.current_timestamp().alias("updated_at"),
        )
        .filter(
            F.col("account_id").isNotNull()
            & F.col("current_balance").isNotNull()
        )
    )

    target = DeltaTable.forPath(
        spark,
        str(current_balances_path),
    )

    (
        target.alias("target")
        .merge(
            baseline.alias("source"),
            "target.account_id = source.account_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(
        "Initialised current_balances from Gold account dimension."
    )


def parse_transaction_timestamp() -> F.Column:
    """Build a timestamp expression supporting recognised date formats."""

    combined = F.concat_ws(
        " ",
        F.trim(F.col("transaction_date")),
        F.trim(F.col("transaction_time")),
    )

    return F.coalesce(
        F.to_timestamp(combined, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(combined, "dd/MM/yyyy HH:mm:ss"),
        F.to_timestamp(combined, "MM/dd/yyyy HH:mm:ss"),
        F.to_timestamp(combined, "yyyy/MM/dd HH:mm:ss"),
        F.to_timestamp(combined, "yyyy-MM-dd HH:mm:ss.SSS"),
        F.to_timestamp(F.col("transaction_date")),
    )


def get_currency_rules(config: dict) -> tuple[list[str], str]:
    """Read accepted currency representations from the DQ rules."""

    rules = load_dq_rules(config)
    currency_rule = (
        rules.get("dq_rules", {})
        .get("currency_variants", {})
    )

    accepted = currency_rule.get(
        "accepted_values",
        ["ZAR", "zar", "R", "r", "RAND", "rand",
         "RANDS", "rands", "710"],
    )

    standard = currency_rule.get("standard_value", "ZAR")

    return (
        [str(value).strip().upper() for value in accepted],
        str(standard).strip().upper(),
    )


def clean_events(
    spark: SparkSession,
    file_path: Path,
    accepted_currencies: list[str],
    standard_currency: str,
) -> tuple[DataFrame, dict]:
    """
    Read, validate, standardise and deterministically deduplicate events.

    Invalid records are excluded from processing and their rejection
    reasons are reported to the caller.
    """

    raw = (
        spark.read
        .schema(stream_schema())
        .option("mode", "FAILFAST")
        .json(str(file_path))
    )

    normalised = (
        raw
        .withColumn(
            "transaction_id",
            F.trim(F.col("transaction_id")),
        )
        .withColumn(
            "account_id",
            F.trim(F.col("account_id")),
        )
        .withColumn(
            "transaction_type",
            F.upper(F.trim(F.col("transaction_type"))),
        )
        .withColumn(
            "currency_raw",
            F.upper(F.trim(F.col("currency"))),
        )
        .withColumn(
            "amount",
            F.regexp_replace(
                F.trim(F.col("amount")),
                r"^[Rr]\s*",
                "",
            ).cast(MONEY_TYPE),
        )
        .withColumn(
            "transaction_timestamp",
            parse_transaction_timestamp(),
        )
        .withColumn(
            "currency_valid",
            F.col("currency_raw").isin(accepted_currencies),
        )
        .withColumn(
            "currency",
            F.when(
                F.col("currency_raw").isin(accepted_currencies),
                F.lit(standard_currency),
            ).otherwise(F.col("currency_raw")),
        )
        .withColumn(
            "retry_priority",
            F.when(
                F.col("metadata.retry_flag").isNull(),
                F.lit(2),
            )
            .when(
                F.col("metadata.retry_flag") == F.lit(False),
                F.lit(0),
            )
            .otherwise(F.lit(1)),
        )
    )

    missing_required = (
        F.col("transaction_id").isNull()
        | (F.col("transaction_id") == "")
        | F.col("account_id").isNull()
        | (F.col("account_id") == "")
    )

    invalid_type_or_amount = (
        F.col("amount").isNull()
        | F.col("transaction_type").isNull()
        | (~F.col("transaction_type").isin(
            SUPPORTED_TRANSACTION_TYPES
        ))
        | F.col("currency_raw").isNull()
        | (~F.col("currency_valid"))
    )

    invalid_date = F.col("transaction_timestamp").isNull()

    metrics_row = (
        normalised
        .agg(
            F.count("*").alias("input_records"),
            F.sum(
                F.when(missing_required, 1).otherwise(0)
            ).alias("missing_required"),
            F.sum(
                F.when(invalid_type_or_amount, 1).otherwise(0)
            ).alias("invalid_type_or_amount"),
            F.sum(
                F.when(invalid_date, 1).otherwise(0)
            ).alias("invalid_date"),
        )
        .first()
    )

    metrics = {
        key: int(value or 0)
        for key, value in metrics_row.asDict().items()
    }

    valid = normalised.filter(
        (~missing_required)
        & (~invalid_type_or_amount)
        & (~invalid_date)
    )

    valid_before_deduplication = valid.count()

    deduplication_window = (
        Window
        .partitionBy("account_id", "transaction_id")
        .orderBy(
            F.col("retry_priority").asc(),
            F.col("transaction_timestamp").asc(),
            F.col("amount").asc_nulls_last(),
            F.col("transaction_type").asc_nulls_last(),
            F.col("channel").asc_nulls_last(),
        )
    )

    valid = (
        valid
        .withColumn(
            "_duplicate_rank",
            F.row_number().over(deduplication_window),
        )
        .filter(F.col("_duplicate_rank") == 1)
        .drop("_duplicate_rank", "retry_priority", "currency_valid")
    )

    metrics["valid_before_deduplication"] = (
        valid_before_deduplication
    )
    metrics["valid_after_deduplication"] = valid.count()
    metrics["duplicates_removed"] = (
        valid_before_deduplication
        - metrics["valid_after_deduplication"]
    )

    return valid, metrics


def update_current_balances(
    spark: SparkSession,
    events: DataFrame,
    current_balances_path: Path,
) -> None:
    """
    Apply transaction effects to current account balances.

    CREDIT and REVERSAL increase balances.
    DEBIT and FEE decrease balances.
    """

    balance_changes = (
        events
        .withColumn(
            "balance_delta",
            F.when(
                F.col("transaction_type").isin(
                    ["CREDIT", "REVERSAL"]
                ),
                F.abs(F.col("amount")),
            )
            .otherwise(-F.abs(F.col("amount"))),
        )
        .groupBy("account_id")
        .agg(
            F.sum("balance_delta").cast(MONEY_TYPE).alias(
                "balance_delta"
            ),
            F.max("transaction_timestamp").alias(
                "batch_last_transaction_timestamp"
            ),
        )
    )

    existing = (
        spark.read
        .format("delta")
        .load(str(current_balances_path))
    )

    updates = (
        balance_changes.alias("batch")
        .join(
            existing.alias("current"),
            F.col("batch.account_id")
            == F.col("current.account_id"),
            "left",
        )
        .select(
            F.col("batch.account_id").alias("account_id"),
            (
                F.coalesce(
                    F.col("current.current_balance"),
                    F.lit(0).cast(MONEY_TYPE),
                )
                + F.col("batch.balance_delta")
            ).cast(MONEY_TYPE).alias("current_balance"),
            F.greatest(
                F.col("current.last_transaction_timestamp"),
                F.col("batch.batch_last_transaction_timestamp"),
            ).alias("last_transaction_timestamp"),
            F.current_timestamp().alias("updated_at"),
        )
    )

    target = DeltaTable.forPath(
        spark,
        str(current_balances_path),
    )

    (
        target.alias("target")
        .merge(
            updates.alias("source"),
            "target.account_id = source.account_id",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def update_recent_transactions(
    spark: SparkSession,
    events: DataFrame,
    recent_transactions_path: Path,
    recent_limit: int,
    compression: str,
) -> None:
    """Merge new events and retain the latest N transactions per account."""

    incoming = (
        events
        .select(
            "account_id",
            "transaction_id",
            "transaction_timestamp",
            "amount",
            "transaction_type",
            "channel",
        )
        .withColumn(
            "updated_at",
            F.current_timestamp(),
        )
    )

    target = DeltaTable.forPath(
        spark,
        str(recent_transactions_path),
    )

    (
        target.alias("target")
        .merge(
            incoming.alias("source"),
            """
            target.account_id = source.account_id
            AND target.transaction_id = source.transaction_id
            """,
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    all_transactions = (
        spark.read
        .format("delta")
        .load(str(recent_transactions_path))
    )

    ranking_window = (
        Window
        .partitionBy("account_id")
        .orderBy(
            F.col("transaction_timestamp").desc(),
            F.col("updated_at").desc(),
            F.col("transaction_id").desc(),
        )
    )

    retained = (
        all_transactions
        .withColumn(
            "_transaction_rank",
            F.row_number().over(ranking_window),
        )
        .filter(F.col("_transaction_rank") <= recent_limit)
        .drop("_transaction_rank")
        .localCheckpoint(eager=True)
    )

    write_delta_overwrite(
        retained,
        recent_transactions_path,
        compression,
    )


def list_stream_files(stream_dir: Path) -> list[Path]:
    """Return stream JSONL files in chronological filename order."""

    if not stream_dir.is_dir():
        return []

    return sorted(
        path
        for path in stream_dir.glob("stream_*.jsonl")
        if path.is_file()
    )


def process_file(
    spark: SparkSession,
    file_path: Path,
    dim_account_ids: DataFrame,
    current_balances_path: Path,
    recent_transactions_path: Path,
    accepted_currencies: list[str],
    standard_currency: str,
    recent_limit: int,
    compression: str,
) -> None:
    """Process one stream file and update both streaming Gold tables."""

    print(f"\nProcessing stream file: {file_path.name}")

    events, metrics = clean_events(
        spark,
        file_path,
        accepted_currencies,
        standard_currency,
    )

    print(f"  Input records: {metrics['input_records']}")
    print(
        "  Missing required fields: "
        f"{metrics['missing_required']}"
    )
    print(
        "  Invalid type, amount or currency: "
        f"{metrics['invalid_type_or_amount']}"
    )
    print(f"  Invalid dates: {metrics['invalid_date']}")
    print(
        "  Valid before deduplication: "
        f"{metrics['valid_before_deduplication']}"
    )
    print(
        "  Duplicate records removed: "
        f"{metrics['duplicates_removed']}"
    )

    orphaned = events.join(
        dim_account_ids,
        on="account_id",
        how="left_anti",
    )

    orphan_count = orphaned.count()

    valid_events = events.join(
        dim_account_ids,
        on="account_id",
        how="left_semi",
    )

    valid_count = valid_events.count()

    print(f"  Orphaned account events: {orphan_count}")
    print(f"  Accepted events: {valid_count}")

    if valid_count == 0:
        print("  No valid events to apply.")
        return

    valid_events = valid_events.persist(
        StorageLevel.MEMORY_AND_DISK
    )

    try:
        update_current_balances(
            spark,
            valid_events,
            current_balances_path,
        )

        update_recent_transactions(
            spark,
            valid_events,
            recent_transactions_path,
            recent_limit,
            compression,
        )

        print("  Current balances updated.")
        print("  Recent transactions updated.")

    finally:
        valid_events.unpersist()


def run_stream_ingestion() -> None:
    """Run the bounded Stage 3 directory-polling process."""

    config = load_pipeline_config()
    streaming_config = config.get("streaming", {})
    spark_config = config.get("spark", {})

    if not streaming_config.get("enabled", True):
        print("Streaming is disabled in pipeline configuration.")
        return

    stream_dir = resolve_path(
        streaming_config.get("input_path", "data/stream")
    )

    stream_gold_dir = resolve_path(
        streaming_config.get(
            "output_path",
            "data/output/stream_gold",
        )
    )

    gold_dir = resolve_path(
        config["output"].get(
            "gold_path",
            "data/output/gold",
        )
    )

    current_balances_path = stream_gold_dir / "current_balances"
    recent_transactions_path = stream_gold_dir / "recent_transactions"

    poll_interval = int(
        streaming_config.get(
            "processing_interval_seconds",
            10,
        )
    )

    recent_limit = int(
        streaming_config.get(
            "recent_transactions_limit",
            50,
        )
    )

    max_runtime = int(
        os.getenv(
            "STREAM_MAX_RUNTIME_SECONDS",
            str(streaming_config.get("max_runtime_seconds", 900)),
        )
    )

    compression = spark_config.get(
        "parquet_compression",
        "snappy",
    )

    if poll_interval <= 0:
        raise ValueError("Stream polling interval must be positive.")

    if recent_limit <= 0:
        raise ValueError("Recent transaction limit must be positive.")

    if max_runtime <= 0:
        raise ValueError("Stream maximum runtime must be positive.")

    accepted_currencies, standard_currency = get_currency_rules(
        config
    )

    spark = create_spark_session(
        "Nedbank Stage 3 Stream Ingestion"
    )

    dim_accounts = None
    dim_account_ids = None

    try:
        stream_gold_dir.mkdir(
            parents=True,
            exist_ok=True,
        )

        create_empty_tables(
            spark,
            current_balances_path,
            recent_transactions_path,
            compression,
        )

        dim_accounts = load_dim_accounts(
            spark,
            gold_dir,
        ).persist(StorageLevel.MEMORY_AND_DISK)

        account_count = dim_accounts.count()

        print(
            f"\nLoaded {account_count:,} Gold accounts "
            "for stream processing."
        )

        initialise_current_balances(
            spark,
            dim_accounts,
            current_balances_path,
            compression,
        )

        dim_account_ids = (
            dim_accounts
            .select("account_id")
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        if not stream_dir.is_dir():
            print(
                f"\nStream directory not found: {stream_dir}"
            )
            print(
                "Account balances have been initialised. "
                "No stream files are available in this environment."
            )
            return

        processed_files: set[str] = set()
        start_time = time.monotonic()

        print("\nStarting Stage 3 directory polling.")
        print(f"Polling interval: {poll_interval} seconds")
        print(f"Maximum runtime: {max_runtime} seconds")
        print(f"Recent transaction limit: {recent_limit}")

        while True:
            elapsed = time.monotonic() - start_time

            if elapsed >= max_runtime:
                break

            available_files = list_stream_files(stream_dir)

            new_files = [
                path
                for path in available_files
                if path.name not in processed_files
            ]

            for file_path in new_files:
                if time.monotonic() - start_time >= max_runtime:
                    break

                process_file(
                    spark,
                    file_path,
                    dim_account_ids,
                    current_balances_path,
                    recent_transactions_path,
                    accepted_currencies,
                    standard_currency,
                    recent_limit,
                    compression,
                )

                processed_files.add(file_path.name)

            elapsed = time.monotonic() - start_time

            if elapsed < max_runtime:
                time.sleep(
                    min(poll_interval, max_runtime - elapsed)
                )

        print("\nStage 3 polling window completed.")
        print(f"Files processed: {len(processed_files)}")
        print(f"Elapsed time: {time.monotonic() - start_time:.1f}s")

    finally:
        if dim_account_ids is not None:
            dim_account_ids.unpersist()

        if dim_accounts is not None:
            dim_accounts.unpersist()

        stop_spark_session()


if __name__ == "__main__":
    run_stream_ingestion()
