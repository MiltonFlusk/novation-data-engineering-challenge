"""Bronze ingestion for the Nedbank Data Engineering Challenge."""

from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, current_timestamp, from_json, lit

from pipeline.config_loader import (
    load_pipeline_config,
    resolve_path,
)
from pipeline.spark_session import create_spark_session


def validate_inputs(config: dict) -> dict[str, Path]:
    """Validate all required source files before starting ingestion."""

    input_config = config["input"]

    input_files = {
        "accounts": resolve_path(input_config["accounts_path"]),
        "customers": resolve_path(input_config["customers_path"]),
        "transactions": resolve_path(input_config["transactions_path"]),
    }

    print("\n=== INPUT VALIDATION ===")

    for dataset, path in input_files.items():
        if not path.is_file():
            raise FileNotFoundError(
                f"Required input file for {dataset} was not found: {path}"
            )

        print(f"{dataset}: {path} [FOUND]")

    print("Input validation successful.\n")

    return input_files


def add_metadata(
    df: DataFrame,
    source_file: str,
) -> DataFrame:
    """Add ingestion metadata without modifying source columns."""

    reserved_columns = {
        "ingestion_timestamp",
        "source_file",
    }

    conflicts = reserved_columns.intersection(df.columns)

    if conflicts:
        raise ValueError(
            f"Source contains reserved metadata columns: {sorted(conflicts)}"
        )

    return (
        df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file", lit(source_file))
    )


def read_source(
    spark,
    dataset: str,
    source_path: Path,
) -> DataFrame:
    """Read a source dataset using its appropriate format."""

    print(f"\nReading {dataset}: {source_path}")

    if dataset in {"accounts", "customers"}:
        df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("inferSchema", "false")
            .option("mode", "FAILFAST")
            .load(str(source_path))
        )

    elif dataset == "transactions":
        # Infer the source schema while retaining the original JSON structure.
        transaction_schema = (
            spark.read
            .format("json")
            .option("mode", "FAILFAST")
            .load(str(source_path))
            .schema
        )

        # Read the original JSON lines so the amount's JSON type is preserved.
        raw_transactions = spark.read.text(str(source_path))

        df = (
            raw_transactions
            .select(
                from_json(
                    col("value"),
                    transaction_schema,
                    {"mode": "FAILFAST"},
                ).alias("record"),
                col("value").alias("_raw_json"),
            )
            .select(
                "record.*",
                col("_raw_json")
                .rlike(r'"amount"\s*:\s*"')
                .alias("amount_is_string"),
            )
        )

    else:
        raise ValueError(f"Unsupported dataset: {dataset}")

    return df


def write_bronze(
    df: DataFrame,
    output_path: Path,
    dataset: str,
) -> None:
    """Write a Bronze dataset as a Delta table."""

    print(f"Writing Bronze {dataset} to: {output_path}")

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("compression", "snappy")
        .save(str(output_path))
    )

    print(f"Bronze {dataset} written successfully.")


def ingest_dataset(
    spark,
    dataset: str,
    source_path: Path,
    bronze_root: Path,
) -> None:
    """Read, enrich and write one source dataset."""

    df = read_source(
        spark=spark,
        dataset=dataset,
        source_path=source_path,
    )

    df = add_metadata(
        df=df,
        source_file=source_path.name,
    )

    output_path = bronze_root / dataset

    write_bronze(
        df=df,
        output_path=output_path,
        dataset=dataset,
    )


def main() -> None:
    """Execute the complete Bronze ingestion stage."""

    print("=" * 70)
    print("STARTING BRONZE INGESTION")
    print("=" * 70)

    config = load_pipeline_config()

    # Validate all inputs before creating Spark or writing output.
    input_files = validate_inputs(config)

    bronze_root = resolve_path(
        config["output"]["bronze_path"]
    )

    spark = create_spark_session("Bronze Ingestion")

    try:
        for dataset, source_path in input_files.items():
            ingest_dataset(
                spark=spark,
                dataset=dataset,
                source_path=source_path,
                bronze_root=bronze_root,
            )

        print("\n" + "=" * 70)
        print("BRONZE INGESTION COMPLETED SUCCESSFULLY")
        print("=" * 70)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
