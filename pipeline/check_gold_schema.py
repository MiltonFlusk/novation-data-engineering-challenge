"""Inspect published Gold Delta table schemas and record counts."""

from pipeline.config_loader import (
    load_pipeline_config,
    resolve_path,
)

from pipeline.spark_session import (
    create_spark_session,
    stop_spark_session,
)


def main():
    config = load_pipeline_config()
    gold_dir = resolve_path(config["output"]["gold_path"])

    tables = {
        "dim_accounts": gold_dir / "dim_accounts",
        "dim_customers": gold_dir / "dim_customers",
        "fact_transactions": gold_dir / "fact_transactions",
    }

    spark = create_spark_session("Gold Schema Inspection")

    try:
        for name, path in tables.items():
            print("\n" + "=" * 80)
            print(name)
            print("=" * 80)

            if not path.is_dir():
                raise FileNotFoundError(
                    f"Gold Delta table not found: {path}"
                )

            df = (
                spark.read
                .format("delta")
                .load(str(path))
            )

            print("Row count:", df.count())
            print("Column count:", len(df.columns))

            print("Columns:")
            for column in df.columns:
                print(" -", column)

            print("\nSchema:")
            df.printSchema()

    finally:
        stop_spark_session()


if __name__ == "__main__":
    main()