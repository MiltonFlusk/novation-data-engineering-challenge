from pipeline.spark_session import create_spark_session
from delta.tables import DeltaTable


spark = create_spark_session("DeltaHistoryAudit")

paths = {
    "SILVER CUSTOMERS": "/data/output/silver/customers",
    "SILVER ACCOUNTS": "/data/output/silver/accounts",
    "SILVER TRANSACTIONS": "/data/output/silver/transactions",
    "GOLD CUSTOMERS": "/data/output/gold/dim_customers",
    "GOLD ACCOUNTS": "/data/output/gold/dim_accounts",
    "GOLD FACT TRANSACTIONS": "/data/output/gold/fact_transactions",
}

try:
    for name, path in paths.items():
        print("\n" + "=" * 75)
        print(name)
        print("=" * 75)

        delta_table = DeltaTable.forPath(spark, path)

        history = delta_table.history(5)

        history.select(
            "version",
            "timestamp",
            "operation",
            "operationMetrics",
        ).show(truncate=False)

        count = (
            spark.read
            .format("delta")
            .load(path)
            .count()
        )

        print(f"ACTUAL DELTA ROW COUNT: {count:,}")

finally:
    spark.stop()