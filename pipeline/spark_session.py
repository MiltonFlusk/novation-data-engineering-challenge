"""Centralised Spark and Delta Lake session management."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from pipeline.config_loader import load_pipeline_config


DELTA_JARS = [
    Path("/root/.ivy2/jars/io.delta_delta-spark_2.12-3.1.0.jar"),
    Path("/root/.ivy2/jars/io.delta_delta-storage-3.1.0.jar"),
]


def create_spark_session(app_name: str | None = None) -> SparkSession:
    """Create or retrieve the shared Spark session."""

    config = load_pipeline_config()
    settings = config.get("spark", {})

    application_name = (
        app_name
        or settings.get(
            "app_name",
            "nedbank-data-engineering-pipeline",
        )
    )

    master = settings.get("master", "local[2]")

    shuffle_partitions = int(
        settings.get("shuffle_partitions", 2)
    )

    default_parallelism = int(
        settings.get("default_parallelism", 2)
    )

    timezone = settings.get("session_timezone", "UTC")

    compression = settings.get(
        "parquet_compression",
        "snappy",
    )

    missing_jars = [
        str(jar)
        for jar in DELTA_JARS
        if not jar.is_file()
    ]

    if missing_jars:
        raise FileNotFoundError(
            f"Required Delta Lake JAR files are missing: {missing_jars}"
        )

    jar_paths = ",".join(str(jar) for jar in DELTA_JARS)

    builder = (
        SparkSession.builder
        .appName(application_name)
        .master(master)

        # Load the Delta Lake libraries already installed in Docker.
        .config("spark.jars", jar_paths)

        # Delta Lake integration.
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )

        # Resource management.
        .config(
            "spark.sql.shuffle.partitions",
            str(shuffle_partitions),
        )
        .config(
            "spark.default.parallelism",
            str(default_parallelism),
        )

        # Query optimisation.
        .config("spark.sql.adaptive.enabled", "true")
        .config(
            "spark.sql.adaptive.coalescePartitions.enabled",
            "true",
        )

        # Consistent timestamps.
        .config("spark.sql.session.timeZone", timezone)

        # Storage configuration.
        .config(
            "spark.sql.parquet.compression.codec",
            compression,
        )

        # Runtime configuration.
        .config(
            "spark.ui.enabled",
            str(settings.get("ui_enabled", False)).lower(),
        )
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
    )

    spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    return spark


def stop_spark_session() -> None:
    """
    Stop the active Spark session without ever raising.

    This is called from `finally` blocks. If the JVM has already
    terminated (for example after an OutOfMemoryError), the Py4J gateway
    is gone and both getActiveSession() and stop() can raise. Raising
    here would replace the original exception, so failures are logged
    and swallowed.
    """

    try:
        spark = SparkSession.getActiveSession()

        if spark is not None:
            spark.stop()

    except Exception as error:  # noqa: BLE001
        print(
            "WARNING: Spark shutdown did not complete cleanly "
            f"({type(error).__name__}): {error}",
            flush=True,
        )