"""SparkSession factory with the Iceberg catalog wired in."""

from __future__ import annotations

import logging
import os

from pyspark.sql import SparkSession

from pulse.config import Settings, get_settings

log = logging.getLogger(__name__)

ICEBERG_RUNTIME = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1"


def build_spark(app_name: str, settings: Settings | None = None) -> SparkSession:
    """Create (or reuse) a SparkSession with an Iceberg catalog named ``settings.catalog_name``.

    Two catalog modes:

    * ``jdbc`` (default): Iceberg JDBC catalog in Postgres, table data on S3-compatible
      storage through Iceberg's ``S3FileIO``. Used by the Docker stack.
    * ``hadoop``: file-system catalog in a local directory. Used by tests and smoke runs,
      where the Iceberg runtime jar is pulled with ``spark.jars.packages``.
    """
    s = settings or get_settings()
    cat = f"spark.sql.catalog.{s.catalog_name}"
    builder = (
        SparkSession.builder.appName(app_name)
        .master(s.spark_master)
        .config("spark.driver.memory", s.spark_driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(s.spark_shuffle_partitions))
        .config("spark.ui.showConsoleProgress", "false")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(cat, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{cat}.warehouse", s.warehouse_uri)
        .config("spark.sql.defaultCatalog", s.catalog_name)
    )
    if s.catalog_type == "hadoop":
        builder = builder.config(f"{cat}.type", "hadoop")
        if not os.environ.get("PULSE_SKIP_JAR_DOWNLOAD"):
            builder = builder.config("spark.jars.packages", ICEBERG_RUNTIME)
    else:
        builder = (
            builder.config(f"{cat}.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
            .config(f"{cat}.uri", s.catalog_jdbc_url)
            .config(f"{cat}.jdbc.user", s.catalog_user)
            .config(f"{cat}.jdbc.password", s.catalog_password)
            .config(f"{cat}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config(f"{cat}.s3.endpoint", s.s3_endpoint)
            .config(f"{cat}.s3.path-style-access", "true")
            .config(f"{cat}.s3.access-key-id", s.s3_access_key)
            .config(f"{cat}.s3.secret-access-key", s.s3_secret_key)
            .config(f"{cat}.client.region", s.s3_region)
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    log.info("spark session %s ready (catalog=%s, %s)", app_name, s.catalog_name, s.catalog_type)
    return spark
