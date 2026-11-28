"""Build the SparkSession: Kafka connector, Delta Lake and Azure Data Lake (ABFS)."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

from .config import Config

SPARK_VERSION = "3.5.5"
DELTA_VERSION = "3.3.2"
HADOOP_AZURE_VERSION = "3.3.4"  # must match the Hadoop client bundled with Spark 3.5

DEFAULT_PACKAGES = ",".join([
    f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}",
    f"io.delta:delta-spark_2.12:{DELTA_VERSION}",
    f"org.apache.hadoop:hadoop-azure:{HADOOP_AZURE_VERSION}",
])


def build_session(cfg: Config, app_name: str = "crypto-streaming") -> SparkSession:
    # SPARK_JARS_PACKAGES="" turns the downloads off (unit tests use parquet, no Kafka).
    packages = os.environ.get("SPARK_JARS_PACKAGES", DEFAULT_PACKAGES)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.stateStore.stateSchemaCheck", "true")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if packages:
        builder = builder.config("spark.jars.packages", packages)
        if os.environ.get("SPARK_IVY_DIR"):
            builder = builder.config("spark.jars.ivy", os.environ["SPARK_IVY_DIR"])
    if cfg.is_delta:
        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
    if cfg.azure_storage_account and cfg.azure_storage_key:
        host = f"{cfg.azure_storage_account}.dfs.core.windows.net"
        builder = builder.config(f"spark.hadoop.fs.azure.account.key.{host}",
                                 cfg.azure_storage_key)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark
