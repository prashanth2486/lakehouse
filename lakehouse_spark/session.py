from __future__ import annotations

import os

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    """Build a SparkSession configured for Iceberg on local filesystem."""
    warehouse = os.getenv(
        "ICEBERG_WAREHOUSE",
        "file:///opt/project/mnc-lakehouse/lakehouse/warehouse",
    )
    spark_package = os.getenv(
        "ICEBERG_SPARK_PACKAGE",
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2",
    )

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", warehouse)
        .config("spark.sql.session.timeZone", "UTC")
    )

    if spark_package:
        builder = builder.config("spark.jars.packages", spark_package)

    return builder.getOrCreate()
