"""SparkSession factory configured for lightweight local execution."""

import os
from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "LargeScaleRetailAnalytics") -> SparkSession:
    """Create or retrieve a local SparkSession with safe local networking defaults."""
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    spark = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
