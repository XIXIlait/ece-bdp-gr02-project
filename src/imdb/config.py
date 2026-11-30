"""Paths and Spark session shared by all the jobs."""

import os
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(os.environ.get("PROJECT_ROOT",
                           Path(__file__).resolve().parents[2]))
DATA = ROOT / "data"
RAW = DATA / "raw"
PARQUET = DATA / "parquet"
CLEAN = DATA / "clean"
ENRICHMENT = DATA / "enrichment"
STREAMING = DATA / "streaming"
RESULTS = ROOT / "results"

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0"

FIRST_YEAR = 1980
LAST_YEAR = 2025
FEATURE_MIN_MINUTES = 40


def get_spark(app_name, kafka=False):
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory",
                os.environ.get("SPARK_DRIVER_MEMORY", "5g"))
        .config("spark.sql.shuffle.partitions",
                os.environ.get("SPARK_SHUFFLE_PARTITIONS", "64"))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if kafka:
        builder = builder.config("spark.jars.packages", KAFKA_PACKAGE)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
