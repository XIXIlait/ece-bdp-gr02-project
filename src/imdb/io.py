"""Reading and writing helpers."""

import json

from pyspark.sql import functions as F

from imdb import config
from imdb.schemas import RAW_SCHEMAS, table_name

IMDB_NULL = "\\N"


def read_raw(spark, table):
    """Read a raw IMDb TSV with every column as a string.

    IMDb files use tabs, no quoting (titles contain double quotes) and the
    literal \\N for missing values, which is kept as is here.
    """
    path = str(config.RAW / f"{table}.tsv.gz")
    return (
        spark.read.option("sep", "\t")
        .option("header", "true")
        .option("quote", "")
        .option("escape", "")
        .option("mode", "PERMISSIVE")
        .schema(RAW_SCHEMAS[table])
        .csv(path)
    )


def raw_parquet_path(table):
    return str(config.PARQUET / table_name(table))


def clean_path(table):
    return str(config.CLEAN / table_name(table))


def read_raw_parquet(spark, table):
    return spark.read.parquet(raw_parquet_path(table))


def read_clean(spark, table):
    return spark.read.parquet(clean_path(table))


def write_parquet(df, path, partitions=None):
    if partitions:
        df = df.repartition(partitions)
    df.write.mode("overwrite").parquet(str(path))


def save_result(df, name, limit=None, order_by=None):
    """Collect a small result and save it as CSV and Markdown in results/."""
    if order_by is not None:
        df = df.orderBy(*order_by)
    if limit:
        df = df.limit(limit)
    pdf = df.toPandas()
    pdf = pdf.astype(object).where(pdf.notna(), None)
    config.RESULTS.mkdir(parents=True, exist_ok=True)
    pdf.to_csv(config.RESULTS / f"{name}.csv", index=False)
    (config.RESULTS / f"{name}.md").write_text(
        pdf.to_markdown(index=False, missingval="") + "\n", encoding="utf-8")
    return pdf


def save_json(obj, name):
    config.RESULTS.mkdir(parents=True, exist_ok=True)
    (config.RESULTS / f"{name}.json").write_text(
        json.dumps(obj, indent=2, default=str), encoding="utf-8")


def null_if_imdb_null(col):
    return F.when(F.col(col) == IMDB_NULL, None).otherwise(F.col(col))
