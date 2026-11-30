"""Convert the raw IMDb TSV files to Parquet (all columns kept as strings).

Gzip files cannot be split, so every later job reads this Parquet copy
instead of the TSV files: it is columnar, splittable and much faster.
"""

from pyspark.sql import functions as F

from imdb import config, io
from imdb.schemas import TABLE_COLUMNS

PARTITIONS = {"title.akas": 32, "title.principals": 48, "name.basics": 16,
              "title.basics": 16}


def main():
    spark = config.get_spark("imdb_ingest")
    counts = {}
    for table in TABLE_COLUMNS:
        df = io.read_raw(spark, table)
        io.write_parquet(df, io.raw_parquet_path(table),
                         PARTITIONS.get(table, 8))
        parquet = io.read_raw_parquet(spark, table)
        counts[table] = parquet.count()
        corrupt = (parquet.filter(F.col(TABLE_COLUMNS[table][-1]).isNull())
                   .count())
        print(f"{table}: {counts[table]:,} rows "
              f"({corrupt:,} rows with an empty last column)")
    io.save_json(counts, "row_counts")
    spark.stop()


if __name__ == "__main__":
    main()
