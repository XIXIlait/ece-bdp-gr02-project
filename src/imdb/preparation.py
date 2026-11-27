"""Data preparation: null profiling, data quality checks and cleaning.

Inputs: data/parquet (raw strings written by imdb.ingest).
Outputs:
- results/prep_null_profile.*      % of null / empty values per column
- results/prep_top5_null_columns.*
- results/prep_quality_issues.*    every check, its count and its handling
- results/prep_clean_row_counts.*  rows before and after cleaning
- data/clean/<table>               typed and cleaned Parquet tables
"""

from pyspark.sql import functions as F

from imdb import config, io
from imdb.schemas import (ARRAY_COLUMNS, PRIMARY_KEYS, TABLE_COLUMNS,
                          TYPED_COLUMNS)

CURRENT_YEAR = 2026
MAX_AGE = 120


def is_null(col):
    return F.col(col).isNull() | (F.col(col) == io.IMDB_NULL)


def is_empty(col):
    return ~is_null(col) & (F.trim(F.col(col)) == "")


def null_profile(spark):
    rows = []
    for table, columns in TABLE_COLUMNS.items():
        df = io.read_raw_parquet(spark, table)
        aggs = [F.count(F.lit(1)).alias("total")]
        for c in columns:
            aggs.append(F.sum(is_null(c).cast("long")).alias(f"{c}__null"))
            aggs.append(F.sum(is_empty(c).cast("long")).alias(f"{c}__empty"))
        stats = df.agg(*aggs).collect()[0].asDict()
        total = stats["total"]
        for c in columns:
            nulls, empties = stats[f"{c}__null"], stats[f"{c}__empty"]
            rows.append((table, c, total, nulls, empties,
                         round(100 * nulls / total, 3),
                         round(100 * empties / total, 3),
                         round(100 * (nulls + empties) / total, 3)))
    return spark.createDataFrame(rows, [
        "table", "column", "rows", "null_count", "empty_count", "null_pct",
        "empty_pct", "missing_pct"])


def typed(spark, table):
    """Raw strings -> trimmed values, \\N and empty strings -> null, casts,
    comma separated lists -> arrays."""
    df = io.read_raw_parquet(spark, table)
    for c in TABLE_COLUMNS[table]:
        value = F.trim(F.col(c))
        df = df.withColumn(
            c, F.when(is_null(c) | (value == ""), None).otherwise(value))
    for c, kind in TYPED_COLUMNS[table].items():
        df = (df.withColumn(f"{c}__raw", F.col(c))
              .withColumn(c, F.col(c).try_cast(kind)))
    for c in ARRAY_COLUMNS[table]:
        df = df.withColumn(c, F.split(F.col(c), ","))
    return df


class Checks:
    """Collects (check, table, count, handling) rows."""

    def __init__(self, spark):
        self.spark = spark
        self.rows = []

    def add(self, check, table, count, total, handling):
        pct = round(100 * count / total, 4) if total else 0.0
        self.rows.append((check, table, int(count), int(total), pct,
                          handling))
        print(f"  {table:17} {check:55} {count:>12,}")

    def to_df(self):
        return self.spark.createDataFrame(self.rows, [
            "check", "table", "count", "rows", "pct", "handling"])


def bad_casts(checks, table, df, total):
    for c in TYPED_COLUMNS[table]:
        n = df.filter(F.col(f"{c}__raw").isNotNull()
                      & F.col(c).isNull()).count()
        checks.add(f"non numeric value in {c}", table, n, total,
                   "value set to null")


def duplicates(checks, table, df, total):
    keys = PRIMARY_KEYS[table]
    n = total - df.select(*keys).distinct().count()
    checks.add(f"duplicate primary key ({', '.join(keys)})", table, n, total,
               "duplicates removed (first row kept)")
    return df.dropDuplicates(keys)


def orphans(df, key, parent, parent_key):
    return df.join(parent.select(F.col(parent_key).alias(key)), key,
                   "left_anti")


def clean_array(df, col, valid_ids):
    """Remove from an array column the ids that do not exist in valid_ids."""
    exploded = (df.select("_rid", F.posexplode(col).alias("pos", "id"))
                .join(valid_ids.select(F.col(valid_ids.columns[0])
                                       .alias("id")), "id", "left_semi")
                .groupBy("_rid")
                .agg(F.sort_array(F.collect_list(F.struct("pos", "id")))
                     .alias("kept")))
    return (df.drop(col).join(exploded, "_rid", "left")
            .withColumn(col, F.col("kept.id")).drop("kept"))


def main():
    spark = config.get_spark("imdb_preparation")

    print("1. Null / empty profile")
    profile = null_profile(spark)
    io.save_result(profile, "prep_null_profile",
                   order_by=["table", "column"])
    io.save_result(profile.filter(F.col("missing_pct") > 0),
                   "prep_top5_null_columns", limit=5,
                   order_by=[F.desc("missing_pct"), "table"])

    print("2. Quality checks and cleaning")
    checks = Checks(spark)
    totals = {}
    df = {}
    for table in TABLE_COLUMNS:
        df[table] = typed(spark, table)
        totals[table] = df[table].count()
        bad_casts(checks, table, df[table], totals[table])
        df[table] = duplicates(checks, table, df[table], totals[table])

    basics, names = df["title.basics"], df["name.basics"]

    def flag(table, check, cond, handling):
        n = df[table].filter(cond).count()
        checks.add(check, table, n, totals[table], handling)

    flag("name.basics", "death year before birth year",
         F.col("deathYear") < F.col("birthYear"),
         "both years set to null (we cannot know which one is wrong)")
    flag("name.basics", f"birth year after {CURRENT_YEAR}",
         F.col("birthYear") > CURRENT_YEAR, "birth year set to null")
    flag("name.basics", f"death year after {CURRENT_YEAR}",
         F.col("deathYear") > CURRENT_YEAR, "death year set to null")
    flag("name.basics", f"age at death above {MAX_AGE} years",
         F.col("deathYear") - F.col("birthYear") > MAX_AGE,
         "both years set to null")
    flag("name.basics", "birth year before 1000",
         F.col("birthYear") < 1000, "birth year set to null")
    flag("title.basics", "end year before start year",
         F.col("endYear") < F.col("startYear"), "end year set to null")
    flag("title.basics", "runtime of 0 minutes or less",
         F.col("runtimeMinutes") <= 0, "runtime set to null")
    flag("title.basics", "runtime above 24 hours",
         F.col("runtimeMinutes") > 24 * 60,
         "kept (some experimental films are that long), flagged")
    flag("title.basics", "isAdult different from 0 and 1",
         ~F.col("isAdult").isin(0, 1), "value set to null")
    flag("title.basics", "more than 3 genres",
         F.size("genres") > 3, "kept")
    flag("title.basics", f"start year after {CURRENT_YEAR} (announced)",
         F.col("startYear") > CURRENT_YEAR,
         "kept (announced titles), excluded by the year filters")
    flag("title.ratings", "average rating outside [1, 10]",
         ~F.col("averageRating").between(1, 10), "row removed")
    flag("title.ratings", "number of votes of 0 or less",
         F.col("numVotes") <= 0, "row removed")
    flag("title.episode", "episode that is its own parent",
         F.col("tconst") == F.col("parentTconst"), "row removed")
    flag("title.episode", "season or episode number of 0 or less",
         (F.col("seasonNumber") <= 0) | (F.col("episodeNumber") <= 0),
         "number set to null")

    bad_life = ((F.col("deathYear") < F.col("birthYear"))
                | (F.col("deathYear") - F.col("birthYear") > MAX_AGE))
    names = (names
             .withColumn("birthYear", F.when(
                 bad_life | (F.col("birthYear") > CURRENT_YEAR)
                 | (F.col("birthYear") < 1000), None)
                 .otherwise(F.col("birthYear")))
             .withColumn("deathYear", F.when(
                 bad_life | (F.col("deathYear") > CURRENT_YEAR), None)
                 .otherwise(F.col("deathYear"))))
    basics = (basics
              .withColumn("endYear", F.when(
                  F.col("endYear") < F.col("startYear"), None)
                  .otherwise(F.col("endYear")))
              .withColumn("runtimeMinutes", F.when(
                  F.col("runtimeMinutes") <= 0, None)
                  .otherwise(F.col("runtimeMinutes")))
              .withColumn("isAdult", F.when(
                  F.col("isAdult").isin(0, 1), F.col("isAdult"))))
    ratings = df["title.ratings"].filter(
        F.col("averageRating").between(1, 10) & (F.col("numVotes") > 0))
    episode = (df["title.episode"]
               .filter(F.col("tconst") != F.col("parentTconst"))
               .withColumn("seasonNumber", F.when(
                   F.col("seasonNumber") > 0, F.col("seasonNumber")))
               .withColumn("episodeNumber", F.when(
                   F.col("episodeNumber") > 0, F.col("episodeNumber"))))

    print("3. Foreign keys")
    title_ids = basics.select("tconst").cache()
    name_ids = names.select("nconst").cache()

    def fk(child_table, child, key, parent, parent_key, parent_name):
        n = orphans(child, key, parent, parent_key).count()
        checks.add(f"{key} not found in {parent_name}", child_table, n,
                   totals[child_table], "row removed")
        return child.join(parent.select(F.col(parent_key).alias(key)), key,
                          "left_semi")

    ratings = fk("title.ratings", ratings, "tconst", title_ids, "tconst",
                 "title.basics")
    crew = fk("title.crew", df["title.crew"], "tconst", title_ids, "tconst",
              "title.basics")
    episode = fk("title.episode", episode, "tconst", title_ids, "tconst",
                 "title.basics")
    episode = fk("title.episode", episode, "parentTconst", title_ids,
                 "tconst", "title.basics")
    akas = fk("title.akas", df["title.akas"], "titleId", title_ids,
              "tconst", "title.basics")
    principals = fk("title.principals", df["title.principals"], "tconst",
                    title_ids, "tconst", "title.basics")
    principals = fk("title.principals", principals, "nconst", name_ids,
                    "nconst", "name.basics")

    for col in ["directors", "writers"]:
        ids = crew.select(F.explode(col).alias("nconst"))
        n = orphans(ids, "nconst", name_ids, "nconst").count()
        checks.add(f"{col} id not found in name.basics", "title.crew", n,
                   totals["title.crew"], "id removed from the list")
    ids = names.select(F.explode("knownForTitles").alias("tconst"))
    n = orphans(ids, "tconst", title_ids, "tconst").count()
    checks.add("knownForTitles id not found in title.basics", "name.basics",
               n, totals["name.basics"], "id removed from the list")

    crew = crew.withColumn("_rid", F.col("tconst"))
    crew = clean_array(crew, "directors", name_ids)
    crew = clean_array(crew, "writers", name_ids).drop("_rid")
    names = names.withColumn("_rid", F.col("nconst"))
    names = clean_array(names, "knownForTitles", title_ids).drop("_rid")

    life = principals.join(
        names.select("nconst", "birthYear", "deathYear"), "nconst").join(
        basics.select("tconst", "startYear"), "tconst")
    n = life.filter(F.col("startYear") < F.col("birthYear")).count()
    checks.add("person credited on a title released before birth",
               "title.principals", n, totals["title.principals"],
               "kept, flagged (archive footage or wrong year)")
    n = life.filter(F.col("startYear") > F.col("deathYear") + 10).count()
    checks.add("person credited more than 10 years after death",
               "title.principals", n, totals["title.principals"],
               "kept, flagged (archive footage, posthumous releases)")

    quality = checks.to_df()
    io.save_result(quality, "prep_quality_issues")

    print("4. Writing clean tables")
    clean = {"title.basics": basics, "name.basics": names,
             "title.ratings": ratings, "title.crew": crew,
             "title.episode": episode, "title.akas": akas,
             "title.principals": principals}
    partitions = {"title.akas": 32, "title.principals": 48,
                  "name.basics": 16, "title.basics": 16}
    counts = []
    for table, data in clean.items():
        data = data.drop(*[c for c in data.columns if c.endswith("__raw")])
        io.write_parquet(data, io.clean_path(table),
                         partitions.get(table, 8))
        after = io.read_clean(spark, table).count()
        counts.append((table, totals[table], after, totals[table] - after))
        print(f"  {table}: {totals[table]:,} -> {after:,}")
    io.save_result(spark.createDataFrame(
        counts, ["table", "rows_before", "rows_after", "rows_removed"]),
        "prep_clean_row_counts")
    spark.stop()


if __name__ == "__main__":
    main()
