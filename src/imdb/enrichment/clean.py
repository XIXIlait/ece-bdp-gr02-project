"""Enrichment step 3 (Spark): schema enforcement, cleaning, lineage.

Reads the JSONL collected by imdb.enrichment.fetch with an explicit schema,
normalises the text, joins it back to the IMDb targets and writes:
- data/enrichment/films_enriched    one row per (film, genre, year rank)
- data/enrichment/people_enriched   PRINCIPALS_PER_FILM principals per film:
  the first credited ones that have a biography, completed with the first
  credited ones without biography when fewer are available
Each row keeps its lineage (source_url, wikidata_url, source_api,
retrieved_at) and a human readable note when information is missing.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from imdb import config, io
from imdb.enrichment.select import PRINCIPALS_PER_FILM

LINEAGE = ["wikidata_url", "wikipedia_title", "source_url", "source_api",
           "retrieved_at", "status"]
FILM_SCHEMA = StructType([StructField(c, StringType(), True) for c in
                          ["tconst", "synopsis", "synopsis_section"]
                          + LINEAGE])
PEOPLE_SCHEMA = StructType([StructField(c, StringType(), True) for c in
                            ["nconst", "biography"] + LINEAGE])

NOTES = {
    "ok": None,
    "no_wikidata_item": "No Wikidata item linked to this IMDb id.",
    "no_english_wikipedia_article":
        "The Wikidata item has no English Wikipedia article.",
    "wikipedia_page_missing": "The Wikipedia page could not be read.",
    "no_plot_section_lead_used":
        "No plot section on Wikipedia: the lead section is used instead.",
}


def clean_text(col):
    text = F.regexp_replace(F.col(col), r"\s+", " ")
    text = F.trim(text)
    return F.when(text == "", None).otherwise(text)


def note(status_col="status"):
    expr = F.lit(None).cast("string")
    for status, message in NOTES.items():
        if message:
            expr = F.when(F.col(status_col) == status,
                          F.lit(message)).otherwise(expr)
    return expr


def main():
    spark = config.get_spark("imdb_enrichment_clean")
    raw = config.ENRICHMENT / "raw"
    films_raw = (spark.read.schema(FILM_SCHEMA).json(str(raw / "films.jsonl"))
                 .dropDuplicates(["tconst"]))
    people_raw = (spark.read.schema(PEOPLE_SCHEMA)
                  .json(str(raw / "people.jsonl"))
                  .dropDuplicates(["nconst"]))

    films_raw = (films_raw
                 .withColumn("synopsis", clean_text("synopsis"))
                 .withColumn("retrieved_at",
                             F.to_timestamp("retrieved_at"))
                 .withColumn("synopsis_words",
                             F.size(F.split("synopsis", " ")))
                 .withColumn("synopsis_words", F.when(
                     F.col("synopsis").isNull(), 0)
                     .otherwise(F.col("synopsis_words")))
                 .withColumn("note", note()))
    people_raw = (people_raw
                  .withColumn("biography", clean_text("biography"))
                  .withColumn("retrieved_at",
                              F.to_timestamp("retrieved_at"))
                  .withColumn("note", note()))

    targets_films = spark.read.parquet(
        str(config.ENRICHMENT / "targets_films"))
    targets_people = spark.read.parquet(
        str(config.ENRICHMENT / "targets_people"))
    names = io.read_clean(spark, "name.basics").select(
        "nconst", "primaryName", "birthYear", "deathYear",
        "primaryProfession")

    films = (targets_films.join(films_raw, "tconst", "left")
             .withColumn("status", F.coalesce("status", F.lit("not_fetched")))
             .withColumn("note", F.coalesce(
                 "note", F.when(F.col("status") == "not_fetched",
                                "Not collected yet."))))
    people = (targets_people.join(names, "nconst", "left")
              .join(people_raw, "nconst", "left")
              .withColumn("status", F.coalesce("status", F.lit("not_fetched")))
              .withColumn("note", F.coalesce(
                  "note", F.when(F.col("status") == "not_fetched",
                                 "Not collected yet."))))
    w = Window.partitionBy("tconst").orderBy(
        F.col("biography").isNull(), "ordering")
    people = (people.withColumn("principal_rank", F.row_number().over(w))
              .filter(F.col("principal_rank") <= PRINCIPALS_PER_FILM))

    io.write_parquet(films, config.ENRICHMENT / "films_enriched", 4)
    io.write_parquet(people, config.ENRICHMENT / "people_enriched", 4)
    films = spark.read.parquet(str(config.ENRICHMENT / "films_enriched"))
    people = spark.read.parquet(str(config.ENRICHMENT / "people_enriched"))

    unique_films = films.dropDuplicates(["tconst"])
    unique_people = people.dropDuplicates(["nconst"])
    io.save_result(unique_films.groupBy("status").count(),
                   "enrichment_films_status", order_by=[F.desc("count")])
    io.save_result(unique_people.groupBy("status").count(),
                   "enrichment_people_status", order_by=[F.desc("count")])
    io.save_result(unique_films.filter(F.col("synopsis").isNotNull())
                   .groupBy("synopsis_section").agg(
                       F.count("*").alias("films"),
                       F.round(F.avg("synopsis_words")).alias("avg_words")),
                   "enrichment_synopsis_sections",
                   order_by=[F.desc("films")])
    per_film = (people.groupBy("tconst").agg(
        F.sum((F.col("biography").isNotNull()).cast("int"))
        .alias("bios")).groupBy("bios").count())
    io.save_result(per_film, "enrichment_biographies_per_film",
                   order_by=["bios"])
    io.save_result(films.filter(F.col("synopsis").isNotNull()).select(
        "genre", "startYear", "rank", "primaryTitle", "source_url",
        F.concat(F.substring("synopsis", 1, 160), F.lit("...")).alias(
            "synopsis_start")),
        "enrichment_sample_films", limit=15,
        order_by=[F.desc("startYear"), "genre", "rank"])
    io.save_result(people.filter(F.col("biography").isNotNull())
                   .dropDuplicates(["nconst"]).select(
                       "primaryName", "category", "source_url",
                       F.concat(F.substring("biography", 1, 160),
                                F.lit("...")).alias("biography_start")),
                   "enrichment_sample_people", limit=15,
                   order_by=["primaryName"])
    summary = {
        "film_rows": films.count(),
        "unique_films": unique_films.count(),
        "films_with_synopsis": unique_films
        .filter(F.col("synopsis").isNotNull()).count(),
        "people_rows": people.count(),
        "unique_people": unique_people.count(),
        "people_with_biography": unique_people
        .filter(F.col("biography").isNotNull()).count(),
    }
    io.save_json(summary, "enrichment_summary")
    print(summary)
    spark.stop()


if __name__ == "__main__":
    main()
