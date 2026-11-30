"""Enrichment step 1 (Spark): select the films and principals to enrich.

Films: feature-length movies released between FIRST_YEAR and LAST_YEAR,
top TOP_N per (genre, year) ranked by a weighted rating that pulls films
with few votes towards the global mean:
    WR = v / (v + m) * R + m / (v + m) * C
(v votes, R rating, m = PRIOR_VOTES, C = mean rating of the candidates).
Principals: the CANDIDATES_PER_FILM first credited people of each film
(IMDb "ordering" column) are collected; the cleaning step keeps, for each
film, the PRINCIPALS_PER_FILM first ones that have a biography, so that a
missing Wikipedia page does not leave the film with fewer biographies.

Nothing here depends on the size of the selection: removing the filters
gives the same pipeline for the full dataset.
"""

import argparse

from pyspark.sql import Window
from pyspark.sql import functions as F

from imdb import config, io

TOP_N = 10
PRINCIPALS_PER_FILM = 3
CANDIDATES_PER_FILM = 6
MIN_VOTES = 1000
PRIOR_VOTES = 1000


def select_films(spark, top_n=TOP_N, min_votes=MIN_VOTES,
                 first_year=config.FIRST_YEAR, last_year=config.LAST_YEAR):
    basics = io.read_clean(spark, "title.basics")
    ratings = io.read_clean(spark, "title.ratings")
    candidates = (basics
                  .filter((F.col("titleType") == "movie")
                          & (F.col("runtimeMinutes")
                             >= config.FEATURE_MIN_MINUTES)
                          & F.col("startYear").between(first_year, last_year)
                          & F.col("genres").isNotNull())
                  .join(ratings.filter(F.col("numVotes") >= min_votes),
                        "tconst"))
    mean_rating = candidates.agg(F.avg("averageRating")).first()[0]
    v, r = F.col("numVotes"), F.col("averageRating")
    weighted = (v / (v + PRIOR_VOTES) * r
                + F.lit(PRIOR_VOTES) / (v + PRIOR_VOTES) * mean_rating)
    w = Window.partitionBy("genre", "startYear").orderBy(
        F.desc("weighted_rating"), F.desc("numVotes"), "tconst")
    return (candidates
            .select("tconst", "primaryTitle", "startYear", "averageRating",
                    "numVotes", F.explode("genres").alias("genre"))
            .withColumn("weighted_rating", F.round(weighted, 4))
            .withColumn("rank", F.row_number().over(w))
            .filter(F.col("rank") <= top_n))


def select_principals(spark, film_ids, per_film=CANDIDATES_PER_FILM):
    principals = io.read_clean(spark, "title.principals")
    w = Window.partitionBy("tconst").orderBy("ordering")
    return (principals.join(film_ids, "tconst")
            .withColumn("r", F.row_number().over(w))
            .filter(F.col("r") <= per_film)
            .select("tconst", "nconst", "ordering", "category",
                    F.col("r").alias("candidate_rank")))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--top-n", type=int, default=TOP_N)
    parser.add_argument("--candidates", type=int,
                        default=CANDIDATES_PER_FILM)
    args = parser.parse_args()

    spark = config.get_spark("imdb_enrichment_select")
    films = select_films(spark, args.top_n)
    io.write_parquet(films, config.ENRICHMENT / "targets_films", 1)
    films = spark.read.parquet(str(config.ENRICHMENT / "targets_films"))
    film_ids = films.select("tconst").distinct()
    people = select_principals(spark, film_ids, args.candidates)
    io.write_parquet(people, config.ENRICHMENT / "targets_people", 1)
    people = spark.read.parquet(str(config.ENRICHMENT / "targets_people"))
    stats = {"film_genre_year_rows": films.count(),
             "unique_films": film_ids.count(),
             "genre_year_groups": films.select("genre", "startYear")
             .distinct().count(),
             "candidate_principal_rows": people.count(),
             "unique_candidate_people": people.select("nconst")
             .distinct().count()}
    io.save_json(stats, "enrichment_selection")
    print(stats)
    spark.stop()


if __name__ == "__main__":
    main()
