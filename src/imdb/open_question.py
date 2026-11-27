"""Open question: do recurring director / lead actor partnerships make
better films?

A partnership is a (director, lead actor or actress) pair with at least
MIN_COLLABORATIONS feature films together, where "lead" means credited in
the first LEAD_ORDERING positions of title.principals. For every director
with partnership films and other films, we compare the ratings of both
groups (paired comparison, director by director), overall and by decade.

Tables joined: title.basics, title.ratings, title.crew, title.principals,
name.basics.
"""

from pyspark.sql import functions as F

from imdb import config, io

MIN_VOTES = 1000
MIN_COLLABORATIONS = 3
LEAD_ORDERING = 3
MIN_OTHER_FILMS = 2


def main():
    spark = config.get_spark("imdb_open_question")
    basics = io.read_clean(spark, "title.basics")
    ratings = io.read_clean(spark, "title.ratings")
    crew = io.read_clean(spark, "title.crew")
    principals = io.read_clean(spark, "title.principals")
    names = io.read_clean(spark, "name.basics").select("nconst",
                                                        "primaryName")

    films = (basics.filter((F.col("titleType") == "movie")
                           & (F.col("runtimeMinutes")
                              >= config.FEATURE_MIN_MINUTES))
             .join(ratings.filter(F.col("numVotes") >= MIN_VOTES), "tconst")
             .select("tconst", "primaryTitle", "startYear", "averageRating",
                     "numVotes")
             .withColumn("decade", (F.col("startYear") / 10).cast("int")
                         * 10)).cache()
    directed = (crew.select("tconst", F.explode("directors").alias("director"))
                .join(films, "tconst"))
    leads = (principals
             .filter(F.col("category").isin("actor", "actress")
                     & (F.col("ordering") <= LEAD_ORDERING))
             .select("tconst", F.col("nconst").alias("actor")).distinct())
    pair_films = directed.join(leads, "tconst").filter(
        F.col("director") != F.col("actor"))
    pairs = (pair_films.groupBy("director", "actor")
             .agg(F.count("*").alias("films_together"),
                  F.round(F.avg("averageRating"), 2).alias("avg_rating"),
                  F.min("startYear").alias("first_year"),
                  F.max("startYear").alias("last_year"))
             .filter(F.col("films_together") >= MIN_COLLABORATIONS)).cache()

    partnership_films = (pair_films.join(pairs.select("director", "actor"),
                                         ["director", "actor"])
                         .select("director", "tconst").distinct()
                         .withColumn("with_partner", F.lit(True)))
    labelled = (directed.join(partnership_films, ["director", "tconst"],
                              "left")
                .fillna(False, ["with_partner"]))
    per_director = labelled.groupBy("director").agg(
        F.avg(F.when(F.col("with_partner"), F.col("averageRating")))
        .alias("partner_avg"),
        F.avg(F.when(~F.col("with_partner"), F.col("averageRating")))
        .alias("other_avg"),
        F.sum(F.col("with_partner").cast("int")).alias("partner_films"),
        F.sum((~F.col("with_partner")).cast("int")).alias("other_films"))
    compared = per_director.filter(
        F.col("partner_avg").isNotNull()
        & (F.col("other_films") >= MIN_OTHER_FILMS)).withColumn(
        "difference", F.col("partner_avg") - F.col("other_avg")).cache()

    io.save_result(compared.agg(
        F.count("*").alias("directors"),
        F.round(F.avg("partner_avg"), 3).alias("avg_rating_partnership"),
        F.round(F.avg("other_avg"), 3).alias("avg_rating_other_films"),
        F.round(F.avg("difference"), 3).alias("avg_difference"),
        F.round(F.percentile_approx("difference", 0.5), 3)
        .alias("median_difference"),
        F.round(100 * F.avg((F.col("difference") > 0).cast("int")), 1)
        .alias("pct_directors_better_with_partner")),
        "open_question_summary")

    by_decade = (labelled.join(compared.select("director"), "director")
                 .groupBy("decade", "with_partner")
                 .agg(F.count("*").alias("films"),
                      F.round(F.avg("averageRating"), 3).alias("avg_rating"),
                      F.round(F.avg("numVotes")).alias("avg_votes"))
                 .filter(F.col("decade") >= 1930))
    pivot = (by_decade.groupBy("decade").pivot("with_partner", [True, False])
             .agg(F.first("avg_rating"))
             .withColumnRenamed("true", "partnership_avg_rating")
             .withColumnRenamed("false", "other_avg_rating")
             .withColumn("difference", F.round(
                 F.col("partnership_avg_rating")
                 - F.col("other_avg_rating"), 3)))
    io.save_result(pivot, "open_question_by_decade", order_by=["decade"])

    bins = (compared.withColumn("difference_bin", F.when(
        F.col("difference") <= -1, "a) -1 or less")
        .when(F.col("difference") < -0.25, "b) -1 to -0.25")
        .when(F.col("difference") <= 0.25, "c) -0.25 to +0.25")
        .when(F.col("difference") < 1, "d) +0.25 to +1")
        .otherwise("e) +1 or more"))
        .groupBy("difference_bin").count())
    io.save_result(bins, "open_question_difference_distribution",
                   order_by=["difference_bin"])

    top_pairs = (pairs
                 .join(names.withColumnRenamed("nconst", "director")
                       .withColumnRenamed("primaryName", "director_name"),
                       "director")
                 .join(names.withColumnRenamed("nconst", "actor")
                       .withColumnRenamed("primaryName", "actor_name"),
                       "actor")
                 .join(compared.select("director",
                                       F.round("other_avg", 2)
                                       .alias("director_other_avg")),
                       "director", "left")
                 .select("director_name", "actor_name", "films_together",
                         "first_year", "last_year", "avg_rating",
                         "director_other_avg"))
    io.save_result(top_pairs, "open_question_top_pairs", limit=30,
                   order_by=[F.desc("films_together"), F.desc("avg_rating")])
    summary = {"feature_films": films.count(),
               "recurring_pairs": pairs.count(),
               "directors_compared": compared.count()}
    io.save_json(summary, "open_question_counts")
    print(summary)
    spark.stop()


if __name__ == "__main__":
    main()
