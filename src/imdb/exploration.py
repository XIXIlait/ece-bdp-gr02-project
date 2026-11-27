"""Data exploration: the 8 questions of the project.

Every question saves its tables in results/explo_q<N>_*.(csv|md).
Main definitions (parameters at the top of the file):
- feature-length movie: titleType "movie" and runtime >= 40 minutes
- popularity of a genre in a year: total number of votes of its movies
- "successful" movie: rating >= SUCCESS_RATING with >= SUCCESS_VOTES votes
"""

import json

from pyspark.sql import Window
from pyspark.sql import functions as F

from imdb import config, io

MIN_VOTES = 100
SUCCESS_RATING = 7.0
SUCCESS_VOTES = 5000
MIN_GENRE_FILMS = 100

REGION_LANGUAGE = {
    "US": "en", "GB": "en", "AU": "en", "NZ": "en", "IE": "en",
    "FR": "fr", "BE": "fr", "DE": "de", "AT": "de", "IT": "it",
    "ES": "es", "MX": "es", "AR": "es", "CO": "es", "CL": "es", "PE": "es",
    "VE": "es", "JP": "ja", "KR": "ko", "CN": "zh", "TW": "zh", "HK": "yue",
    "RU": "ru", "SU": "ru", "BR": "pt", "PT": "pt", "SE": "sv", "DK": "da",
    "NO": "no", "FI": "fi", "NL": "nl", "PL": "pl", "TR": "tr", "IR": "fa",
    "GR": "el", "HU": "hu", "CZ": "cs", "CSHH": "cs", "SK": "sk",
    "RO": "ro", "BG": "bg", "RS": "sr", "YUCS": "sr", "HR": "hr",
    "UA": "uk", "IL": "he", "EG": "ar", "TH": "th", "VN": "vi",
    "ID": "id", "PH": "tl", "IS": "is", "EE": "et", "LV": "lv",
    "LT": "lt", "SI": "sl", "XWG": "de", "DDDE": "de",
}


def load(spark):
    basics = io.read_clean(spark, "title.basics")
    ratings = io.read_clean(spark, "title.ratings")
    movies = (basics
              .filter((F.col("titleType") == "movie")
                      & (F.col("runtimeMinutes")
                         >= config.FEATURE_MIN_MINUTES))
              .select("tconst", "primaryTitle", "originalTitle", "startYear",
                      "runtimeMinutes", "genres"))
    rated = movies.join(ratings, "tconst")
    return basics, ratings, movies, rated


def q1_runtime_outliers(movies):
    by_genre = (movies.filter(F.col("genres").isNotNull())
                .select("*", F.explode("genres").alias("genre")))
    stats = by_genre.groupBy("genre").agg(
        F.count("*").alias("films"),
        F.round(F.avg("runtimeMinutes"), 1).alias("mean_min"),
        F.round(F.stddev("runtimeMinutes"), 1).alias("std_min"),
        F.percentile_approx("runtimeMinutes", 0.25).alias("q1"),
        F.percentile_approx("runtimeMinutes", 0.5).alias("median"),
        F.percentile_approx("runtimeMinutes", 0.75).alias("q3"),
    ).filter(F.col("films") >= MIN_GENRE_FILMS)
    stats = (stats.withColumn("iqr", F.col("q3") - F.col("q1"))
             .withColumn("low_bound", F.col("q1") - 1.5 * F.col("iqr"))
             .withColumn("high_bound", F.col("q3") + 1.5 * F.col("iqr")))
    flagged = (by_genre.join(stats, "genre")
               .withColumn("z_score", F.round(
                   (F.col("runtimeMinutes") - F.col("mean_min"))
                   / F.col("std_min"), 2))
               .withColumn("direction", F.when(
                   F.col("runtimeMinutes") > F.col("high_bound"), "longer")
                   .when(F.col("runtimeMinutes") < F.col("low_bound"),
                         "shorter")))
    outliers = flagged.filter(F.col("direction").isNotNull())
    summary = (outliers.groupBy("genre")
               .agg(F.sum((F.col("direction") == "longer").cast("int"))
                    .alias("longer"),
                    F.sum((F.col("direction") == "shorter").cast("int"))
                    .alias("shorter"))
               .join(stats, "genre", "right")
               .fillna(0, ["longer", "shorter"])
               .withColumn("outliers", F.col("longer") + F.col("shorter"))
               .withColumn("outlier_pct", F.round(
                   100 * F.col("outliers") / F.col("films"), 2))
               .select("genre", "films", "mean_min", "median", "q1", "q3",
                       "low_bound", "high_bound", "outliers", "longer",
                       "shorter", "outlier_pct"))
    io.save_result(summary, "explo_q1_runtime_by_genre",
                   order_by=[F.desc("films")])
    io.save_result(outliers.select(
        "tconst", "primaryTitle", "startYear", "genre", "runtimeMinutes",
        "mean_min", "z_score", "direction"),
        "explo_q1_most_extreme_outliers", limit=30,
        order_by=[F.desc(F.abs("z_score"))])
    return outliers.select("tconst").distinct().count()


def genre_year_stats(rated):
    return (rated
            .filter(F.col("startYear").between(config.FIRST_YEAR,
                                               config.LAST_YEAR)
                    & F.col("genres").isNotNull())
            .select("startYear", "numVotes", "averageRating",
                    F.explode("genres").alias("genre"))
            .groupBy("startYear", "genre")
            .agg(F.sum("numVotes").alias("votes"),
                 F.count("*").alias("films"),
                 F.round(F.sum(F.col("averageRating") * F.col("numVotes"))
                         / F.sum("numVotes"), 2).alias("weighted_rating")))


def q2_top_genres(stats):
    w = Window.partitionBy("startYear").orderBy(F.desc("votes"))
    ranked = stats.withColumn("rank", F.row_number().over(w))
    top3 = ranked.filter(F.col("rank") <= 3)
    io.save_result(top3, "explo_q2_top3_genres_by_year",
                   order_by=["startYear", "rank"])
    pivot = (top3.groupBy("startYear")
             .pivot("rank", [1, 2, 3]).agg(F.first("genre"))
             .withColumnRenamed("1", "first").withColumnRenamed("2", "second")
             .withColumnRenamed("3", "third"))
    io.save_result(pivot, "explo_q2_top3_genres_pivot",
                   order_by=["startYear"])
    frequency = top3.groupBy("genre").agg(
        F.count("*").alias("years_in_top3"),
        F.sum((F.col("rank") == 1).cast("int")).alias("years_first"))
    io.save_result(frequency, "explo_q2_genre_frequency_in_top3",
                   order_by=[F.desc("years_in_top3")])
    return ranked


def q3_top3_vs_rest(ranked):
    grouped = (ranked
               .withColumn("group", F.when(F.col("rank") <= 3, "top3")
                           .otherwise("rest"))
               .groupBy("startYear", "group")
               .agg(F.sum("votes").alias("votes"),
                    F.sum("films").alias("films"),
                    F.countDistinct("genre").alias("genres"),
                    F.round(F.sum(F.col("weighted_rating") * F.col("votes"))
                            / F.sum("votes"), 2).alias("weighted_rating")))
    year_total = Window.partitionBy("startYear")
    per_year = (grouped
                .withColumn("vote_share_pct", F.round(
                    100 * F.col("votes") / F.sum("votes").over(year_total), 1))
                .withColumn("film_share_pct", F.round(
                    100 * F.col("films") / F.sum("films").over(year_total), 1))
                .withColumn("votes_per_film", F.round(
                    F.col("votes") / F.col("films"))))
    io.save_result(per_year, "explo_q3_top3_vs_rest_by_year",
                   order_by=["startYear", F.desc("group")])
    overall = per_year.groupBy("group").agg(
        F.round(F.avg("vote_share_pct"), 1).alias("avg_vote_share_pct"),
        F.round(F.avg("film_share_pct"), 1).alias("avg_film_share_pct"),
        F.round(F.avg("votes_per_film")).alias("avg_votes_per_film"),
        F.round(F.avg("weighted_rating"), 2).alias("avg_weighted_rating"),
        F.round(F.avg("genres"), 1).alias("avg_genres"))
    io.save_result(overall, "explo_q3_top3_vs_rest_overall",
                   order_by=[F.desc("group")])
    decades = (per_year.withColumn("decade", (F.col("startYear") / 10)
                                   .cast("int") * 10)
               .groupBy("decade", "group")
               .agg(F.round(F.avg("vote_share_pct"), 1)
                    .alias("avg_vote_share_pct"),
                    F.round(F.avg("film_share_pct"), 1)
                    .alias("avg_film_share_pct"),
                    F.round(F.avg("weighted_rating"), 2)
                    .alias("avg_weighted_rating")))
    io.save_result(decades, "explo_q3_top3_vs_rest_by_decade",
                   order_by=["decade", F.desc("group")])


def directors_of(spark, rated):
    crew = io.read_clean(spark, "title.crew")
    return (rated.join(crew.select("tconst", "directors"), "tconst")
            .select("*", F.explode("directors").alias("nconst")))


def q4_one_hit_directors(spark, rated, names):
    films = directors_of(spark, rated.filter(F.col("numVotes") >= MIN_VOTES))
    hit = F.col("averageRating") >= 8.0
    per_director = films.groupBy("nconst").agg(
        F.sum(hit.cast("int")).alias("films_8_plus"),
        F.sum((~hit).cast("int")).alias("other_films"),
        F.round(F.avg(F.when(~hit, F.col("averageRating"))), 2)
        .alias("other_avg_rating"))
    selected = per_director.filter(
        (F.col("films_8_plus") == 1) & (F.col("other_films") >= 2)
        & (F.col("other_avg_rating") <= 6.0))
    result = (selected
              .join(films.filter(hit).select(
                  "nconst", F.col("primaryTitle").alias("hit_title"),
                  F.col("startYear").alias("hit_year"),
                  F.col("averageRating").alias("hit_rating"),
                  F.col("numVotes").alias("hit_votes")), "nconst")
              .join(names.select("nconst", "primaryName"), "nconst")
              .select("nconst", "primaryName", "hit_title", "hit_year",
                      "hit_rating", "hit_votes", "other_films",
                      "other_avg_rating"))
    io.save_result(result, "explo_q4_one_hit_directors",
                   order_by=[F.desc("hit_votes")])
    return result.count()


def q5_series(spark, basics, ratings):
    episodes = io.read_clean(spark, "title.episode").filter(
        F.col("seasonNumber").isNotNull())
    series = basics.filter(F.col("titleType") == "tvSeries").select(
        F.col("tconst").alias("parentTconst"),
        F.col("primaryTitle").alias("series"),
        F.col("startYear").alias("series_start"))
    eps = episodes.join(series, "parentTconst")
    seasons = (eps.groupBy("parentTconst", "seasonNumber")
               .agg(F.count("*").alias("episodes")))
    eligible = (seasons.groupBy("parentTconst")
                .agg(F.sum((F.col("episodes") >= 10).cast("int"))
                     .alias("seasons_10_plus"),
                     F.max("seasonNumber").alias("last_season"))
                .filter(F.col("seasons_10_plus") >= 3))
    rated = (eps.join(eligible, "parentTconst")
             .join(ratings, "tconst")
             .join(basics.select("tconst",
                                 F.col("primaryTitle").alias("episode")),
                   "tconst"))
    s = F.col("seasonNumber")
    last = s == F.col("last_season")
    first_two = s <= 2
    agg = rated.groupBy("parentTconst", "series", "series_start",
                        "seasons_10_plus", "last_season").agg(
        F.min(F.when(last, F.col("averageRating"))).alias("worst_last"),
        F.min(F.when(~last, F.col("averageRating"))).alias("worst_other"),
        F.max(F.when(first_two, F.col("averageRating"))).alias("best_first2"),
        F.max(F.when(~first_two, F.col("averageRating"))).alias("best_other"),
        F.count("*").alias("rated_episodes"))
    selected = agg.filter(
        (F.col("worst_last") < F.col("worst_other"))
        & (F.col("best_first2") > F.col("best_other")))

    def pick(cond, value, order, name):
        w = Window.partitionBy("parentTconst").orderBy(order,
                                                       F.desc("numVotes"))
        return (rated.join(selected.select("parentTconst", value),
                           "parentTconst")
                .filter(cond & (F.col("averageRating") == F.col(value)))
                .withColumn("r", F.row_number().over(w)).filter("r = 1")
                .select("parentTconst",
                        F.col("episode").alias(f"{name}_episode"),
                        F.col("seasonNumber").alias(f"{name}_season"),
                        F.col("averageRating").alias(f"{name}_rating")))

    worst = pick(last, "worst_last", F.col("averageRating"), "worst")
    best = pick(first_two, "best_first2", F.desc("averageRating"), "best")
    series_votes = ratings.select(F.col("tconst").alias("parentTconst"),
                                  F.col("numVotes").alias("series_votes"))
    result = (selected.join(worst, "parentTconst").join(best, "parentTconst")
              .join(series_votes, "parentTconst", "left")
              .select("parentTconst", "series", "series_start",
                      "series_votes",
                      "seasons_10_plus", "last_season", "rated_episodes",
                      "best_episode", "best_season", "best_rating",
                      "worst_episode", "worst_season", "worst_rating"))
    io.save_result(result, "explo_q5_series_best_early_worst_last",
                   order_by=[F.desc_nulls_last("series_votes")])
    return result.count()


def original_languages(spark, movies):
    akas = io.read_clean(spark, "title.akas")
    mapping = spark.createDataFrame(list(REGION_LANGUAGE.items()),
                                    ["region", "region_language"])
    candidates = (akas.join(movies.select(F.col("tconst").alias("titleId"),
                                          "originalTitle"), "titleId")
                  .filter((F.col("isOriginalTitle") == 1)
                          | (F.col("title") == F.col("originalTitle")))
                  .join(F.broadcast(mapping), "region", "left")
                  .withColumn("lang", F.coalesce("language",
                                                 "region_language"))
                  .filter(F.col("lang").isNotNull()))
    w = Window.partitionBy("titleId").orderBy(F.desc("n"), "lang")
    return (candidates.groupBy("titleId", "lang").agg(F.count("*").alias("n"))
            .withColumn("r", F.row_number().over(w)).filter("r = 1")
            .select(F.col("titleId").alias("tconst"), "lang"))


def actors_of(spark, titles):
    principals = io.read_clean(spark, "title.principals")
    return (principals.filter(F.col("category").isin("actor", "actress"))
            .select("tconst", "nconst").distinct()
            .join(titles, "tconst"))


def wikidata_languages(spark):
    """One original language per film from Wikidata (films with several
    original languages are left out, see imdb.enrichment.languages)."""
    path = config.ENRICHMENT / "film_languages.parquet"
    if not path.exists():
        return None
    return (spark.read.parquet(str(path))
            .filter((F.col("languages_count") == 1)
                    & (F.col("language_code").isNotNull()
                       | F.col("language_label").isNotNull()))
            .select("tconst", F.coalesce("language_code", "language_label")
                    .alias("lang")))


def compare_languages(spark, heuristic, wikidata):
    both = heuristic.withColumnRenamed("lang", "imdb_heuristic").join(
        wikidata.withColumnRenamed("lang", "wikidata"), "tconst")
    io.save_result(both.agg(
        F.count("*").alias("films_with_both"),
        F.round(100 * F.avg((F.col("imdb_heuristic") == F.col("wikidata"))
                            .cast("int")), 1).alias("agreement_pct")),
        "explo_q6_language_methods_agreement")


def q6_languages(spark, movies, rated, names):
    heuristic = original_languages(spark, movies)
    wikidata = wikidata_languages(spark)
    if wikidata is not None:
        compare_languages(spark, heuristic, wikidata)
        languages = wikidata
    else:
        languages = heuristic
    success = (rated.filter((F.col("averageRating") >= SUCCESS_RATING)
                            & (F.col("numVotes") >= SUCCESS_VOTES))
               .join(languages, "tconst"))
    per_actor = (actors_of(spark, success.select("tconst", "lang"))
                 .groupBy("nconst")
                 .agg(F.countDistinct("lang").alias("languages"),
                      F.sort_array(F.collect_set("lang"))
                      .alias("language_list"),
                      F.count("*").alias("successful_films"))
                 .join(names.select("nconst", "primaryName"), "nconst")
                 .withColumn("language_list",
                             F.concat_ws(", ", "language_list")))
    multi = per_actor.filter(F.col("languages") >= 2)
    io.save_result(multi.select("nconst", "primaryName", "languages",
                                "language_list", "successful_films"),
                   "explo_q6_actors_2plus_languages", limit=50,
                   order_by=[F.desc("languages"), F.desc("successful_films")])
    three = per_actor.filter(F.col("languages") >= 3)
    io.save_result(three.select("nconst", "primaryName", "languages",
                                "language_list", "successful_films"),
                   "explo_q6_actors_3plus_languages",
                   order_by=[F.desc("languages"), F.desc("successful_films")])
    return {"language_source": "wikidata" if wikidata is not None
            else "imdb_akas_heuristic",
            "actors_2plus_languages": multi.count(),
            "actors_3plus_languages": three.count(),
            "successful_movies": rated.filter(
                (F.col("averageRating") >= SUCCESS_RATING)
                & (F.col("numVotes") >= SUCCESS_VOTES)).count(),
            "successful_movies_with_language": success.count()}


def q7_early_peak(spark, rated, names):
    films = actors_of(spark, rated.filter(
        (F.col("numVotes") >= MIN_VOTES) & F.col("startYear").isNotNull())
        .select("tconst", "startYear", "averageRating", "numVotes"))
    career = films.groupBy("nconst").agg(
        F.min("startYear").alias("first_year"),
        F.max("startYear").alias("last_year"),
        F.count("*").alias("movies"))
    career = (career
              .withColumn("span", F.col("last_year") - F.col("first_year"))
              .filter((F.col("span") >= 20) & (F.col("movies") >= 15)))
    w = Window.partitionBy("nconst").orderBy(
        F.desc("averageRating"), F.desc("numVotes"), "startYear")
    peak = (films.join(career.select("nconst"), "nconst")
            .withColumn("r", F.row_number().over(w)).filter("r = 1")
            .select("nconst", F.col("startYear").alias("peak_year"),
                    F.col("averageRating").alias("peak_rating"),
                    F.col("tconst").alias("peak_tconst")))
    middle = F.col("first_year") + F.col("span") / 2
    halves = (films.join(career, "nconst").groupBy("nconst").agg(
        F.round(F.avg(F.when(F.col("startYear") <= middle,
                             F.col("averageRating"))), 2).alias("first_half"),
        F.round(F.avg(F.when(F.col("startYear") > middle,
                             F.col("averageRating"))), 2)
        .alias("second_half")))
    result = (career.join(peak, "nconst").join(halves, "nconst")
              .withColumn("peak_position", F.round(
                  (F.col("peak_year") - F.col("first_year")) / F.col("span"),
                  2))
              .filter((F.col("peak_position") <= 1 / 3)
                      & (F.col("first_half") > F.col("second_half")))
              .withColumn("drop", F.round(
                  F.col("first_half") - F.col("second_half"), 2))
              .join(names.select("nconst", "primaryName"), "nconst")
              .join(rated.select(F.col("tconst").alias("peak_tconst"),
                                 F.col("primaryTitle").alias("peak_title")),
                    "peak_tconst")
              .select("nconst", "primaryName", "first_year", "last_year",
                      "span", "movies", "peak_title", "peak_year",
                      "peak_rating", "peak_position", "first_half",
                      "second_half", "drop"))
    io.save_result(result, "explo_q7_early_peak_actors", limit=50,
                   order_by=[F.desc("drop")])
    return {"actors_20y_15movies": career.count(),
            "early_peak_actors": result.count()}


def q8_multi_talented(spark, rated, names):
    principals = io.read_clean(spark, "title.principals")
    crew = io.read_clean(spark, "title.crew")
    roles = principals.select(
        "tconst", "nconst",
        F.when(F.col("category").isin("actor", "actress"), "actor")
        .when(F.col("category") == "director", "director")
        .when(F.col("category") == "writer", "writer").alias("role"))
    roles = roles.filter(F.col("role").isNotNull()).unionByName(
        crew.select("tconst", F.explode("directors").alias("nconst"),
                    F.lit("director").alias("role"))).unionByName(
        crew.select("tconst", F.explode("writers").alias("nconst"),
                    F.lit("writer").alias("role")))
    roles = roles.join(rated.select("tconst", "averageRating", "numVotes"),
                       "tconst").distinct()
    per_film = roles.groupBy("nconst", "tconst", "averageRating",
                             "numVotes").agg(
        F.sort_array(F.collect_set("role")).alias("roles"))
    per_person = per_film.groupBy("nconst").agg(
        F.array_sort(F.array_distinct(F.flatten(F.collect_list("roles"))))
        .alias("all_roles"))
    multi = per_person.filter(F.size("all_roles") >= 2).withColumn(
        "combination", F.concat_ws(" + ", "all_roles"))
    io.save_result(multi.groupBy("combination").count(),
                   "explo_q8_multi_talented_combinations",
                   order_by=[F.desc("count")])

    films = (per_film.join(multi.select("nconst"), "nconst")
             .withColumn("multi_role", F.size("roles") >= 2)
             .withColumn("film_roles", F.concat_ws(" + ", "roles")))
    paired = films.groupBy("nconst").agg(
        F.avg(F.when(F.col("multi_role"), F.col("averageRating")))
        .alias("multi_avg"),
        F.avg(F.when(~F.col("multi_role"), F.col("averageRating")))
        .alias("single_avg"),
        F.sum(F.col("multi_role").cast("int")).alias("multi_films"),
        F.sum((~F.col("multi_role")).cast("int")).alias("single_films")
    ).filter((F.col("multi_films") >= 1) & (F.col("single_films") >= 1))
    comparison = paired.agg(
        F.count("*").alias("people"),
        F.round(F.avg("multi_avg"), 3).alias("avg_rating_multi_role_films"),
        F.round(F.avg("single_avg"), 3).alias("avg_rating_single_role_films"),
        F.round(100 * F.avg((F.col("multi_avg") > F.col("single_avg"))
                            .cast("int")), 1)
        .alias("pct_people_better_in_multi_role"))
    io.save_result(comparison, "explo_q8_multi_vs_single_role")
    by_combination = (films.filter("multi_role").groupBy("film_roles").agg(
        F.count("*").alias("person_film_pairs"),
        F.round(F.avg("averageRating"), 3).alias("avg_rating"),
        F.round(F.avg("numVotes")).alias("avg_votes")))
    single = films.filter(~F.col("multi_role")).agg(
        F.lit("single role").alias("film_roles"),
        F.count("*").alias("person_film_pairs"),
        F.round(F.avg("averageRating"), 3).alias("avg_rating"),
        F.round(F.avg("numVotes")).alias("avg_votes"))
    io.save_result(by_combination.unionByName(single),
                   "explo_q8_rating_by_role_combination",
                   order_by=[F.desc("person_film_pairs")])
    top = (films.filter("multi_role")
           .filter(F.col("numVotes") >= 10000)
           .groupBy("nconst").agg(F.count("*").alias("multi_role_films"),
                                  F.round(F.avg("averageRating"), 2)
                                  .alias("avg_rating_multi"))
           .join(paired.select("nconst", F.round("single_avg", 2)
                               .alias("avg_rating_single")), "nconst")
           .join(names.select("nconst", "primaryName"), "nconst"))
    io.save_result(top.select("nconst", "primaryName", "multi_role_films",
                              "avg_rating_multi", "avg_rating_single"),
                   "explo_q8_top_multi_talented", limit=30,
                   order_by=[F.desc("multi_role_films")])
    return {"multi_talented_people": multi.count(),
            "people_with_both_multi_and_single_role_films": paired.count()}


def main():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--only", nargs="*", type=int,
                        default=[1, 2, 3, 4, 5, 6, 7, 8])
    only = parser.parse_args().only
    spark = config.get_spark("imdb_exploration")
    basics, ratings, movies, rated = load(spark)
    names = io.read_clean(spark, "name.basics")
    movies.cache()
    rated.cache()
    path = config.RESULTS / "explo_summary.json"
    summary = json.loads(path.read_text()) if path.exists() else {}
    summary.update({"feature_movies": movies.count(),
                    "rated_feature_movies": rated.count()})
    if 1 in only:
        print("Q1")
        summary["q1_outlier_movies"] = q1_runtime_outliers(movies)
    if 2 in only:
        print("Q2")
        ranked = q2_top_genres(genre_year_stats(rated))
    if 3 in only:
        print("Q3")
        q3_top3_vs_rest(q2_top_genres(genre_year_stats(rated))
                        if 2 not in only else ranked)
    if 4 in only:
        print("Q4")
        summary["q4_directors"] = q4_one_hit_directors(spark, rated, names)
    if 5 in only:
        print("Q5")
        summary["q5_series"] = q5_series(spark, basics, ratings)
    if 6 in only:
        print("Q6")
        summary["q6"] = q6_languages(spark, movies, rated, names)
    if 7 in only:
        print("Q7")
        summary["q7"] = q7_early_peak(spark, rated, names)
    if 8 in only:
        print("Q8")
        summary["q8"] = q8_multi_talented(spark, rated, names)
    io.save_json(summary, "explo_summary")
    print(summary)
    spark.stop()


if __name__ == "__main__":
    main()
