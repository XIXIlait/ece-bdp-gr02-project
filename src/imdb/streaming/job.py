"""Spark Structured Streaming: Wikipedia edits relevant to the IMDb data.

Pipeline: Kafka topic wiki_changes -> parse JSON with an explicit schema ->
event time from the edit timestamp -> stream-static join with a lookup
table of IMDb films and people -> sinks.

Lookup table (static, built once at start):
- "exact": Wikipedia article titles found by the enrichment step;
- "name": lower-cased titles of popular feature films and names of their
  principals (BROAD_MIN_VOTES votes or more), compared with the edited
  page title without its trailing parenthesis, e.g. "Heat (1995 film)".
The broad match makes sure several events are captured within a 15 to 30
minute window; the match type is kept so both can be analysed.

Late data: the windowed aggregation uses withWatermark on the event time
(WATERMARK): a window is finalised, written in append mode and its state
dropped once the watermark passes its end; events older than the
watermark are dropped. The delay between event time and Kafka ingestion
time is stored for every match to measure lateness.

With --minutes N the job starts the producer in a background thread, runs
both for N minutes, then stops and writes results/streaming_*.
"""

import argparse
import json
import threading
import time

from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, IntegerType, LongType,
                               StringType, StructField, StructType)

from imdb import config, io
from imdb.streaming import producer

PERSON_HINTS = ("actor|actress|director|filmmaker|screenwriter|writer|"
                "producer|comedian|cinematographer|composer|born")
WATERMARK = "10 minutes"
WINDOW = "5 minutes"
BROAD_MIN_VOTES = 10000

EVENT_SCHEMA = StructType([
    StructField("id", LongType()),
    StructField("type", StringType()),
    StructField("namespace", IntegerType()),
    StructField("title", StringType()),
    StructField("user", StringType()),
    StructField("bot", BooleanType()),
    StructField("timestamp", LongType()),
    StructField("server_name", StringType()),
    StructField("length", StructType([StructField("old", IntegerType()),
                                      StructField("new", IntegerType())])),
    StructField("meta", StructType([StructField("uri", StringType()),
                                    StructField("id", StringType())])),
])


def lookup_table(spark):
    films = spark.read.parquet(str(config.ENRICHMENT / "films_enriched"))
    people = spark.read.parquet(str(config.ENRICHMENT / "people_enriched"))
    exact = (films.filter(F.col("wikipedia_title").isNotNull())
             .select(F.col("wikipedia_title").alias("page"),
                     F.col("tconst").alias("imdb_id"),
                     F.col("primaryTitle").alias("imdb_name"),
                     F.lit("film").alias("kind"))
             .unionByName(people.filter(F.col("wikipedia_title").isNotNull())
                          .select(F.col("wikipedia_title").alias("page"),
                                  F.col("nconst").alias("imdb_id"),
                                  F.col("primaryName").alias("imdb_name"),
                                  F.lit("person").alias("kind")))
             .withColumn("key", F.lower("page"))
             .withColumn("match_type", F.lit("exact"))
             .drop("page"))

    basics = io.read_clean(spark, "title.basics")
    ratings = io.read_clean(spark, "title.ratings")
    popular = (basics.filter((F.col("titleType") == "movie")
                             & (F.col("runtimeMinutes")
                                >= config.FEATURE_MIN_MINUTES))
               .join(ratings.filter(F.col("numVotes") >= BROAD_MIN_VOTES),
                     "tconst"))
    principals = io.read_clean(spark, "title.principals").join(
        popular.select("tconst"), "tconst").select("nconst").distinct()
    names = io.read_clean(spark, "name.basics").join(principals, "nconst")
    broad = (popular.select(F.col("tconst").alias("imdb_id"),
                            F.col("primaryTitle").alias("imdb_name"),
                            F.lit("film").alias("kind"))
             .unionByName(names.select(F.col("nconst").alias("imdb_id"),
                                       F.col("primaryName").alias("imdb_name"),
                                       F.lit("person").alias("kind")))
             .withColumn("key", F.lower("imdb_name"))
             .withColumn("match_type", F.lit("name"))
             .filter(F.length("key") >= 4)
             .dropDuplicates(["key", "match_type"]))
    return exact.dropDuplicates(["key", "match_type"]).unionByName(broad)


def edits_stream(spark, bootstrap):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", bootstrap)
           .option("subscribe", producer.TOPIC)
           .option("startingOffsets", "latest")
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"),
                                   EVENT_SCHEMA).alias("e"),
                       F.col("timestamp").alias("kafka_time"))
            .select("e.*", "kafka_time")
            .withColumn("event_time", F.timestamp_seconds("timestamp"))
            .withColumn("delay_seconds",
                        F.col("kafka_time").cast("long") - F.col("timestamp"))
            .withColumn("title_key", F.lower("title"))
            .withColumn("name_key", F.lower(F.regexp_replace(
                "title", r"\s*\([^)]*\)$", "")))
            .withColumn("hint", F.lower(F.regexp_extract(
                "title", r"\(([^)]*)\)$", 1)))
            .withColumn("size_diff", F.col("length.new") - F.col("length.old"))
            .drop("length"))


def matches(edits, lookup):
    exact = edits.join(F.broadcast(lookup.filter("match_type = 'exact'")),
                       edits.title_key == lookup.key)
    by_name = edits.join(F.broadcast(lookup.filter("match_type = 'name'")),
                         edits.name_key == lookup.key)
    hint = F.col("hint")
    by_name = by_name.filter(
        (hint == "")
        | ((F.col("kind") == "film") & hint.rlike("film"))
        | ((F.col("kind") == "person") & hint.rlike(PERSON_HINTS)))
    columns = ["id", "event_time", "kafka_time", "delay_seconds", "title",
               "user", "bot", "type", "size_diff", "imdb_id", "imdb_name",
               "kind", "match_type"]
    return exact.select(columns).unionByName(by_name.select(columns))


def summarise(spark, progress):
    out = config.STREAMING
    found = spark.read.parquet(str(out / "matches"))
    edits = spark.read.parquet(str(out / "all_edits"))
    finalised = spark.read.parquet(str(out / "all_edits_windows"))
    io.save_result(found.groupBy("match_type", "kind").agg(
        F.countDistinct("id").alias("edits"),
        F.countDistinct("imdb_id").alias("imdb_entities")),
        "streaming_matches_by_type", order_by=["match_type", "kind"])
    io.save_result(found.groupBy("title", "imdb_name", "kind", "match_type")
                   .agg(F.count("*").alias("edits"))
                   .orderBy(F.desc("edits"), "title"),
                   "streaming_top_matched_pages", limit=25)
    io.save_result(found.select("event_time", "title", "imdb_id", "kind",
                                "match_type", "user", "bot", "size_diff",
                                "delay_seconds"),
                   "streaming_matches_sample", limit=25,
                   order_by=["event_time"])
    windows = (found.groupBy(F.window("event_time", WINDOW), "match_type")
               .agg(F.countDistinct("id").alias("matched_edits"))
               .select(F.col("window.start").alias("window_start"),
                       "match_type", "matched_edits"))
    io.save_result(windows, "streaming_matches_per_window",
                   order_by=["window_start", "match_type"])
    final_counts = (edits.groupBy(F.window("event_time", WINDOW))
                    .agg(F.count("*").alias("edits"))
                    .select(F.col("window.start").alias("window_start"),
                            "edits"))
    matched = (found.groupBy(F.window("event_time", WINDOW))
               .agg(F.countDistinct("id").alias("matched_edits"))
               .select(F.col("window.start").alias("window_start"),
                       "matched_edits"))
    io.save_result(
        final_counts.join(matched, "window_start", "left")
        .join(finalised.select("window_start",
                               F.col("edits").alias("streamed_edits")),
              "window_start", "left")
        .fillna(0, ["matched_edits"])
        .withColumn("finalised_by_watermark",
                    F.col("streamed_edits").isNotNull())
        .withColumn("matched_pct", F.round(
            100 * F.col("matched_edits") / F.col("edits"), 2)),
        "streaming_all_edits_per_window", order_by=["window_start"])
    delays = found.agg(
        F.count("*").alias("matches"),
        F.percentile_approx("delay_seconds", 0.5).alias("delay_p50_s"),
        F.percentile_approx("delay_seconds", 0.95).alias("delay_p95_s"),
        F.max("delay_seconds").alias("delay_max_s"))
    io.save_result(delays, "streaming_delays")
    batches = [p for p in progress if p.get("numInputRows") is not None]
    metrics = {
        "micro_batches": len(batches),
        "input_rows": sum(p["numInputRows"] for p in batches),
        "avg_input_rows_per_second": round(
            sum(p.get("inputRowsPerSecond") or 0 for p in batches)
            / max(len(batches), 1), 2),
        "avg_processed_rows_per_second": round(
            sum(p.get("processedRowsPerSecond") or 0 for p in batches)
            / max(len(batches), 1), 2),
        "avg_trigger_execution_ms": round(
            sum(p.get("durationMs", {}).get("triggerExecution", 0)
                for p in batches) / max(len(batches), 1)),
        "edits_received": edits.count(),
        "distinct_matched_edits": found.select("id").distinct().count(),
        "watermark": WATERMARK,
        "window": WINDOW,
    }
    io.save_json(metrics, "streaming_metrics")
    io.save_json(batches[-3:], "streaming_last_progress")
    print(metrics)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=float, default=20)
    parser.add_argument("--no-producer", action="store_true")
    parser.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    args = parser.parse_args()

    spark = config.get_spark("imdb_streaming", kafka=True)
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    spark.conf.set("spark.sql.streaming.numRecentProgressUpdates", "1000")
    lookup = lookup_table(spark).cache()
    print(f"lookup table: {lookup.count():,} keys")
    producer.create_topic(args.bootstrap)

    out = config.STREAMING
    edits = edits_stream(spark, args.bootstrap)
    found = matches(edits, lookup)
    q_matches = (found.writeStream.format("parquet")
                 .option("path", str(out / "matches"))
                 .option("checkpointLocation", str(out / "ckpt_matches"))
                 .outputMode("append").trigger(processingTime="10 seconds")
                 .start())
    all_windows = (edits.withWatermark("event_time", WATERMARK)
                   .groupBy(F.window("event_time", WINDOW))
                   .agg(F.count("*").alias("edits"),
                        F.sum(F.col("bot").cast("int")).alias("bot_edits"))
                   .select(F.col("window.start").alias("window_start"),
                           F.col("window.end").alias("window_end"),
                           "edits", "bot_edits"))
    q_windows = (all_windows.writeStream.format("parquet")
                 .option("path", str(out / "all_edits_windows"))
                 .option("checkpointLocation", str(out / "ckpt_windows"))
                 .outputMode("append").trigger(processingTime="10 seconds")
                 .start())
    q_edits = (edits.select("id", "event_time", "kafka_time",
                            "delay_seconds", "title", "bot", "type")
               .writeStream.format("parquet")
               .option("path", str(out / "all_edits"))
               .option("checkpointLocation", str(out / "ckpt_edits"))
               .outputMode("append").trigger(processingTime="10 seconds")
               .start())
    q_console = (found.select("event_time", "title", "kind", "match_type")
                 .writeStream.format("console").option("truncate", False)
                 .outputMode("append").trigger(processingTime="30 seconds")
                 .start())

    if not args.no_producer:
        thread = threading.Thread(target=producer.run, args=(args.minutes,),
                                  kwargs={"bootstrap": args.bootstrap},
                                  daemon=True)
        thread.start()
    time.sleep(args.minutes * 60 + 30)
    progress = [json.loads(p.json) if hasattr(p, "json") else dict(p)
                for p in q_edits.recentProgress]
    for q in (q_matches, q_windows, q_edits, q_console):
        q.processAllAvailable()
        q.stop()
    summarise(spark, progress)
    spark.stop()


if __name__ == "__main__":
    main()
