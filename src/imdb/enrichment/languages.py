"""Original language of the films, from Wikidata (property P364).

IMDb has no reliable original language field: the "original" row of
title.akas has no language and the other rows describe release titles.
This step collects the original language(s) of every rated feature film
with at least MIN_VOTES votes, by batches of WIKIDATA_BATCH IMDb ids
(same politeness rules as imdb.enrichment.fetch), and writes
data/enrichment/film_languages (tconst, language code, label, lineage).
"""

import argparse

import pandas as pd
from pyspark.sql import functions as F

from imdb import config, io
from imdb.enrichment.fetch import (RAW, WIKIDATA_BATCH, WIKIDATA_URL,
                                   append, batches, now, read_cache,
                                   request)

MIN_VOTES = 1000


def film_ids(min_votes):
    spark = config.get_spark("imdb_languages_ids")
    basics = io.read_clean(spark, "title.basics")
    ratings = io.read_clean(spark, "title.ratings")
    ids = (basics.filter((F.col("titleType") == "movie")
                         & (F.col("runtimeMinutes")
                            >= config.FEATURE_MIN_MINUTES))
           .join(ratings.filter(F.col("numVotes") >= min_votes), "tconst")
           .select("tconst").toPandas()["tconst"].tolist())
    spark.stop()
    return sorted(ids)


def fetch_languages(tconsts):
    path = RAW / "languages.jsonl"
    done = read_cache(path, "tconst")
    todo = [t for t in tconsts if t not in done]
    for batch in batches(todo, WIKIDATA_BATCH):
        values = " ".join(f'"{t}"' for t in batch)
        query = f"""
        SELECT ?imdb ?item ?code ?label WHERE {{
          VALUES ?imdb {{ {values} }}
          ?item wdt:P345 ?imdb ; wdt:P364 ?lang .
          OPTIONAL {{ ?lang wdt:P218 ?code }}
          OPTIONAL {{ ?lang rdfs:label ?label FILTER(lang(?label) = "en") }}
        }}"""
        response = request("POST", WIKIDATA_URL, data={"query": query},
                           headers={"Accept":
                                    "application/sparql-results+json"})
        found = {}
        for b in response.json()["results"]["bindings"]:
            imdb_id = b["imdb"]["value"]
            code = b.get("code", {}).get("value")
            label = b.get("label", {}).get("value")
            found.setdefault(imdb_id, {"wikidata_url": b["item"]["value"],
                                       "languages": []})
            pair = [code, label]
            if pair not in found[imdb_id]["languages"]:
                found[imdb_id]["languages"].append(pair)
        append(path, [{"tconst": t,
                       "wikidata_url": found.get(t, {}).get("wikidata_url"),
                       "languages": found.get(t, {}).get("languages", []),
                       "source": WIKIDATA_URL, "retrieved_at": now()}
                      for t in batch])
        done.update({t: True for t in batch})
        print(f"  languages: {len(done):,} / {len(tconsts):,}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--min-votes", type=int, default=MIN_VOTES)
    args = parser.parse_args()
    ids = film_ids(args.min_votes)
    print(f"{len(ids):,} films")
    fetch_languages(ids)

    rows = []
    for record in read_cache(RAW / "languages.jsonl", "tconst").values():
        languages = record["languages"] or [[None, None]]
        for code, label in languages:
            rows.append({"tconst": record["tconst"], "language_code": code,
                         "language_label": label,
                         "languages_count": len(record["languages"]),
                         "wikidata_url": record["wikidata_url"],
                         "source": record["source"],
                         "retrieved_at": record["retrieved_at"]})
    out = config.ENRICHMENT / "film_languages.parquet"
    pd.DataFrame(rows).to_parquet(out, index=False)
    print(f"written {out}")


if __name__ == "__main__":
    main()
