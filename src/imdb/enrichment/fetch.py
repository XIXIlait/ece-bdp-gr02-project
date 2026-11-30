"""Enrichment step 2 (plain Python): collect human-written text from
Wikipedia, outside Spark.

Source chain, for any IMDb id (tt... or nm...):
1. Wikidata SPARQL endpoint: IMDb id (property P345) -> Wikidata item and
   its English Wikipedia article (batches of WIKIDATA_BATCH ids).
2. English Wikipedia API:
   - films: full plain-text extract, then the "Plot" section (or a close
     section name); the lead section is used when there is no plot section;
   - people: lead section (biography summary), BIO_BATCH pages per request.

Politeness: descriptive User-Agent, one request at a time, PAUSE seconds
between requests, maxlag=5 on the Wikipedia API, retries with exponential
back-off and Retry-After on 429 / 5xx.
Every record keeps its lineage (source URL, source API, retrieval time) and
a status explaining why information is missing. Results are appended to
JSONL caches, so an interrupted run can be resumed.
"""

import argparse
import json
import re
import time
from datetime import datetime, timezone

import pandas as pd
import requests

from imdb import config

USER_AGENT = ("ece-bdp-gr02-project/1.0 "
              "(https://github.com/XIXIlait/ece-bdp-gr02-project; "
              "student project)")
WIKIDATA_URL = "https://query.wikidata.org/sparql"
WIKIPEDIA_API = "https://en.wikipedia.org/w/api.php"
WIKIDATA_BATCH = 200
BIO_BATCH = 20
PAUSE = 0.2
MAX_RETRIES = 6
PLOT_SECTIONS = ["Plot", "Plot summary", "Synopsis", "Premise", "Story",
                 "Summary", "Storyline", "Plot synopsis"]

RAW = config.ENRICHMENT / "raw"
SESSION = requests.Session()
SESSION.headers["User-Agent"] = USER_AGENT


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def request(method, url, **kwargs):
    delay = 2.0
    for attempt in range(MAX_RETRIES):
        try:
            response = SESSION.request(method, url, timeout=60, **kwargs)
        except requests.RequestException:
            response = None
        if response is not None and response.status_code == 200:
            time.sleep(PAUSE)
            return response
        retry_after = None
        if response is not None:
            retry_after = response.headers.get("Retry-After")
        wait = float(retry_after) if retry_after and retry_after.isdigit() \
            else delay
        time.sleep(wait)
        delay *= 2
    raise RuntimeError(f"giving up after {MAX_RETRIES} attempts: {url}")


def batches(items, size):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def read_cache(path, key):
    if not path.exists():
        return {}
    with path.open(encoding="utf-8") as f:
        return {r[key]: r for r in map(json.loads, f)}


def append(path, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def wikidata_lookup(imdb_ids):
    """IMDb ids -> Wikidata item and English Wikipedia title (cached)."""
    path = RAW / "wikidata.jsonl"
    cache = read_cache(path, "imdb_id")
    todo = [i for i in imdb_ids if i not in cache]
    for batch in batches(todo, WIKIDATA_BATCH):
        values = " ".join(f'"{i}"' for i in batch)
        query = f"""
        SELECT ?imdb ?item ?article ?title WHERE {{
          VALUES ?imdb {{ {values} }}
          ?item wdt:P345 ?imdb .
          OPTIONAL {{
            ?article schema:about ?item ;
                     schema:isPartOf <https://en.wikipedia.org/> ;
                     schema:name ?title .
          }}
        }}"""
        response = request("POST", WIKIDATA_URL, data={"query": query},
                           headers={"Accept":
                                    "application/sparql-results+json"})
        found = {}
        for b in response.json()["results"]["bindings"]:
            found.setdefault(b["imdb"]["value"], {
                "wikidata_url": b["item"]["value"],
                "wikipedia_title": b.get("title", {}).get("value"),
                "wikipedia_url": b.get("article", {}).get("value")})
        records = []
        for i in batch:
            match = found.get(i)
            records.append({
                "imdb_id": i,
                "wikidata_url": match and match["wikidata_url"],
                "wikipedia_title": match and match["wikipedia_title"],
                "wikipedia_url": match and match["wikipedia_url"],
                "status": ("ok" if match and match["wikipedia_title"]
                           else "no_english_wikipedia_article" if match
                           else "no_wikidata_item"),
                "source": WIKIDATA_URL,
                "retrieved_at": now()})
        append(path, records)
        cache.update({r["imdb_id"]: r for r in records})
        print(f"  wikidata: {len(cache):,} / {len(imdb_ids):,}")
    return cache


def wiki_query(params):
    base = {"action": "query", "format": "json", "formatversion": "2",
            "redirects": "1", "maxlag": "5"}
    return request("GET", WIKIPEDIA_API, params={**base, **params}).json()


def find_section(text, names):
    for name in names:
        m = re.search(rf"\n==\s*{re.escape(name)}\s*==\n(.*?)(?=\n==[^=]|\Z)",
                      text, re.S | re.I)
        if m and m.group(1).strip():
            return name, m.group(1)
    return None, None


def lead(text):
    return re.split(r"\n==[^=]", text, maxsplit=1)[0]


def fetch_films(tconsts, links):
    path = RAW / "films.jsonl"
    cache = read_cache(path, "tconst")
    todo = [t for t in tconsts if t not in cache]
    for n, tconst in enumerate(todo, 1):
        link = links[tconst]
        record = {"tconst": tconst, "wikidata_url": link["wikidata_url"],
                  "wikipedia_title": link["wikipedia_title"],
                  "source_url": link["wikipedia_url"], "synopsis": None,
                  "synopsis_section": None, "status": link["status"],
                  "source_api": None, "retrieved_at": now()}
        if link["status"] == "ok":
            page = wiki_query({"prop": "extracts|info", "inprop": "url",
                               "explaintext": "1", "exsectionformat": "wiki",
                               "titles": link["wikipedia_title"]}
                              )["query"]["pages"][0]
            record["source_api"] = WIKIPEDIA_API
            text = page.get("extract")
            if page.get("missing") or not text:
                record["status"] = "wikipedia_page_missing"
            else:
                record["source_url"] = page.get("fullurl",
                                                record["source_url"])
                record["wikipedia_title"] = page["title"]
                section, body = find_section(text, PLOT_SECTIONS)
                if body:
                    record.update(synopsis=body, synopsis_section=section)
                else:
                    record.update(synopsis=lead(text),
                                  synopsis_section="lead",
                                  status="no_plot_section_lead_used")
        append(path, [record])
        if n % 200 == 0:
            print(f"  films: {n:,} / {len(todo):,}")
    return read_cache(path, "tconst")


def fetch_people(nconsts, links):
    path = RAW / "people.jsonl"
    cache = read_cache(path, "nconst")
    todo = [n for n in nconsts if n not in cache]
    missing = [n for n in todo if links[n]["status"] != "ok"]
    append(path, [{"nconst": n, "wikidata_url": links[n]["wikidata_url"],
                   "wikipedia_title": None, "source_url": None,
                   "biography": None, "status": links[n]["status"],
                   "source_api": None, "retrieved_at": now()}
                  for n in missing])
    todo = [n for n in todo if links[n]["status"] == "ok"]
    for k, batch in enumerate(batches(todo, BIO_BATCH), 1):
        titles = {links[n]["wikipedia_title"]: n for n in batch}
        data = wiki_query({"prop": "extracts|info", "inprop": "url",
                           "explaintext": "1", "exintro": "1",
                           "exlimit": "max", "titles": "|".join(titles)})
        query = data["query"]
        renamed = {}
        for step in query.get("normalized", []) + query.get("redirects", []):
            renamed[step["to"]] = renamed.get(step["from"], step["from"])
        pages = {}
        for page in query["pages"]:
            original = page["title"]
            while original in renamed:
                original = renamed[original]
            pages[original] = page
        records = []
        for title, nconst in titles.items():
            page = pages.get(title, {})
            text = (page.get("extract") or "").strip()
            records.append({
                "nconst": nconst,
                "wikidata_url": links[nconst]["wikidata_url"],
                "wikipedia_title": page.get("title", title),
                "source_url": page.get("fullurl",
                                       links[nconst]["wikipedia_url"]),
                "biography": text or None,
                "status": "ok" if text else "wikipedia_page_missing",
                "source_api": WIKIPEDIA_API, "retrieved_at": now()})
        append(path, records)
        if k % 25 == 0:
            print(f"  people: {k * BIO_BATCH:,} / {len(todo):,}")
    return read_cache(path, "nconst")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=None,
                        help="only the first N films (for testing)")
    args = parser.parse_args()

    films = pd.read_parquet(config.ENRICHMENT / "targets_films")
    people = pd.read_parquet(config.ENRICHMENT / "targets_people")
    tconsts = sorted(films["tconst"].unique())[:args.limit]
    people = people[people["tconst"].isin(tconsts)]
    nconsts = sorted(people["nconst"].unique())
    print(f"{len(tconsts):,} films and {len(nconsts):,} people to enrich")

    links = wikidata_lookup(tconsts + nconsts)
    fetch_films(tconsts, links)
    fetch_people(nconsts, links)
    print("done")


if __name__ == "__main__":
    main()
