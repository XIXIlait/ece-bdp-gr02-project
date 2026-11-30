# Implementation notes

Factual description of what the code does and of the parameters it uses (where to find them, what they are set to). It documents the code; it is not the methodology write-up of `REPORT.md`.

## Data loading (`src/imdb/ingest.py`, `src/imdb/io.py`, `src/imdb/schemas.py`)

- The 7 TSV files are read with explicit schemas (`schemas.RAW_SCHEMAS`), every column as a string, tab separator, header, quoting disabled (`quote=""`), and written to Parquet (`data/parquet`).
- Row counts: `results/row_counts.json`.

## Data preparation (`src/imdb/preparation.py`)

- **Missing values**: per column, `null_count` counts the IMDb marker `\N` (and real nulls), `empty_count` counts empty or blank strings. `missing_pct = (null + empty) / rows`.
- **Typing**: `\N` and empty strings become null, values are trimmed, numeric columns are cast with `try_cast` (a failed cast becomes null and is counted), comma separated lists (`genres`, `directors`, `writers`, `primaryProfession`, `knownForTitles`, `types`, `attributes`) become arrays.
- **Checks and handling** (constants `CURRENT_YEAR = 2026`, `MAX_AGE = 120`), each counted in `results/prep_quality_issues`:
  - duplicates on the primary keys of `schemas.PRIMARY_KEYS`: removed;
  - death year before birth year, age at death above 120: both years set to null;
  - birth year before 1000 or after 2026, death year after 2026: year set to null;
  - end year before start year: end year set to null;
  - runtime of 0 or less: set to null; runtime above 24 h: kept and counted;
  - `isAdult` not in {0, 1}: set to null;
  - rating outside [1, 10] or votes of 0 or less: row removed;
  - episode that is its own parent: row removed; season or episode number of 0 or less: set to null;
  - foreign keys (`ratings`, `crew`, `episode`, `akas`, `principals` to `title.basics`; `principals` to `name.basics`): orphan rows removed; ids of `directors`, `writers`, `knownForTitles` that do not exist: removed from the arrays;
  - person credited on a title released before their birth, or more than 10 years after their death: kept and counted.
- Output: `data/clean/<table>`.

## Exploration (`src/imdb/exploration.py`)

Common definitions: feature-length movie = `titleType == "movie"` and `runtimeMinutes >= 40` (`config.FEATURE_MIN_MINUTES`); years 1980-2025 (`config.FIRST_YEAR`, `config.LAST_YEAR`); `MIN_VOTES = 100`.

| Question | What the code computes |
|---|---|
| Q1 | Per genre (exploded `genres`, genres with at least 100 films): quartiles with `percentile_approx`; a movie is an outlier when its runtime is outside `[Q1 - 1.5 IQR, Q3 + 1.5 IQR]`. A z-score (mean, standard deviation of the genre) is also computed to rank the most extreme ones. |
| Q2 | Rated feature movies per (year, genre): sum of votes (popularity), number of films, vote-weighted rating; top 3 per year by sum of votes (`row_number`). |
| Q3 | Same table, top 3 vs the other genres per year: share of votes, share of films, votes per film, vote-weighted rating; averaged overall and by decade. |
| Q4 | Rated feature movies with at least 100 votes, directors from `title.crew`: exactly one movie with rating >= 8.0, at least 2 other movies, and average rating of the other movies <= 6.0. |
| Q5 | `tvSeries` with at least 3 seasons of 10 episodes or more (counted in `title.episode`); last season = highest season number; worst episode rating of the last season strictly lower than all other seasons, best rating of seasons 1-2 strictly higher than all later seasons. Ordered by votes of the series. |
| Q6 | Original language of the films from Wikidata (P364, `imdb.enrichment.languages`, films with exactly one original language); the IMDb `title.akas` heuristic (title equal to the original title, language or region mapped to a language) is kept for comparison. Successful film = rating >= 7.0 and >= 5,000 votes; actors = `category` actor or actress. |
| Q7 | Actors and actresses with feature movies of at least 100 votes: career span (last year - first year) >= 20 and >= 15 movies; peak = highest rated movie (ties: most votes, then earliest); early peak when the peak is in the first third of the career and the average rating of the first half of the career is higher than the second half. |
| Q8 | Roles director / writer / actor from `title.principals` (category) and `title.crew`; multi-talented = at least 2 different roles over the career; for people with both multi-role and single-role films, average rating of both groups. |

## Enrichment (`src/imdb/enrichment/`)

- `select.py` (Spark): feature movies 1980-2025 with >= 1,000 votes; weighted rating `WR = v/(v+m) R + m/(v+m) C` with `m = 1000` and `C` the mean rating of the candidates; top 10 per (genre, year) by `WR`; the 6 first credited principals per film by `ordering` are collected as candidates (`CANDIDATES_PER_FILM`). Output: `data/enrichment/targets_films`, `targets_people`, `results/enrichment_selection.json`.
- `fetch.py` (Python, outside Spark): Wikidata SPARQL (P345 = IMDb id) by batches of 200 ids to find the English Wikipedia article; Wikipedia API: full plain-text extract of each film and its "Plot" section (or "Plot summary", "Synopsis", "Premise", "Story", "Summary", "Storyline", "Plot synopsis"), lead section when none exists; lead section (`exintro`) of each person, 20 pages per request. User-Agent with the repository URL, one request at a time, 0.2 s pause, `maxlag=5`, up to 6 retries with exponential back-off and `Retry-After`. Raw records with status and lineage in `data/enrichment/raw/*.jsonl` (resumable cache).
- `clean.py` (Spark): explicit schema, whitespace normalisation, empty strings to null, timestamp parsing, join with the targets; for each film the 3 first credited candidates that have a biography are kept (`PRINCIPALS_PER_FILM`), completed with candidates without biography when fewer than 3 have one; a `note` column explains missing information; lineage columns `source_url`, `wikidata_url`, `source_api`, `retrieved_at`, `status`. Output: `data/enrichment/films_enriched`, `people_enriched`.
- `languages.py`: original language(s) (P364) of the rated feature movies with >= 1,000 votes, used by Q6.

## Streaming (`src/imdb/streaming/`)

- `producer.py`: Wikimedia EventStreams `recentchange` (server-sent events, reconnection with `Last-Event-ID`); keeps `server_name == en.wikipedia.org`, namespace 0 (articles), types `edit` and `new`; Kafka topic `wiki_changes` (3 partitions), key = page title.
- `job.py`: Kafka source (`startingOffsets = latest`), JSON parsed with an explicit schema, `event_time = timestamp_seconds(timestamp)`, `delay_seconds` = Kafka ingestion time - event time. Static lookup table: exact Wikipedia titles of the enriched films and people (`match_type = exact`) and lower-cased titles / names of feature movies with >= 10,000 votes and of their principals, compared with the page title without a trailing parenthesis (`match_type = name`). For name matches, the Wikipedia disambiguation in parentheses must be compatible: no parenthesis, "film" for a film, or a person word (actor, actress, director, filmmaker, screenwriter, writer, producer, comedian, cinematographer, composer, born) for a person; other pages (albums, songs, bands...) are discarded. Stream-static broadcast joins. Sinks (trigger 10 s): matched edits (Parquet, append), every received edit (Parquet, append), edits per 5-minute window with `withWatermark("event_time", "10 minutes")` (Parquet, append: a window is written once the watermark passes its end), console (30 s). At the end, the final count of every window is recomputed from the stored edits and compared with the windows already finalised by the watermark (`finalised_by_watermark`). Metrics from `recentProgress` of the query storing every edit (one read of the topic) in `results/streaming_metrics.json`.

## Open question (`src/imdb/open_question.py`)

Partnership = (director, lead actor or actress) with at least 3 feature movies together (>= 1,000 votes); lead = `ordering <= 3` in `title.principals`. Directors with partnership films and at least 2 other films: average rating of both groups, compared director by director, overall, by decade and as a distribution.
