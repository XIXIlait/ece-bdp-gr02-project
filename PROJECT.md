# IMDb Big Data Project - Execution and Operations Guide

ECE Big Data Processing, fall 2026 (Adaltas) - group gr-02.

## Contributors

| Name | Git username | Email |
|---|---|---|
| Alexis Lainault | XIXIlait | alexis.lainault@edu.ece.fr |
| Antoine Appourchaux | Antoine924 | antoine.appourchaux@edu.ece.fr |

## What the project does

| Part | Code | Output |
|---|---|---|
| Ingestion | `src/imdb/ingest.py` | IMDb TSV files converted to Parquet (`data/parquet`) |
| Original languages | `src/imdb/enrichment/languages.py` | original language of the films from Wikidata, used by exploration question 6 |
| Data preparation | `src/imdb/preparation.py` | null profile, quality checks, cleaned tables (`data/clean`), `results/prep_*` |
| Data exploration | `src/imdb/exploration.py` | the 8 exploration questions, `results/explo_*` |
| Data enrichment | `src/imdb/enrichment/` (`select.py`, `fetch.py`, `clean.py`) | Wikipedia synopses and biographies with lineage (`data/enrichment`), `results/enrichment_*` |
| Streaming | `src/imdb/streaming/` (`producer.py`, `job.py`) | live Wikipedia edits matched with the IMDb data (`data/streaming`), `results/streaming_*` |
| Open question | `src/imdb/open_question.py` | `results/open_question_*` |

All the tables and figures quoted in `REPORT.md` are generated in `results/` by the jobs.

## Requirements

- Docker Desktop (or Docker Engine) with Docker Compose, **at least 8 GB of memory** given to Docker
- About **15 GB of free disk space** (raw files 1.9 GB, Parquet copies about 10 GB)
- `make`, `bash`, `curl` and `gzip` on the host (macOS, Linux or WSL)
- Internet access (IMDb datasets, Wikidata, Wikipedia and Wikimedia EventStreams)

Everything else (Java, Spark 4.2, PySpark, Kafka 4.1, Python libraries) runs in the containers defined in `compose.yaml`:

| Service | Image | Role |
|---|---|---|
| `kafka` | `apache/kafka-native:4.1.1` | Kafka broker (KRaft mode), `kafka:19092` inside the network, `localhost:9092` on the host |
| `spark` | built from `Dockerfile` (`quay.io/jupyter/pyspark-notebook:spark-4.2.0` + `requirements.txt`) | runs every job; the repository is mounted in `/home/jovyan/project` |

## Run the project from scratch

```bash
git clone https://github.com/XIXIlait/ece-bdp-gr02-project.git
cd ece-bdp-gr02-project

make up                 # build the Spark image and start Kafka + Spark
make download           # download the 7 IMDb files into data/raw (1.9 GB)
make ingest             # TSV -> Parquet                       (~6 min)
make preparation        # profiling, quality checks, cleaning  (~17 min)
make languages          # original language of the films from Wikidata (~10 min)
make exploration        # 8 exploration questions               (~12 min)
make enrichment-select  # top 10 films per genre and year + 3 principals
make enrichment-fetch   # Wikidata + Wikipedia collection (about 2 hours, can be stopped and resumed)
make enrichment-clean   # Spark cleaning, schema and lineage
make open-question      # open question
make streaming MINUTES=20   # producer + streaming job for 20 minutes
make down               # stop the containers
```

The steps must run in this order (each one reads the output of the previous ones). `make all` runs everything except the streaming part. Times were measured on a 10-core laptop with 8 GB given to Docker.

Without `make`, every target is a plain command, for example:

```bash
docker compose up -d --build
bash scripts/download_imdb.sh
docker compose exec spark python -m imdb.ingest
docker compose exec spark python -m imdb.streaming.job --minutes 20
```

### Settings

- `SPARK_DRIVER_MEMORY` (default `5g`) and `SPARK_SHUFFLE_PARTITIONS` (default `64`) can be changed in the environment of the `spark` service.
- The parameters of each question (vote thresholds, year range, window sizes) are constants at the top of each module.
- Keep the computer awake and plugged in during the long steps and the streaming run: a sleeping laptop stops the Spark driver.
- `make enrichment-fetch` writes its progress to `data/enrichment/raw/*.jsonl` and skips what is already collected, so it can be interrupted and started again. `python -m imdb.enrichment.fetch --limit 100` runs it on 100 films only.

### Monitoring

- Spark UI: <http://localhost:4040> while a job is running.
- Streaming: the job prints the matched edits every 30 seconds (`docker compose logs -f spark` or the terminal running `make streaming`).

## Repository layout

```
compose.yaml, Dockerfile, requirements.txt, Makefile
scripts/download_imdb.sh
src/imdb/            config, schemas, io helpers and one module per part
results/             generated tables (CSV + Markdown) and JSON summaries
PROJECT.md           this guide
REPORT.md            results and methodology
data/                (not versioned) raw, Parquet, clean, enrichment, streaming
```

## Git workflow

Each part is developed on its own feature branch and merged into `main` through a pull request reviewed and approved by the other member of the group. Branches: `feat/setup`, `feat/data-preparation`, `feat/exploration`, `feat/enrichment`, `feat/streaming`, `feat/open-question`, `docs/project-and-report`.

## Declaration of AI / LLM tools

TO COMPLETE AND CHECK BY THE GROUP before submission (the course rules require an explicit and accurate declaration).

| Tool | Used for | Not used for |
|---|---|---|
| Claude (Anthropic), through Claude Code | Writing the code of `src/imdb/` (ingestion, preparation, exploration, enrichment, streaming, open question), the Docker / Compose setup, the Makefile and this guide; running the jobs and generating the tables of `results/`. | The explanations, methodology and reasoning of `REPORT.md`, written by the group members. |
