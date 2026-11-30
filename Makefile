RUN = docker compose exec spark python -m
MINUTES ?= 20

.DEFAULT_GOAL := help

.PHONY: up down download ingest preparation languages exploration enrichment-select \
	enrichment-fetch enrichment-clean enrichment producer streaming \
	open-question all help

up:
	docker compose up -d --build

down:
	docker compose down

download:
	bash scripts/download_imdb.sh

ingest:
	$(RUN) imdb.ingest

preparation:
	$(RUN) imdb.preparation

languages:
	$(RUN) imdb.enrichment.languages

exploration:
	$(RUN) imdb.exploration

enrichment-select:
	$(RUN) imdb.enrichment.select

enrichment-fetch:
	$(RUN) imdb.enrichment.fetch

enrichment-clean:
	$(RUN) imdb.enrichment.clean

enrichment: enrichment-select enrichment-fetch enrichment-clean

producer:
	$(RUN) imdb.streaming.producer --minutes $(MINUTES)

streaming:
	$(RUN) imdb.streaming.job --minutes $(MINUTES)

open-question:
	$(RUN) imdb.open_question

all: download ingest preparation languages exploration enrichment open-question

help:
	@echo "Steps, in this order (see PROJECT.md):"
	@echo "  make up                 build the Spark image, start Kafka + Spark"
	@echo "  make download           download the 7 IMDb files (1.9 GB)"
	@echo "  make ingest             TSV -> Parquet"
	@echo "  make preparation        profiling, quality checks, cleaning"
	@echo "  make languages          original languages from Wikidata"
	@echo "  make exploration        the 8 exploration questions"
	@echo "  make enrichment         select + fetch (about 2 h) + clean"
	@echo "  make open-question      open question"
	@echo "  make streaming MINUTES=20   producer + streaming job"
	@echo "  make all                every step except streaming"
	@echo "  make down               stop the containers"
