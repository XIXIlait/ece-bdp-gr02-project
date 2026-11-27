RUN = docker compose exec spark python -m

.PHONY: up down download ingest preparation languages exploration enrichment-select \
	enrichment-fetch enrichment-clean enrichment producer streaming \
	open-question all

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
	$(RUN) imdb.streaming.producer --minutes $(or $(MINUTES),20)

streaming:
	$(RUN) imdb.streaming.job --minutes $(or $(MINUTES),20)

open-question:
	$(RUN) imdb.open_question

all: download ingest preparation languages exploration enrichment open-question
