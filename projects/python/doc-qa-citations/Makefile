PYTHON ?= python3
PORT ?= 8000
DOCQA_DB ?= var/docqa.db
DOCQA_API_KEY ?= dev-api-key
DOCQA_BLOB_DIR ?= var/blobs
KAFKA ?= localhost:9092
# A local PostgreSQL with pgvector. For the one of docker compose, add
#   PG=postgresql://docqa:docqa-local@localhost:5432/docqa
PG ?= postgresql://portfolio:portfolio@localhost:5432/docqa
REDIS ?= redis://localhost:6379/5
Q ?= How many days of annual leave do full-time employees get?

export DOCQA_DB DOCQA_API_KEY DOCQA_BLOB_DIR

.PHONY: install sample ingest-sample run ask search eval test clean \
        run-kafka worker analytics kafka-demo test-kafka \
        migrate ingest-pg run-pg eval-pg test-pg test-platform \
        ui-install ui ui-check ui-build docker-build-ui

install:
	$(PYTHON) -m pip install -r requirements-dev.txt

# regenerate data/sample/*.pdf from data/sample/source/*.txt (output is byte for byte stable)
sample:
	$(PYTHON) -m scripts.build_sample_pdfs

ingest-sample:
	$(PYTHON) -m docqa ingest data/sample

run:
	$(PYTHON) -m uvicorn docqa.api:get_app --factory --host 0.0.0.0 --port $(PORT)

ask:
	$(PYTHON) -m docqa ask "$(Q)"

search:
	$(PYTHON) -m docqa search "$(Q)"

# separate store, so documents uploaded through the API do not change the numbers
eval:
	DOCQA_DB=var/eval.db $(PYTHON) -m docqa ingest data/sample > /dev/null
	DOCQA_DB=var/eval.db $(PYTHON) -m docqa eval --out var/eval_report.json

test:
	$(PYTHON) -m pytest

# Kafka mode against a broker on $(KAFKA), e.g. `docker compose up -d kafka kafka-init`
run-kafka:
	INGEST_MODE=kafka KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m uvicorn docqa.api:get_app --factory --host 0.0.0.0 --port $(PORT)

worker:
	KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m docqa worker

analytics:
	KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m docqa analytics

# the whole Kafka flow on the in-memory broker; prints every record (no broker needed)
kafka-demo:
	$(PYTHON) -m scripts.kafka_demo

# integration tests against a real broker (skipped by `make test`)
test-kafka:
	KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m pytest -m kafka

# PostgreSQL (pgvector) as the store and Redis as the cache, e.g. `docker compose up -d postgres redis`
# and `make migrate PG=postgresql://docqa:docqa-local@localhost:5432/docqa` (the same PG for the others)
migrate:
	DATABASE_URL=$(PG) $(PYTHON) -m docqa migrate

# REDIS_URL too: every writer bumps the corpus revision that cached answers are keyed by
ingest-pg:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) $(PYTHON) -m docqa ingest data/sample

run-pg:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) $(PYTHON) -m uvicorn docqa.api:get_app --factory --host 0.0.0.0 --port $(PORT)

# own schema, so documents uploaded through the API do not change the numbers
eval-pg:
	DATABASE_URL=$(PG) DB_SCHEMA=eval $(PYTHON) -m docqa ingest data/sample > /dev/null
	DATABASE_URL=$(PG) DB_SCHEMA=eval $(PYTHON) -m docqa eval --out var/eval_report_pg.json

# integration tests against a real Postgres and Redis (skipped by `make test`)
test-pg:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) $(PYTHON) -m pytest -m "postgres or redis"

# every integration test: Postgres, Redis and Kafka
test-platform:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m pytest -m "postgres or redis or kafka"

# The React web UI in frontend/ (Node 22). `make ui` serves it on :5173 and proxies /api
# to the API on $(PORT), so start `make run` (or run-pg / run-kafka) first.
ui-install:
	cd frontend && npm ci

ui:
	cd frontend && API_PROXY_TARGET=http://localhost:$(PORT) npm run dev

# what CI runs for the UI
ui-check:
	cd frontend && npm run lint && npm run format:check && npm run typecheck && npm test

ui-build:
	cd frontend && npm run build

docker-build-ui:
	docker build -t doc-qa-citations-ui:local frontend

clean:
	rm -rf var
