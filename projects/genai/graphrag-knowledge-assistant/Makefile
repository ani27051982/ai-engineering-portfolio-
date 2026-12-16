PYTHON ?= python3
PORT ?= 8000
SNAPSHOT ?= var/graph.json
KG_API_KEYS ?= dev-api-key
KAFKA ?= localhost:9092
PG ?= postgresql://portfolio:portfolio@localhost:5432/graphrag
REDIS ?= redis://localhost:6379/10
Q ?= Who leads the team that owns the service affected by INC-2041?

export KG_API_KEYS

.PHONY: install corpus corpus-check lint test index ask ask-global eval run export \
        migrate index-pg eval-pg run-pg worker community-worker test-integration \
        k8s-render ui-install ui-run ui-check ui-docker clean

install:
	$(PYTHON) -m pip install -r requirements-dev.txt

# regenerate data/corpus and data/eval/questions.jsonl (byte for byte stable)
corpus:
	$(PYTHON) -m scripts.generate_corpus

corpus-check:
	$(PYTHON) -m scripts.generate_corpus --check

lint:
	ruff check .
	ruff format --check .

# offline: no Postgres, Redis, Kafka or model provider needed
test:
	$(PYTHON) -m pytest -m "not postgres and not redis and not kafka"

index:
	KG_SNAPSHOT=$(SNAPSHOT) $(PYTHON) -m graphrag_kb index --corpus data/corpus

ask:
	KG_SNAPSHOT=$(SNAPSHOT) $(PYTHON) -m graphrag_kb query "$(Q)"

ask-global:
	KG_SNAPSHOT=$(SNAPSHOT) $(PYTHON) -m graphrag_kb query "What are the recurring root causes across incidents?"

# own snapshot, so documents posted to the API do not change the numbers
eval:
	KG_SNAPSHOT=var/eval.json $(PYTHON) -m graphrag_kb eval --index-corpus data/corpus --out var/eval_report.json

run:
	KG_SNAPSHOT=$(SNAPSHOT) $(PYTHON) -m uvicorn graphrag_kb.api:get_app --factory --host 0.0.0.0 --port $(PORT)

export:
	KG_SNAPSHOT=$(SNAPSHOT) $(PYTHON) -m graphrag_kb export-graph --format graphml --out var/graph.graphml

# PostgreSQL (pgvector) as the store, Redis as the cache, Kafka for ingestion
migrate:
	DATABASE_URL=$(PG) $(PYTHON) -m graphrag_kb migrate

index-pg:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) $(PYTHON) -m graphrag_kb index --corpus data/corpus

eval-pg:
	DATABASE_URL=$(PG) DB_SCHEMA=eval $(PYTHON) -m graphrag_kb migrate
	DATABASE_URL=$(PG) DB_SCHEMA=eval $(PYTHON) -m graphrag_kb eval --index-corpus data/corpus --out var/eval_report_pg.json

run-pg:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) \
	  $(PYTHON) -m uvicorn graphrag_kb.api:get_app --factory --host 0.0.0.0 --port $(PORT)

worker:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m graphrag_kb worker --role extract

community-worker:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m graphrag_kb worker --role communities

test-integration:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m pytest -m "postgres or redis or kafka"

# Knowledge Graph Explorer (frontend/): Streamlit over this API. `make run` in one shell,
# `make ui-run` in another, then open http://localhost:8501.
UI_PORT ?= 8501

ui-install:
	cd frontend && $(PYTHON) -m pip install -r requirements-dev.txt

ui-run:
	cd frontend && API_BASE_URL=http://127.0.0.1:$(PORT) $(PYTHON) -m streamlit run app.py --server.port $(UI_PORT)

ui-check:
	cd frontend && ruff check . && ruff format --check . && $(PYTHON) -m pytest

ui-docker:
	docker build -t graphrag-knowledge-assistant-ui:local frontend

k8s-render:
	kubectl kustomize k8s/base > /dev/null
	for o in local aws azure gcp; do kubectl kustomize k8s/overlays/$$o > /dev/null && echo "$$o ok"; done

clean:
	rm -rf var
