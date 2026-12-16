PYTHON ?= python3
PORT ?= 8000
KAFKA ?= localhost:9092
PG ?= postgresql://portfolio:portfolio@localhost:5432/texttosql
REDIS ?= redis://localhost:6379/14
Q ?= Net revenue by store region in 2025

.PHONY: install lint test warehouse ask eval run migrate warehouse-pg index-pg eval-pg run-pg topics \
        audit-worker feedback-worker test-integration k8s-render ui-install ui-run ui-check ui-docker docker clean

install:
	$(PYTHON) -m pip install -r requirements-dev.txt

lint:
	ruff check .
	ruff format --check .

# offline: no Postgres, Redis, Kafka or model provider needed
test:
	$(PYTHON) -m pytest -m "not postgres and not redis and not kafka"

# the synthetic warehouse as a read-only DuckDB file (var/retail.duckdb)
warehouse:
	$(PYTHON) -m sqlagent load-warehouse

ask: var/retail.duckdb
	$(PYTHON) -m sqlagent ask "$(Q)"

eval: var/retail.duckdb
	$(PYTHON) -m sqlagent eval --gate

run: var/retail.duckdb
	$(PYTHON) -m uvicorn sqlagent.api:app_from_env --factory --host 0.0.0.0 --port $(PORT)

var/retail.duckdb:
	$(PYTHON) -m sqlagent load-warehouse

# PostgreSQL: the warehouse in schema `warehouse` read through role texttosql_reader, the
# application tables and the pgvector schema index; Redis DB 14; Kafka for the audit log
migrate:
	DATABASE_URL=$(PG) $(PYTHON) -m sqlagent migrate

warehouse-pg: migrate
	DATABASE_URL=$(PG) $(PYTHON) -m sqlagent load-warehouse --backend postgres

index-pg:
	DATABASE_URL=$(PG) WAREHOUSE_BACKEND=postgres $(PYTHON) -m sqlagent index-schema

eval-pg:
	DATABASE_URL=$(PG) WAREHOUSE_BACKEND=postgres $(PYTHON) -m sqlagent eval --gate --output var/eval_report_pg.json

topics:
	KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m sqlagent topics

run-pg:
	DATABASE_URL=$(PG) WAREHOUSE_BACKEND=postgres REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) \
	  $(PYTHON) -m uvicorn sqlagent.api:app_from_env --factory --host 0.0.0.0 --port $(PORT)

audit-worker:
	DATABASE_URL=$(PG) WAREHOUSE_BACKEND=postgres KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m sqlagent worker --role audit

feedback-worker:
	DATABASE_URL=$(PG) WAREHOUSE_BACKEND=postgres KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m sqlagent worker --role feedback

test-integration:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m pytest -m "postgres or redis or kafka"

docker:
	docker build -t text-to-sql-analytics:local .

# SQL Analyst web UI (frontend/): Streamlit over this API. `make run` in one shell,
# `make ui-run` in another, then open http://localhost:8501.
UI_PORT ?= 8501

ui-install:
	cd frontend && $(PYTHON) -m pip install -r requirements-dev.txt

ui-run:
	cd frontend && API_BASE_URL=http://127.0.0.1:$(PORT) $(PYTHON) -m streamlit run app.py --server.port $(UI_PORT)

ui-check:
	cd frontend && ruff check . && ruff format --check . && $(PYTHON) -m pytest

ui-docker:
	docker build -t text-to-sql-analytics-ui:local frontend

k8s-render:
	kubectl kustomize k8s/base > /dev/null
	for o in local aws azure gcp; do kubectl kustomize k8s/overlays/$$o > /dev/null && echo "$$o ok"; done

clean:
	rm -rf var
