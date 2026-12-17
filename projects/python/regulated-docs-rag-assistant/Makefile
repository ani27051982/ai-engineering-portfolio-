# Developer commands for regulated-docs-rag-assistant (offline by default; the *-pg, *-kafka and
# integration targets use local services).
#
# Author: Animesh Kumar Dubey

PYTHON ?= python3
PORT ?= 8000
PG ?= postgresql://portfolio:portfolio@localhost:5432/regrag_py
REDIS ?= redis://localhost:6379/13
KAFKA ?= localhost:9092
Q ?= How often are high risk customers reviewed?

.PHONY: install test unit regression integration lint run run-services relay consume-stats migrate \
        ask search demo eval eval-degraded gate gate-degraded eval-pg goldens ui-fixtures \
        ui-install ui ui-test ui-lint docker-build docker-build-ui clean

install:
	$(PYTHON) -m pip install -r requirements-dev.txt

# unit and regression tests; integration tests skip themselves without the service variables
test:
	$(PYTHON) -m pytest

unit:
	$(PYTHON) -m pytest tests/unit

regression:
	$(PYTHON) -m pytest -m regression

# against real Postgres (pgvector), Redis and Kafka
integration:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m pytest -m integration

lint:
	$(PYTHON) -m ruff check regrag tests scripts

run:
	$(PYTHON) -m uvicorn regrag.api:get_app --factory --host 0.0.0.0 --port $(PORT)

# API with Postgres (SQL ranking), Redis and Kafka; run `make relay` and `make consume-stats` next to it
run-services:
	DATABASE_URL=$(PG) SEARCH_BACKEND=postgres REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) \
	  $(PYTHON) -m uvicorn regrag.api:get_app --factory --host 0.0.0.0 --port $(PORT)

relay:
	DATABASE_URL=$(PG) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m regrag relay

consume-stats:
	DATABASE_URL=$(PG) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m regrag consume-stats

migrate:
	DATABASE_URL=$(PG) $(PYTHON) -m regrag migrate

ask:
	$(PYTHON) -m regrag ask "$(Q)"

search:
	$(PYTHON) -m regrag search "$(Q)"

# a few questions that show an answer, an as-of answer and each refusal reason
demo:
	$(PYTHON) -m regrag ask "How often are high risk customers reviewed?"
	$(PYTHON) -m regrag ask "How long were customer due diligence records kept?" --as-of 2024-06-01
	$(PYTHON) -m regrag ask "What interest rate does Northwind Payments pay on savings accounts?"
	$(PYTHON) -m regrag ask "Should we refund this customer's disputed payment?"
	$(PYTHON) -m regrag ask "My card 4111 1111 1111 1111 was charged twice, what now?"

eval:
	$(PYTHON) -m regrag eval run --config good --k 5 --out var/eval_report.json

eval-degraded:
	$(PYTHON) -m regrag eval run --config degraded --k 5 --out var/eval_report_degraded.json

# the regression gate against baselines/baseline.json: good must pass, degraded must fail
gate:
	$(PYTHON) -m regrag eval gate --baseline baselines/baseline.json --config good

gate-degraded:
	$(PYTHON) -m regrag eval gate --baseline baselines/baseline.json --config degraded

eval-pg:
	DATABASE_URL=$(PG) DB_SCHEMA=regrag $(PYTHON) -m regrag eval run --backend postgres --out var/eval_report_pg.json

# after an intended behaviour change: rewrite tests/fixtures/*.json and the gate baseline, then review the diff
goldens:
	$(PYTHON) -m scripts.regen_goldens --baseline

ui-fixtures:
	$(PYTHON) -m scripts.capture_ui_fixtures

ui-install:
	cd frontend && $(PYTHON) -m pip install -r requirements-dev.txt

ui:
	cd frontend && API_BASE_URL=http://localhost:$(PORT) $(PYTHON) -m streamlit run app.py

ui-test:
	cd frontend && $(PYTHON) -m pytest

ui-lint:
	cd frontend && $(PYTHON) -m ruff check . && $(PYTHON) -m ruff format --check .

docker-build:
	docker build -t regulated-docs-rag-assistant:local .

docker-build-ui:
	docker build -t regulated-docs-rag-assistant-ui:local frontend

clean:
	rm -rf var
