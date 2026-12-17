# Common tasks for the LLM evaluation and observability toolkit (llmobs). Everything runs offline
# in memory by default; the *-services targets and `integration` use Postgres, Redis and Kafka.
#
# Author: Animesh Kumar Dubey

PYTHON ?= python3
API_PORT ?= 8000
UI_PORT ?= 8501
API_BASE_URL ?= http://localhost:$(API_PORT)

# Local services (each build uses its own database, Redis index and topic prefix).
DATABASE_URL ?= postgresql://portfolio:portfolio@localhost:5432/llmobs_py
REDIS_URL ?= redis://localhost:6379/15
KAFKA_BOOTSTRAP_SERVERS ?= localhost:9092
ALERTS_SCHEDULE ?= false
SERVICES = DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS)

.PHONY: install test unit integration regression goldens lint serve serve-demo serve-services demo demo-services \
        evals gate-good gate-bad migrate topics online-evals relay sdk-fixture ui-install ui ui-test ui-lint \
        docker-build docker-build-ui clean

install:
	@echo "Dependencies are not installed by this target. To install them run:"
	@echo "  $(PYTHON) -m pip install -r requirements-dev.txt"

# Unit and regression tests; the integration tests skip without the service variables.
test:
	$(PYTHON) -m pytest

unit:
	$(PYTHON) -m pytest -m "not integration and not regression"

integration:
	$(SERVICES) $(PYTHON) -m pytest -m integration

regression:
	$(PYTHON) -m pytest -m regression

# Rewrite tests/fixtures/golden/*.json from the current code (review the diff before committing).
goldens:
	$(PYTHON) -m tests.regression.golden

lint:
	$(PYTHON) -m ruff check .

# ---- collector and query API ----
serve:
	$(PYTHON) -m llmobs serve --port $(API_PORT)

# In memory, with the synthetic demo day and the three offline runs preloaded (good for the UI).
serve-demo:
	$(PYTHON) -m llmobs serve --demo --port $(API_PORT)

# The wall-clock alert schedule is off by default here because demo-services replays a simulated day
# (it evaluates the alerts at simulated times); use ALERTS_SCHEDULE=true for live traffic.
serve-services:
	$(SERVICES) LLMOBS_ALERTS_SCHEDULE=$(ALERTS_SCHEDULE) $(PYTHON) -m llmobs serve --port $(API_PORT)

# Simulate the demo day in process and print the summary (alerts fired, counts, cost).
demo:
	$(PYTHON) -m llmobs demo --out reports/demo.json

# Send the demo day to a running collector (make serve-services) instead.
demo-services:
	$(PYTHON) -m llmobs demo --collector $(API_BASE_URL)

# The three offline runs, then the gate: lite-v2 must pass against pro, lite must fail.
evals:
	$(PYTHON) -m llmobs evals run --variant pro --out reports/offline-pro.json
	$(PYTHON) -m llmobs evals run --variant lite --out reports/offline-lite.json
	$(PYTHON) -m llmobs evals run --variant lite-v2 --out reports/offline-lite-v2.json
	$(MAKE) gate-good
	! $(MAKE) gate-bad

gate-good:
	$(PYTHON) -m llmobs evals gate --baseline reports/offline-pro.json --candidate reports/offline-lite-v2.json --out reports/gate-lite-v2.json

gate-bad:
	$(PYTHON) -m llmobs evals gate --baseline reports/offline-pro.json --candidate reports/offline-lite.json --out reports/gate-lite.json

migrate:
	DATABASE_URL=$(DATABASE_URL) $(PYTHON) -m llmobs migrate

topics:
	KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) $(PYTHON) -m llmobs topics

online-evals:
	$(SERVICES) $(PYTHON) -m llmobs online-evals

relay:
	$(SERVICES) $(PYTHON) -m llmobs relay

# The span batch this SDK produces, shared with the Java build as a cross-language fixture.
sdk-fixture:
	$(PYTHON) -m llmobs sdk-fixture --out tests/fixtures/spans_from_python_sdk.json

# ---- dashboard ----
ui-install:
	$(PYTHON) -m pip install -r frontend/requirements-dev.txt

# Start the API first (make serve-demo); then open http://localhost:8501
ui:
	cd frontend && API_BASE_URL=$(API_BASE_URL) $(PYTHON) -m streamlit run app.py --server.port $(UI_PORT)

ui-test:
	cd frontend && $(PYTHON) -m pytest

ui-lint:
	cd frontend && $(PYTHON) -m ruff check . && $(PYTHON) -m ruff format --check .

docker-build:
	docker build -t llm-eval-observability-toolkit:local .

docker-build-ui:
	docker build -t llm-eval-observability-toolkit-ui:local frontend

clean:
	rm -rf reports .pytest_cache frontend/.pytest_cache
