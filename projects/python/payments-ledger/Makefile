# Developer commands for the Python payments ledger: tests, the API, the outbox relay,
# the statements consumer, the demo and the Streamlit console.
#
# Author: Animesh Kumar Dubey

PYTHON ?= python3
PORT ?= 8000

# Local Postgres (database ledger_py), Redis (DB 11) and Kafka (topic prefix ledger-py).
DATABASE_URL ?= postgresql://portfolio:portfolio@localhost:5432/ledger_py
REDIS_URL ?= redis://localhost:6379/11
KAFKA_BOOTSTRAP_SERVERS ?= localhost:9092
KAFKA_TOPIC_PREFIX ?= ledger-py
# With a real database the API insists on sign-in. This is the Keycloak of docker compose.
SIGN_IN = OIDC_ISSUER_URI=http://localhost:8082/realms/payments-ledger-python \
          OIDC_AUDIENCE=payments-ledger-python-api
SHARED_ENV = DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) \
             KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) KAFKA_TOPIC_PREFIX=$(KAFKA_TOPIC_PREFIX)

.PHONY: install test test-unit regression update-goldens integration test-all run services run-shared migrate \
        relay consumer demo demo-live demo-compose data realm lint docker-build ui-install ui ui-test ui-lint \
        docker-build-ui test-browser

install:
	$(PYTHON) -m pip install -r requirements-dev.txt

# Unit and regression tests; no services needed (integration tests skip themselves).
test:
	$(PYTHON) -m pytest

test-unit:
	$(PYTHON) -m pytest tests/unit

regression:
	$(PYTHON) -m pytest tests/regression

# Rewrite tests/fixtures/golden/*.json after an intended behaviour change; review the diff.
update-goldens:
	UPDATE_GOLDENS=1 $(PYTHON) -m pytest tests/regression

integration:
	$(SHARED_ENV) $(PYTHON) -m pytest tests/integration

test-all:
	$(SHARED_ENV) $(PYTHON) -m pytest

# In-memory store, in-process statement projection: no services at all, and no sign-in, so
# only this computer gets an answer.
run:
	$(PYTHON) -m uvicorn ledger.api:get_app --factory --host 127.0.0.1 --port $(PORT)

# Postgres, Redis, Kafka and Keycloak alone.
services:
	docker compose up --detach --wait postgres redis kafka keycloak

run-shared:
	$(SIGN_IN) $(SHARED_ENV) KAFKA_CREATE_TOPICS=true $(PYTHON) -m uvicorn ledger.api:get_app --factory --host 127.0.0.1 --port $(PORT)

migrate:
	DATABASE_URL=$(DATABASE_URL) $(PYTHON) -m ledger.migrate

# Stand-alone relay; the API also runs one (only one is active at a time, via an advisory lock).
relay:
	$(SHARED_ENV) $(PYTHON) -m ledger.relay --create-topics

consumer:
	$(SHARED_ENV) $(PYTHON) -m ledger.consumer --create-topics

# 200 payments in process (memory store, deterministic seed).
demo:
	$(PYTHON) -m ledger.demo

# The same demo over HTTP against a running API (make run or make run-shared). When the API
# asks for a sign-in, the demo signs in as the test system demo-robot.
demo-live:
	$(PYTHON) -m ledger.demo --base-url http://localhost:$(PORT)

# Against docker compose, through its sign-in gateway.
demo-compose:
	$(PYTHON) -m ledger.demo --base-url http://localhost:8080/api

# Write the Keycloak realms again after a change of sign-in/sign-in.json.
realm:
	$(PYTHON) ../../../shared/sign-in-gateway/keycloak/make_realm.py sign-in/sign-in.json

# Regenerate the sample settlement files in data/.
data:
	$(PYTHON) -m ledger.demo --write-data data

lint:
	$(PYTHON) -m ruff check .

docker-build:
	docker build -t payments-ledger-py:local .

# ---- Ledger Console UI (frontend/, Streamlit) -------------------------------------
API_BASE_URL ?= http://localhost:$(PORT)
UI_PORT ?= 8501

ui-install:
	$(PYTHON) -m pip install -r frontend/requirements-dev.txt

# Start the API first (make run); then open http://localhost:8501
ui:
	cd frontend && API_BASE_URL=$(API_BASE_URL) $(PYTHON) -m streamlit run app.py --server.port $(UI_PORT)

ui-test:
	cd frontend && $(PYTHON) -m pytest

ui-lint:
	cd frontend && $(PYTHON) -m ruff check .

# Every role signs in with a browser; needs docker compose up in another terminal.
test-browser:
	$(PYTHON) -m pip install -r frontend/requirements-e2e.txt && $(PYTHON) -m playwright install chromium
	cd frontend && $(PYTHON) -m pytest e2e

docker-build-ui:
	docker build -t payments-ledger-py-ui:local frontend
