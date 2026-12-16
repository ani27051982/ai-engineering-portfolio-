PYTHON ?= python3
ADMIN_TOKEN ?= dev-admin-token
PORT ?= 8000
REGISTRY_DIR ?= model_registry

export ADMIN_TOKEN REGISTRY_DIR

# Local Postgres, Redis (DB 3) and Kafka for the integration tests and the shared mode.
DATABASE_URL ?= postgresql://portfolio:portfolio@localhost:5432/model_serving
REDIS_URL ?= redis://localhost:6379/3
KAFKA_BOOTSTRAP_SERVERS ?= localhost:9092

.PHONY: install train test run pipeline traffic clean-registry migrate seed-postgres \
        run-shared log-consumer test-integration test-kafka test-all docker-build traffic-shared

install:
	$(PYTHON) -m pip install -r requirements-dev.txt

train:
	$(PYTHON) -m scripts.train --registry-dir $(REGISTRY_DIR)

test:
	$(PYTHON) -m pytest

run:
	$(PYTHON) -m uvicorn app.main:get_app --factory --host 0.0.0.0 --port $(PORT)

# train -> register -> start shadow (via the admin API if the server is up, else the state file)
pipeline:
	SERVING_URL=http://localhost:$(PORT) $(PYTHON) -m pipelines.run_pipeline --registry-dir $(REGISTRY_DIR)

traffic:
	$(PYTHON) -m scripts.send_traffic --base-url http://localhost:$(PORT) --n 300

clean-registry:
	rm -rf $(REGISTRY_DIR)

# ---- shared mode: Postgres + Redis + Kafka --------------------------------------
migrate:
	DATABASE_URL=$(DATABASE_URL) $(PYTHON) -m app.migrate

seed-postgres:
	DATABASE_URL=$(DATABASE_URL) $(PYTHON) -m scripts.train --if-empty

# One gateway replica in shared mode; run a second with PORT=8001 REPLICA_ID=gw-b.
run-shared:
	DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
	  $(PYTHON) -m uvicorn app.main:get_app --factory --host 0.0.0.0 --port $(PORT)

log-consumer:
	DATABASE_URL=$(DATABASE_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
	  $(PYTHON) -m app.log_consumer --create-topics --metrics-port 9102

# Postgres and Redis integration tests (Kafka tests stay skipped)
test-integration:
	DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) $(PYTHON) -m pytest -m "postgres or redis" tests/integration

# Kafka integration tests (they also need Postgres and Redis)
test-kafka:
	DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
	  $(PYTHON) -m pytest -m kafka tests/integration

test-all:
	DATABASE_URL=$(DATABASE_URL) REDIS_URL=$(REDIS_URL) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
	  $(PYTHON) -m pytest

docker-build:
	docker build -t model-serving-canary-shadow:local .

traffic-shared:
	$(PYTHON) -m scripts.send_traffic --base-url http://localhost:8000 --base-url http://localhost:8001 --n 300

# ---- Release Control UI (frontend/, Streamlit) -----------------------------------
API_BASE_URL ?= http://localhost:$(PORT)
UI_PORT ?= 8501

ui-install:
	$(PYTHON) -m pip install -r frontend/requirements-dev.txt

# Start the gateway first (make run); then open http://localhost:8501
ui:
	cd frontend && API_BASE_URL=$(API_BASE_URL) $(PYTHON) -m streamlit run app.py --server.port $(UI_PORT)

ui-test:
	cd frontend && $(PYTHON) -m pytest

ui-lint:
	cd frontend && $(PYTHON) -m ruff check . && $(PYTHON) -m ruff format --check .

docker-build-ui:
	docker build -t model-serving-canary-shadow-ui:local frontend
