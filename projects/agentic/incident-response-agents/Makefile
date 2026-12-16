PYTHON ?= python3
PORT ?= 8000
SCENARIO ?= s01
PG ?= postgresql://portfolio:portfolio@localhost:5432/agentops
REDIS ?= redis://localhost:6379/11
KAFKA ?= localhost:9092

.PHONY: install lint fmt test smoke eval eval-report run simulate run-all scenarios \
        migrate index test-integration worker produce-alert docker compose-config k8s clean \
        ui-install ui-dev ui-check ui-docker

install:
	$(PYTHON) -m pip install -r requirements-dev.txt

lint:
	ruff check .
	ruff format --check .

fmt:
	ruff format .
	ruff check --fix .

# offline: no database, broker or API key needed (integration tests are deselected)
test:
	$(PYTHON) -m pytest -m "not postgres and not redis and not kafka"

# two scenarios end to end, one of them with a prompt injection in the logs
smoke:
	AGENTOPS_STATE_FILE=var/smoke.json $(PYTHON) -m incident_agents simulate s01
	AGENTOPS_STATE_FILE=var/smoke.json $(PYTHON) -m incident_agents simulate s28 --postmortem

# the stand-in and the reckless stand-in over every scenario, with the CI gate
eval:
	$(PYTHON) -m incident_agents eval --gate

eval-report:
	mkdir -p var
	$(PYTHON) -m incident_agents eval --per-scenario --out var/eval.json

run:
	$(PYTHON) -m uvicorn incident_agents.api:create_app --factory --host 0.0.0.0 --port $(PORT)

simulate:
	$(PYTHON) -m incident_agents simulate $(SCENARIO)

run-all:
	$(PYTHON) -m incident_agents run-all

scenarios:
	$(PYTHON) -m incident_agents scenarios

# Postgres (pgvector), Redis and Kafka, e.g. `docker compose up -d postgres redis kafka kafka-init`
migrate:
	DATABASE_URL=$(PG) $(PYTHON) -m incident_agents migrate

index:
	DATABASE_URL=$(PG) $(PYTHON) -m incident_agents index-runbooks

test-integration:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) \
		$(PYTHON) -m pytest -m "postgres or redis or kafka"

worker:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) \
		$(PYTHON) -m incident_agents worker

produce-alert:
	KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) $(PYTHON) -m incident_agents produce-alert $(SCENARIO)

docker:
	docker build -t incident-response-agents:local .

# Incident Command web UI (frontend/, Node 22). ui-dev proxies /api to `make run` on :$(PORT).
ui-install:
	cd frontend && npm ci --no-audit --no-fund

ui-dev:
	cd frontend && API_PROXY_TARGET=http://127.0.0.1:$(PORT) npm run dev

ui-check:
	cd frontend && npm run lint && npm run format:check && npm run typecheck && npm test && npm run build

ui-docker:
	docker build -t incident-response-agents-ui:local frontend

compose-config:
	docker compose config --quiet

k8s:
	for o in base overlays/local overlays/aws overlays/azure overlays/gcp; do \
		kubectl kustomize k8s/$$o > /dev/null && echo "k8s/$$o renders"; done

clean:
	rm -rf var .agentops-state.json .pytest_cache .ruff_cache frontend/dist
