# Common tasks. Integration targets expect the local services from the defaults below.
PG ?= postgres://portfolio:portfolio@localhost:5432/supportagents
REDIS ?= redis://localhost:6379/15
KAFKA ?= localhost:9092
CONSOLE_KEY ?= local-console-key
OVERLAYS := local aws azure gcp

.PHONY: install build dev chat eval eval-pg seed migrate worker topics resume verify-audit \
        lint format format-check schemas schemas-check typecheck test test-integration check \
        ui-install ui ui-check ui-build docker-build docker-build-ui compose-config kustomize clean

install:
	npm ci
	cd frontend && npm ci

build:
	npm run build

dev:
	CONSOLE_API_KEYS=$(CONSOLE_KEY) npm run dev

chat:
	npm run chat

eval:
	npm run eval -- --gate --out var/eval.json --markdown var/eval.md

# stores the run in Postgres, where the console's Metrics page reads it
eval-pg:
	DATABASE_URL=$(PG) npm run eval -- --gate --save

migrate:
	DATABASE_URL=$(PG) npm run migrate

seed:
	DATABASE_URL=$(PG) npm run seed

topics:
	KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) npm run cli -- create-topics

worker:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) npm run worker

# with Redis, so that it shares the conversation locks of a running API or worker
resume:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) npm run cli -- resume

verify-audit:
	DATABASE_URL=$(PG) npm run cli -- verify-audit

lint:
	npm run lint

format:
	npm run format

format-check:
	npm run format:check

schemas:
	npm run schemas

schemas-check:
	npm run schemas -- --check

typecheck:
	npm run typecheck

test:
	npm test

test-integration:
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) npm run test:integration

check: lint format-check schemas-check typecheck test ui-check

ui-install:
	cd frontend && npm ci

ui:
	cd frontend && npm run dev

ui-check:
	cd frontend && npm run lint && npm run format:check && npm run typecheck && npm test

ui-build:
	cd frontend && npm run build

docker-build:
	docker build -t customer-support-agents:local .

docker-build-ui:
	docker build -t customer-support-agents-ui:local frontend

compose-config:
	docker compose config --quiet

kustomize:
	@for o in $(OVERLAYS); do echo "== $$o"; kubectl kustomize k8s/overlays/$$o > /dev/null || exit 1; done

clean:
	rm -rf dist var coverage frontend/dist
