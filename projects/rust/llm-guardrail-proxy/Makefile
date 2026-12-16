# Build output goes outside the repository unless CARGO_TARGET_DIR is set otherwise.
CARGO_TARGET_DIR ?= $(HOME)/cargo-target/guard
export CARGO_TARGET_DIR

GUARD := $(CARGO_TARGET_DIR)/release/guard
PG ?= postgresql://portfolio:portfolio@localhost:5432/guardproxy
REDIS ?= redis://localhost:6379/13
KAFKA ?= localhost:9092
PORT ?= 8080
ADMIN ?= local-admin-key-change-me

.PHONY: build fmt lint test test-integration check eval eval-gate train bench bench-quick criterion \
        services-smoke run run-services migrate consume standin policies-check smoke docker compose-up compose-down \
        k8s-render clean ui-install ui-dev ui-check ui-docker

build:
	cargo build --release --locked

fmt:
	cargo fmt --all

lint:
	cargo fmt --all -- --check
	cargo clippy --all-targets --features integration -- -D warnings

# offline: unit tests and HTTP API tests (in-process stand-in, memory limits/decisions)
test:
	cargo test --locked

# needs Postgres, Redis (database 13) and Kafka; see README "Testing"
test-integration:
	TEST_DATABASE_URL=$(PG) TEST_REDIS_URL=$(REDIS) TEST_KAFKA_BROKERS=$(KAFKA) \
	  cargo test --locked --features integration --test integration_services

check: lint test

eval: build
	$(GUARD) eval

eval-gate: build
	$(GUARD) eval --gate

# rewrites model/injection_lr.json (deterministic; the unit tests check it matches)
train: build
	$(GUARD) train-injection --out model/injection_lr.json

bench: build
	mkdir -p results
	$(GUARD) bench --json results/bench.json

bench-quick: build
	$(GUARD) bench --quick

criterion:
	cargo bench --bench scanner

# memory mode: no services needed; the admin API is open on localhost only
run: build
	GUARD_ALLOW_ANONYMOUS_ADMIN=true LOG_FORMAT=text POLICY_FILE=examples/policies.yaml \
	CORS_ALLOW_ORIGIN=http://localhost:5173 HTTP_ADDR=127.0.0.1:$(PORT) $(GUARD) serve

run-services: build
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) MIGRATE_ON_START=true \
	GUARD_ADMIN_KEY=$(ADMIN) LOG_FORMAT=text POLICY_FILE=examples/policies.yaml HTTP_ADDR=127.0.0.1:$(PORT) $(GUARD) serve

migrate: build
	DATABASE_URL=$(PG) $(GUARD) migrate

consume: build
	DATABASE_URL=$(PG) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) HTTP_ADDR=127.0.0.1:9091 LOG_FORMAT=text $(GUARD) consume

standin: build
	$(GUARD) standin --addr 127.0.0.1:8090

policies-check: build
	$(GUARD) policies examples/policies.yaml

# the CI smoke run: bench --quick, the eval gate, one request through the stand-in
smoke: build
	./scripts/smoke.sh $(GUARD)

# end to end against real services: serve + consume, three requests, rows in Postgres
services-smoke: build
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BOOTSTRAP_SERVERS=$(KAFKA) ./scripts/services-smoke.sh $(GUARD)

docker:
	docker build -t llm-guardrail-proxy:local .

# Guard Console web UI (frontend/, Node 22). ui-dev proxies /api to `make run` on :$(PORT).
ui-install:
	cd frontend && npm ci --no-audit --no-fund

ui-dev:
	cd frontend && API_PROXY_TARGET=http://127.0.0.1:$(PORT) npm run dev

ui-check:
	cd frontend && npm run lint && npm run format:check && npm run typecheck && npm test && npm run build

ui-docker:
	docker build -t llm-guardrail-proxy-ui:local frontend

compose-up:
	docker compose up --build

compose-down:
	docker compose down -v

k8s-render:
	for d in k8s/base k8s/overlays/local k8s/overlays/aws k8s/overlays/azure k8s/overlays/gcp; do \
	  echo "== $$d"; kubectl kustomize $$d > /dev/null || exit 1; done

clean:
	cargo clean
	rm -rf results frontend/dist
