# Build output goes outside the repository unless CARGO_TARGET_DIR is set otherwise.
CARGO_TARGET_DIR ?= $(HOME)/cargo-target/vse
export CARGO_TARGET_DIR

VSE := $(CARGO_TARGET_DIR)/release/vse
Q ?= How long are automatic snapshots kept?
PG ?= postgresql://portfolio:portfolio@localhost:5432/vectorsearch
REDIS ?= redis://localhost:6379/9
KAFKA ?= localhost:9092
PORT ?= 8080

.PHONY: build fmt lint test test-integration check ask eval eval-pg bench bench-quick \
        bench-pg criterion run run-pg migrate ingest-kafka docker compose-up compose-down \
        k8s-render clean ui-install ui-dev ui-check ui-docker

build:
	cargo build --release --locked

fmt:
	cargo fmt --all

lint:
	cargo fmt --all -- --check
	cargo clippy --all-targets --features integration -- -D warnings

# offline: unit tests, API tests over an in-memory store, mocked model providers
test:
	cargo test --locked

# needs Postgres (pgvector), Redis and Kafka; see README "Testing"
test-integration:
	TEST_DATABASE_URL=$(PG) TEST_REDIS_URL=$(REDIS) TEST_KAFKA_BROKERS=$(KAFKA) \
	  cargo test --locked --features integration

check: lint test

ask: build
	$(VSE) ask "$(Q)"

eval: build
	mkdir -p results
	$(VSE) eval --json results/eval.json

# also scores pgvector's exact search; uses its own schema, dropped by hand afterwards
eval-pg: build
	mkdir -p results
	DATABASE_URL=$(PG) DB_SCHEMA=vse_eval $(VSE) migrate
	DATABASE_URL=$(PG) DB_SCHEMA=vse_eval $(VSE) eval --json results/eval-pg.json

bench: build
	mkdir -p results
	$(VSE) bench --json results/bench.json

bench-quick: build
	$(VSE) bench --quick

bench-pg: build
	mkdir -p results
	DATABASE_URL=$(PG) DB_SCHEMA=vse_bench $(VSE) bench --pgvector --json results/bench-pg.json

criterion:
	cargo bench --bench hnsw

# memory mode: no DATABASE_URL, the bundled corpus is loaded at start
run: build
	VSE_ALLOW_ANONYMOUS=true LOG_FORMAT=text SEED_COLLECTION=larkspur HTTP_ADDR=127.0.0.1:$(PORT) $(VSE) serve

run-pg: build
	DATABASE_URL=$(PG) REDIS_URL=$(REDIS) KAFKA_BROKERS=$(KAFKA) MIGRATE_ON_START=true \
	VSE_ALLOW_ANONYMOUS=true LOG_FORMAT=text SEED_COLLECTION=larkspur HTTP_ADDR=127.0.0.1:$(PORT) $(VSE) serve

migrate: build
	DATABASE_URL=$(PG) $(VSE) migrate

ingest-kafka: build
	DATABASE_URL=$(PG) KAFKA_BROKERS=$(KAFKA) $(VSE) ingest --via kafka --collection larkspur-kafka

docker:
	docker build -t vector-search-engine:local .

# Vector Console web UI (frontend/, Node 22). ui-dev proxies /api to `make run` on :$(PORT).
ui-install:
	cd frontend && npm ci --no-audit --no-fund

ui-dev:
	cd frontend && API_PROXY_TARGET=http://127.0.0.1:$(PORT) npm run dev

ui-check:
	cd frontend && npm run lint && npm run format:check && npm run typecheck && npm test && npm run build

ui-docker:
	docker build -t vector-search-engine-ui:local frontend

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
