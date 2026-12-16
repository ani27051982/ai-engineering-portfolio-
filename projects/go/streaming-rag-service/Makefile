# Everything runs offline unless noted. Integration targets need PostgreSQL with
# pgvector, Redis and Kafka (docker compose up -d postgres redis kafka kafka-init),
# reached through DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS.
GO        ?= go
BIN       := bin/ragsvc
VERSION   ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
API_KEYS  ?= dev-key-0001=demo,dev-key-0002=other

.PHONY: all build test test-short race integration lint fmt vet staticcheck bench eval eval-postgres \
        ingest ask run run-kafka docker compose-up compose-down k8s-render clean \
        ui-install ui-dev ui-check ui-docker

all: lint test build

build:
	$(GO) build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o $(BIN) ./cmd/ragsvc

test:
	$(GO) test ./...

test-short:
	$(GO) test -short ./...

race:
	$(GO) test -race ./...

integration:
	$(GO) test -race -tags integration -count=1 ./...

fmt:
	gofmt -w .

vet:
	$(GO) vet ./...
	$(GO) vet -tags integration ./...

staticcheck:
	staticcheck ./...
	staticcheck -tags integration ./...

lint: vet staticcheck
	@test -z "$$(gofmt -l .)" || { gofmt -l .; echo "gofmt needed"; exit 1; }

bench:
	$(GO) test -run '^$$' -bench . -benchmem ./internal/chunk ./internal/retrieve

# Retrieval and answer quality on the synthetic corpus, in memory.
eval: build
	mkdir -p reports
	$(BIN) eval --out reports/eval-memory.json

# The same against PostgreSQL + pgvector, in a throwaway schema.
eval-postgres: build
	mkdir -p reports
	psql "$(DATABASE_URL)" -c "CREATE SCHEMA IF NOT EXISTS rag_eval"
	DB_SCHEMA=rag_eval $(BIN) eval --out reports/eval-postgres.json; s=$$?; \
	psql "$(DATABASE_URL)" -c "DROP SCHEMA rag_eval CASCADE"; exit $$s

ingest: build
	RAG_SNAPSHOT_FILE=demo.snapshot.json $(BIN) ingest --corpus data/corpus --tenant demo

ask: build
	$(BIN) ask --corpus data/corpus "$(or $(Q),How many approvals does a tier 1 change need?)"

# The API in memory with the corpus loaded as tenant "demo".
run: build
	RAG_API_KEYS=$(API_KEYS) LOG_FORMAT=text STANDIN_TOKEN_DELAY=15ms $(BIN) serve --seed data/corpus

# The API with the Kafka path and the worker in-process (needs Postgres and Kafka).
run-kafka: build
	RAG_API_KEYS=$(API_KEYS) LOG_FORMAT=text INGEST_MODE=kafka KAFKA_CREATE_TOPICS=true $(BIN) serve --with-worker

# Knowledge Chat web UI (frontend/, Node 22). ui-dev proxies /api to `make run` on :8080.
ui-install:
	cd frontend && npm ci

ui-dev:
	cd frontend && npm run dev

ui-check:
	cd frontend && npm run lint && npm run format:check && npm run typecheck && npm test && npm run build

ui-docker:
	docker build -t streaming-rag-service-ui:local frontend

docker:
	docker build --build-arg VERSION=$(VERSION) -t streaming-rag-service:local .

compose-up:
	docker compose up --build

compose-down:
	docker compose down -v

k8s-render:
	@for o in base overlays/local overlays/aws overlays/azure overlays/gcp; do \
	  kubectl kustomize k8s/$$o > /dev/null && echo "k8s/$$o ok" || exit 1; done

clean:
	rm -rf bin reports demo.snapshot.json frontend/dist
