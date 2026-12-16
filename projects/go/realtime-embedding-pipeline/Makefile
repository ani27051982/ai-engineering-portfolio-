# Everything runs offline unless noted. Integration targets need PostgreSQL with
# pgvector, Redis and Kafka (docker compose up -d postgres redis kafka kafka-init),
# reached through DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS.
GO        ?= go
BIN       := bin/embedpipe
VERSION   ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
API_KEYS  ?= dev-key-0001=demo,dev-key-0002=other

.PHONY: all build test race integration lint fmt vet staticcheck generate replay smoke bench eval \
        run run-pipeline docker compose-up compose-down k8s-render clean \
        ui-install ui-dev ui-check ui-docker

all: lint test build

build:
	$(GO) build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o $(BIN) ./cmd/embedpipe

test:
	$(GO) test ./...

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

# The synthetic change stream (deterministic for a seed) and its labels.
generate: build
	mkdir -p reports
	$(BIN) generate --seed 7 --tickets 400 --out reports/stream.jsonl --labels reports/labels.json

# Replays the stream through the full pipeline in memory and keeps the index as a snapshot.
replay: generate
	EMB_SNAPSHOT_FILE=reports/index.snapshot.json $(BIN) replay --in reports/stream.jsonl

# What CI's smoke step runs: generate, replay, search, evaluate with a quality gate.
smoke: replay
	EMB_SNAPSHOT_FILE=reports/index.snapshot.json $(BIN) search --query "invoice charged twice" --k 3
	EMB_SNAPSHOT_FILE=reports/index.snapshot.json $(BIN) eval --use-store \
	  --min-similar-hit5 0.8 --min-similar-p5 0.6 --min-article-hit1 0.8 --json reports/eval.json

# Throughput and event-to-searchable lag, in memory (backlog and steady phases).
bench: build
	mkdir -p reports
	$(BIN) bench --json reports/bench.json

eval: build
	$(BIN) eval

# The query API with an in-process pipeline fed by the synthetic stream (no Kafka needed).
run: build
	EMB_API_KEYS=$(API_KEYS) LOG_FORMAT=text $(BIN) serve --demo

# The Kafka pipeline (needs Postgres, Redis and Kafka).
run-pipeline: build
	LOG_FORMAT=text KAFKA_CREATE_TOPICS=true $(BIN) pipeline

# Web UI (frontend/, Node 22). ui-dev proxies /api to `make run` on :8080.
ui-install:
	cd frontend && npm ci

ui-dev:
	cd frontend && npm run dev

ui-check:
	cd frontend && npm run lint && npm run format:check && npm run typecheck && npm test && npm run build

ui-docker:
	docker build -t realtime-embedding-pipeline-ui:local frontend

docker:
	docker build --build-arg VERSION=$(VERSION) -t realtime-embedding-pipeline:local .

compose-up:
	docker compose up --build

compose-down:
	docker compose down -v

k8s-render:
	@for o in base overlays/local overlays/aws overlays/azure overlays/gcp; do \
	  kubectl kustomize k8s/$$o > /dev/null && echo "k8s/$$o ok" || exit 1; done

clean:
	$(RM) -r bin reports frontend/dist
