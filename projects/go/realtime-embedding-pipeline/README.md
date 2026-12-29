# Real-time Embedding Pipeline in Go: Kafka Change Events to a Fresh pgvector Index, with LLM Enrichment and a Query API

[![go / realtime-embedding-pipeline](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/go-realtime-embedding-pipeline.yml/badge.svg?branch=main)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/go-realtime-embedding-pipeline.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/go-realtime-embedding-pipeline.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/go-realtime-embedding-pipeline.yml)
![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-franz--go-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-pgvector-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Cache-DC382D?logo=redis&logoColor=white)
![React](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)
![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C?logo=prometheus&logoColor=white)
![Tests](https://img.shields.io/badge/Tests-go%20test-00ADD8?logo=go&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Manifests-326CE5?logo=kubernetes&logoColor=white)

A reference implementation of a streaming indexer written the way a Go data service is usually run in production: one static binary, franz-go for Kafka, pgx for PostgreSQL, `log/slog`, configuration from the environment, Prometheus metrics, graceful shutdown with a drain, and every external dependency behind a small interface with an in-memory implementation next to the real one.

The setting is the support desk of Fieldnote, a fictional project-planning SaaS. Tickets and knowledge articles change all day in the desk's database; every change arrives on Kafka as a Debezium-style change event (`emb.cdc.events`, keyed by tenant and entity). The pipeline turns each event into a fresh, searchable vector within milliseconds: it validates and decodes the event, drops redelivered duplicates and stale out-of-order versions, redacts personal data in code, enriches the text with a summary, a category and a sentiment (an LLM, or a deterministic stand-in), chunks it, embeds the chunks in batches under a provider token budget with a Redis embedding cache, and upserts entity and chunk vectors into PostgreSQL with pgvector, idempotently by entity id and version (a delete removes the vectors and the text, also from the version history, and keeps a tombstone). Every successful write is announced on `emb.index.updated`, after a crash or a broker outage too; every record that cannot be processed lands on `emb.cdc.events.dlt` with the failure in its headers. Offsets are committed only up to the last contiguous record whose write or dead letter is done, so a crash replays work rather than losing it.

A query API on top of the index serves semantic search with filters, similar tickets, suggested knowledge articles with a cited suggested reply (RAG over the articles), version history, live pipeline statistics (throughput and event-to-searchable lag p50, p95 and p99) and a dead-letter browser. Redis holds the embedding cache, the dedup window, a shared per-tenant rate limit (a Lua token bucket) and the live statistics of every pipeline instance.

A web UI, the Fieldnote Index Console (React and TypeScript, in `frontend/`), shows the pipeline dashboard, search, ticket detail with similar tickets, suggestions and version history, a suggest-for-a-new-ticket screen and the dead letters; it talks to the API only, through its own `/api/` proxy.

All data is synthetic and generated deterministically from a seed. The embedder, the enricher and the answerer are offline stand-ins by default (a hashing embedder, a rule-based enricher and an extractive answerer, each clearly labelled as not being a model). OpenAI or Anthropic switch on with an API key and one environment variable; every model name is configurable.

## Architecture

![Architecture: web UI and HTTP API, Kafka change stream, five-stage pipeline with enrichment, chunking, batched embeddings and pgvector upserts, dead-letter topic, index-updated events, query path, Redis and the deployment targets](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph IN["Entry points"]
        UI["Fieldnote Index Console<br/>React 19 + TypeScript<br/>nginx serves it, proxies /api/"]
        API["Query API (net/http)<br/>X-API-Key -> tenant<br/>/v1/search, /v1/tickets/{id}/similar,<br/>/suggestions, /v1/suggest, /v1/stats, /v1/dlq"]
        CLI["embedpipe CLI<br/>generate, replay, bench,<br/>eval, search, migrate, topics"]
        SRC["support desk database<br/>(synthetic generator)"]
    end

    UI -->|"HTTPS /api: JSON"| API
    SRC -->|"Debezium-style envelope<br/>key tenant/entity"| CDC[["emb.cdc.events<br/>6 partitions, 7 days"]]
    CLI -->|"generate --kafka"| CDC

    subgraph PIPE["embedpipe pipeline (group emb-indexer)<br/>lanes by partition, bounded channels = backpressure"]
        DEC["1 decode + validate<br/>JSON Schema cdc.event.v1"]
        DED["2 dedup + ordering<br/>event window (Redis),<br/>version arbiter"]
        ENR["3 enrich<br/>PII redacted in code first,<br/>summary, category, sentiment<br/>(LLM or stand-in, schema-checked)"]
        CHK["4 chunk<br/>120 tokens, 20 overlap"]
        EMB["5 batch embed<br/>batch 64, linger 10 ms,<br/>token bucket, Redis cache"]
    end
    CDC --> DEC --> DED --> ENR --> CHK --> EMB
    EMB --> UPS["6 upsert<br/>entity + chunk vectors,<br/>only if version is newer;<br/>delete = tombstone"]
    UPS --> PG[("PostgreSQL + pgvector<br/>entities, entity_chunks (HNSW),<br/>entity_versions, dead_letters,<br/>index_announcements")]
    UPS -->|"after the write"| UPD[["emb.index.updated"]]
    DEC -->|"poison"| DLT[["emb.cdc.events.dlt<br/>dlt-* headers, 28 days"]]
    EMB -->|"refused, or retries exhausted"| DLT
    DLT --> PG
    UPS --> CMT["8 commit offsets<br/>contiguous done records only"]
    PIPE -->|"lag + stage histograms"| ST[("Redis DB<br/>emb:stats:*, emb:ec:*,<br/>emb:dedup:*, emb:rl:*")]

    subgraph Q["Query path"]
        SEARCH["9 search<br/>embed query, HNSW on chunks,<br/>filters: kind, category,<br/>sentiment, updated range"]
        SIM["similar tickets<br/>entity vector neighbours"]
        SUG["suggested articles<br/>+ answerer: cited reply,<br/>citations checked"]
    end
    API -->|"rate limit: Lua token bucket"| SEARCH
    API --> SIM
    API --> SUG
    SEARCH --> PG
    SIM --> PG
    SUG --> PG
    API -->|"/v1/stats"| ST

    subgraph DEP["Deployment"]
        K8S["Kubernetes (kustomize)<br/>local kind, AWS EKS,<br/>Azure AKS, Google GKE"]
    end
    K8S -.->|"runs"| UI
    K8S -.->|"runs"| API
    K8S -.->|"runs"| PIPE
```

</details>

## Design decisions

- **Ordering by partition, concurrency by lane.** Records are keyed `tenant/entity`, so every change to one ticket lands on one partition in order. Partitions are spread over lanes (`partition mod PIPELINE_LANES`); each lane is its own chain of stages connected by bounded channels, so partitions run in parallel while every record of a partition passes every stage in offset order. Enrichment, the slow stage with a real model, runs `ENRICH_CONCURRENCY` calls at once inside a lane and re-sequences the results.
- **Backpressure all the way to the broker.** A full channel blocks the stage before it, back to the poll loop, which stops polling. Measured below: offered 1,000 events per second against a 1,000,000 tokens-per-minute embedding budget, the pipeline sustained 462 events per second, lag grew, and nothing was dropped.
- **At-least-once delivery with an idempotent sink.** Offsets are committed every `COMMIT_INTERVAL` up to the end of the contiguous run of records that are written or dead-lettered, never past a record still in flight. A redelivered record is harmless: the write is conditional on the stored version being older (in one transaction, and safe under concurrent writers to the same entity), so replays and stale versions change nothing. Exactly-once Kafka transactions were not needed for that.
- **Two kinds of duplicate.** A redelivered event (same entity and event id) is dropped by a dedup window in Redis (`DEDUP_WINDOW`, one hour) before any model is called; a stale version (an upstream replaying an old snapshot, new event id, older version) is dropped by the version arbiter, first against what the pipeline has seen and finally in the database. An event that ended as a dead letter is in neither memory, so it can be sent again.
- **Failures are classified.** A record that cannot be decoded or fails its JSON Schema is poison and goes to the dead-letter topic at once. An embedding failure is retried with jittered exponential backoff (`RETRY_MAX_ATTEMPTS`, `RETRY_BASE`, `RETRY_MAX`) and dead-lettered after the last attempt (`max-attempts`) or at once when the error is permanent (`non-retriable`). Records share provider calls: when a call is refused, its texts are tried again in halves, so only the record with the refused text is dead-lettered. A refused API key, an unknown model, vectors of the wrong size, or a provider that refuses a harmless test text as well are no record's fault and stop the pipeline. A value that PostgreSQL can never store is a dead letter too, not an outage. An enrichment failure never blocks indexing: the record is indexed with the stand-in enrichment, marked as a fallback and counted. A store or producer outage is not a record's fault, so the pipeline stops without committing and the records are redelivered after restart. Redis is optional everywhere: without it the pipeline and the API run on, start, and stay ready, without the cache, the dedup window, the shared rate limit and the statistics (after a failed call the pipeline asks it again ten seconds later).
- **Guardrails in code, not in the prompt.** Emails, phone numbers, card numbers and IP addresses are redacted before any model sees the text and before it is embedded, tags and product names included (see the limits of redaction below); a model's enrichment must be one JSON object that validates against `schemas/enrichment.v1.json`, and its summary is redacted again. The suggested reply may cite only the articles it was given; a reply that cites anything else is rejected and the extractive stand-in answers instead, marked as a fallback.
- **Batching and a budget for the embedding provider.** Chunks are embedded in batches of up to `EMBED_BATCH_SIZE`, waiting at most `EMBED_LINGER` to fill one; a token bucket holds the call rate of each process under `EMBED_TOKENS_PER_MINUTE` (with several replicas, set the provider's limit divided by their number; the API embeds queries too); a cache keyed by the embedder and the SHA-256 of the text (Redis, 24 hours; an in-process LRU without Redis) skips text that has been embedded before, which is common when only a ticket's status changes.
- **Filters and the vector index.** pgvector's HNSW scan returns the nearest chunks of all tenants, and PostgreSQL applies the tenant and the filters afterwards, so a small tenant or a narrow filter could come back short. The query lets pgvector 0.8 or newer go on scanning, and when too few rows still come back it runs once more without the vector index, exactly.
- **Lag as a first-class SLO.** Event-to-searchable lag (source timestamp to the commit of the index write) and per-stage latency are recorded in mergeable log-bucket histograms; every pipeline instance publishes its own to Redis, and `/v1/stats` merges them, so p50, p95 and p99 are merged across replicas (from 15% wide buckets, so a percentile can read up to 15% high). The same values are Prometheus histograms.
- **What redaction does not find.** It knows formats, not meaning: card numbers of 13 to 19 digits that pass the Luhn check (also next to other digits, with spaces, dots or dashes in groups of three or more), phone numbers with a plus and country code, ten-digit numbers grouped 3-3-4 or 5-5, IPv4 and IPv6 addresses, and mail addresses in Latin, Greek or Cyrillic letters. Names, postal addresses, national numbers in other groupings, account numbers, and anything spelled out are not found. The other way round, ten digits in a row or in two groups of five count as a phone number unless a word such as "order" or "invoice" comes directly before them (two ZIP codes or a time in seconds may be replaced), and about one in ten unrelated numbers with the length and the first digits of a card passes the Luhn check. Dates and years are kept.
- **Stand-ins are honest.** The hashing embedder is lexical, the enricher is rules and the answerer copies sentences from the article it cites. The API, the UI and the evaluation say so everywhere they appear.

## Quick start

Go 1.26 or newer (the module says `go 1.26.0`; it was built here with Go 1.27). No servers are needed for the first three steps.

```sh
make build                     # bin/embedpipe
make smoke                     # generate the stream, replay it through the pipeline in memory,
                               # run one search, evaluate with a quality gate (what CI runs)
make bench                     # throughput and lag in memory; writes reports/bench.json
```

`make smoke` generates the seed-7 stream (1,152 change events: 400 tickets and 48 articles; 448 creates, 634 updates, 15 deletes, 31 redelivered duplicates, 22 stale versions and 2 poison records), replays it through the full pipeline in memory, and searches the snapshot:

```sh
EMB_SNAPSHOT_FILE=reports/index.snapshot.json bin/embedpipe search --query "invoice charged twice" --k 3
```

```json
{
  "query": "invoice charged twice",
  "hits": [
    {
      "entity_id": "TCK-000228",
      "kind": "ticket",
      "title": "Duplicate charge on my card",
      "category": "billing",
      "score": 0.46474903676997137,
      "snippet": "Thanks for the great help last time, really appreciated. Our card was charged twice for the annual renewal on the same day. ..."
    },
    {
      "entity_id": "TCK-000125",
      "kind": "ticket",
      "title": "Charged twice for our renewal",
      "category": "billing",
      "snippet": "... The card used was [CARD]. Thanks. ..."
    }
  ]
}
```

(Shortened. Note `[CARD]`: the generator writes fake card numbers, emails and phone numbers into some tickets so that redaction is exercised.)

### Run the API with a live pipeline in one process

```sh
make run          # embedpipe serve --demo: the API on :8080 with a pipeline running in-process,
                  # fed by the synthetic generator; API keys dev-key-0001 (tenant demo), dev-key-0002 (tenant other)
sh examples/curl.sh
```

`examples/curl.sh` walks through readiness, `/v1/stats`, a filtered search, similar tickets, suggestions for a ticket, a suggestion for a new ticket (`examples/suggest.json`), version history, tenant isolation and the dead letters. `examples/cdc-event.json` is one generated change event.

### Run against PostgreSQL, Redis and Kafka

```sh
export DATABASE_URL='postgresql://user:pass@localhost:5432/embedpipe?sslmode=disable'
export REDIS_URL=redis://localhost:6379/0 KAFKA_BOOTSTRAP_SERVERS=localhost:9092
bin/embedpipe migrate
bin/embedpipe topics                                   # emb.cdc.events, emb.index.updated, emb.cdc.events.dlt
bin/embedpipe pipeline &                               # consumer group emb-indexer, metrics on :9090
bin/embedpipe generate --kafka --seed 7 --tickets 400  # produce the stream
EMB_API_KEYS=dev-key-0001=demo bin/embedpipe serve     # the query API on :8080
```

`scripts/ci-kafka-e2e.sh` does exactly this and checks the result (see Testing).

### Run the web UI

```sh
make run            # the API on :8080
make ui-install     # npm ci in frontend/ (Node 22)
make ui-dev         # Vite on http://localhost:5173, proxies /api to API_PROXY_TARGET (default http://localhost:8080)
```

Paste `dev-key-0001` on the Settings screen.

### Use a real model

```sh
export OPENAI_API_KEY=...            # enrichment, embeddings and the answerer with OpenAI
export EMBEDDINGS_PROVIDER=openai    # text-embedding-3-small, EMBEDDING_DIM=1536
export ENRICH_PROVIDER=openai LLM_PROVIDER=openai   # gpt-4o-mini, or OPENAI_MODEL
# or: export ANTHROPIC_API_KEY=... ENRICH_PROVIDER=anthropic LLM_PROVIDER=anthropic  (claude-sonnet-5-5, or ANTHROPIC_MODEL)
```

Both adapters are plain HTTP clients with retries on 429 and 5xx (honouring `Retry-After`), a timeout, and token accounting in `emb_llm_tokens_total`. The embedding dimension is part of the schema (`vector(384)` by default); switching to a 1536-dimension model means a fresh database with `EMBEDDING_DIM=1536`.

## Web UI

The Fieldnote Index Console (`frontend/`) is a separate deployable that uses only the HTTP API. It is Vite, React 19 and TypeScript (strict), React Router, TanStack Query for server state and Tailwind CSS v4, with no component kit.

| Screen | What it does |
|---|---|
| Dashboard | Polls `/v1/stats` every 2 seconds: throughput with a sparkline of events per second, event-to-searchable lag p50, p95 and p99, records in flight, dead letters, enrichment failures and the embedding cache hit rate, per-stage latency, outcome counts (upserted, deleted, duplicates and stale versions skipped, dead-lettered), the index of this tenant (entities, chunks, versions), and where the statistics come from, with the store and embedder in use. Says plainly when no pipeline instance has reported in the last 30 seconds, and shows a banner when the stand-ins are in use. |
| Search | `POST /v1/search` with kind, category, sentiment and an updated-at range; each hit shows its score, labels and the matching chunk. |
| Tickets and articles | The indexed entities of the tenant, filterable by kind, with paging. |
| Ticket detail | The indexed text after PII redaction, the enrichment (summary, category, sentiment, source and model, redaction counts, fallback marker), similar tickets, suggested articles with the suggested reply and its citations, and the version history (create, update, delete, with event ids and times). |
| Suggest | Title and description of a new ticket go to `POST /v1/suggest`; shows the ranked articles and the cited suggested reply, or says that no article is close enough. |
| Dead letters | `/v1/dlq`: reason, stage, error, attempts and the original topic, partition and offset of every dead-lettered record of the tenant; operator tenants (`EMB_OPERATOR_TENANTS`) also see records that could not be attributed to a tenant (poison). |
| Settings | The API key (which selects the tenant), kept in `sessionStorage` for the tab and sent as `X-API-Key`, never stored in the build (changing it drops everything loaded with the previous key); and the backend's readiness checks. |

Every screen has loading, empty and error states (including rate limiting with `Retry-After`); when the API is down the UI says so instead of showing anything made up. In the container, `nginxinc/nginx-unprivileged` serves the build on port 8080 as uid 101 with a strict Content-Security-Policy and other security headers, gzip, long-lived caching for hashed assets, the single-page-app fallback, and a reverse proxy to `API_UPSTREAM` for `/api/v1/` and `/api/readyz` only, so the API's `/metrics` is not public. `docker compose up --build` serves it on http://localhost:3000. No screenshots are included: there was no browser on the machine this was built on.

## API

Every `/v1` route needs `X-API-Key`; the key selects the tenant (keys are configured as `EMB_API_KEYS=key=tenant,...` and held only as SHA-256 hashes). Every response carries `X-Request-Id`; errors are `{"error", "message", "request_id"}`. A per-tenant token bucket (`RATE_LIMIT_RPS`, `RATE_LIMIT_BURST`, shared through Redis by every replica) answers 429 with `Retry-After`, and fails open if Redis is unreachable.

| Method and path | What it does |
|---|---|
| `GET /healthz`, `GET /readyz` | Liveness; readiness with each dependency's check: 503 while the store does not answer; Redis is reported but not required. The reason of a failure is in the log only. |
| `GET /metrics` | Prometheus metrics. |
| `GET /v1/stats` | The merged statistics of every live pipeline instance (throughput, lag and stage percentiles, outcome counters, cache hit rate), the tenant's index counts, and the wiring. |
| `POST /v1/search` | `{"query", "k", "filter": {"kinds", "category", "sentiment", "from", "to"}}`: chunk-level vector search, one hit per entity, with the best chunk as the snippet. |
| `GET /v1/entities` | `?kind=&limit=&offset=&include_deleted=`. |
| `GET /v1/entities/{id}` | One ticket or article with its enrichment. |
| `GET /v1/entities/{id}/history` | Every indexed version: op, version, event id, source time. |
| `GET /v1/tickets/{id}/similar` | `?k=`: nearest tickets by entity vector. |
| `GET /v1/tickets/{id}/suggestions` | `?k=`: nearest knowledge articles and a suggested reply that cites them. |
| `POST /v1/suggest` | `{"title", "body", "k"}`: the same for a ticket that does not exist yet. |
| `GET /v1/dlq` | `?limit=`: the tenant's dead letters, with personal data redacted. |

## CLI

```text
embedpipe serve        run the query API (--demo streams synthetic events through an in-process pipeline)
embedpipe pipeline     consume change events from Kafka and keep the index fresh
embedpipe generate     write the synthetic change stream to a file or to Kafka
embedpipe replay       run a stream file through the pipeline in memory, or produce it to Kafka
embedpipe search       run one semantic search against the configured index
embedpipe migrate      apply the embedded Postgres migrations
embedpipe topics       create the Kafka topics and wait for partition leaders
embedpipe bench        measure throughput and event-to-searchable lag in memory
embedpipe eval         score similar tickets and article suggestions on the labelled stream
embedpipe healthcheck  probe a running server (for container health checks)
embedpipe version      print the version
```

`embedpipe <command> -h` lists the flags. Exit codes: 0 success, 1 failure (including a failed quality gate), 2 usage error.

## Search evaluation

Every generated ticket is about one known issue from a catalog of support issues, and every issue has one knowledge article (plus general articles that belong to no issue, as distractors); the generator keeps these labels. `embedpipe eval` indexes the stream and scores two tasks over every live ticket, next to a random ranking of the same candidates:

- **Similar tickets**: are the nearest tickets about the same issue? Hit rate at k (a relevant ticket in the top k), MRR@10 and precision at 5.
- **Article suggestions**: is the ticket's issue article ranked first? Hit rate at k and MRR@10 (precision at 5 is at most 0.2 here, as there is one right article).

Measured here on the seed-7 stream (tenant `demo`: 334 live tickets, 24 live articles), with the hashing stand-in embedder:

| Task | System | Hit@1 | Hit@5 | MRR@10 | P@5 |
|---|---|---|---|---|---|
| Similar tickets | pipeline, in memory | 1.000 | 1.000 | 1.000 | 0.997 |
| Similar tickets | random baseline | 0.057 | 0.225 | 0.132 | 0.052 |
| Article suggestions | pipeline, in memory | 0.994 | 1.000 | 0.9965 | 0.200 |
| Article suggestions | random baseline | 0.036 | 0.222 | 0.115 | 0.044 |

The same stream run through Kafka into PostgreSQL with pgvector (HNSW, `ef_search` 100) gave the same scores: similar tickets hit@1 1.000 and P@5 0.997, articles hit@1 0.994 and MRR@10 0.9965.

These numbers are high because the synthetic tickets about one issue share template phrasing, which a lexical embedder matches easily. They show that the pipeline indexes the right text and that search, filters and the neighbour queries work end to end; they are not a measure of a real embedding model on real tickets. CI gates on them (`--min-similar-hit5 0.9 --min-similar-p5 0.8 --min-article-hit1 0.9`, and the system must beat the random baseline) so that a regression in chunking, enrichment, redaction or search shows up as a failed build.

## Kafka design

| Topic | Key | Partitions | Retention | Producer | Consumer |
|---|---|---|---|---|---|
| `emb.cdc.events` | `tenant/entity_id` | 6 (`KAFKA_PARTITIONS`) | 7 days | the source system (here `embedpipe generate`) | `embedpipe pipeline`, group `emb-indexer` |
| `emb.index.updated` | `tenant/entity_id` | 6 | 7 days | the pipeline, after each index write | downstream systems (none in this project) |
| `emb.cdc.events.dlt` | original key | 1 | 28 days | the pipeline | operators; the pipeline also records each dead letter in PostgreSQL for `/v1/dlq` |

- **Payloads** are JSON with a schema per topic in `schemas/` (`cdc.event.v1`, `index.updated.v1`); every record carries headers `event-type`, `schema-version`, `content-type`, `producer` and `tenant-id`. The change event is a Debezium-style envelope (`op` c, u, d, or r for a row of the initial snapshot, which is indexed as a create; `before`, `after`, `source.ts_ms`) with an event id and the entity's version.
- **Dead-letter headers**: `dlt-reason` (`poison`, `non-retriable`, `max-attempts`, `panic`), `dlt-stage`, `dlt-error-type`, `dlt-error-message`, `dlt-attempts`, `dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset`, `dlt-consumer-group`, `dlt-failed-at`. The original key, value and headers are kept, so the record can be sent again; a value too large for the topic is cut and marked with `dlt-value-truncated` and `dlt-original-value-size` (the original is at the position the headers name).
- **Producers** are idempotent with `acks=all` and lz4 compression (`KAFKA_COMPRESSION`; Azure Event Hubs accepts only `gzip` or `none`, and the Azure overlay sets `gzip`); the dead letter and the `index.updated` event are produced before the offset is committed.
- **Consumer**: cooperative-sticky rebalancing; on revoke, records of the revoked partitions are dropped from the lanes and their last done positions committed; manual commits only.
- **Topics** are created by `embedpipe topics` (or the compose and Kubernetes jobs), never by broker auto-creation; `KAFKA_CREATE_TOPICS=true` makes the pipeline create them at start.
- **Security**: `KAFKA_SECURITY_PROTOCOL` `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`; SASL `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` or `OAUTHBEARER` (token read from `KAFKA_SASL_OAUTH_TOKEN_FILE` on every connection); a custom CA with `KAFKA_TLS_CA_FILE`.

## Data model

PostgreSQL (migrations embedded in the binary, applied by `embedpipe migrate` or at start with `DB_AUTO_MIGRATE`):

| Table | What it holds |
|---|---|
| `entities` | One row per ticket or article and tenant: current version, deleted flag, text after redaction, labels, enrichment (summary, category, sentiment, and a JSON column with source, model, redaction counts and any error), content hash, embedder, the entity vector (`vector(384)`, HNSW cosine) and timestamps. Primary key `(tenant_id, entity_id)`. |
| `entity_chunks` | The chunks of each entity with their vectors (HNSW cosine) and filter columns (kind, category, sentiment, updated_at). Replaced in the same transaction as the entity. |
| `entity_versions` | Every applied version: op, event id, source time, and the title and summary until the entity is deleted. |
| `index_announcements` | Index writes whose `emb.index.updated` is not confirmed yet: written in the transaction of the index write, removed after the produce. |
| `dead_letters` | Every dead-lettered record (unique by topic, partition and offset) for the browser: the first 8,000 bytes of the value, with personal data redacted (the topic keeps the original for its 28 days). A record whose key and value name different tenants is shown to operators only. The table has no retention of its own: delete old rows by `failed_at`; rows written before redaction was added hold the original text and are redacted only when shown. |
| `index_meta`, `schema_migrations` | The embedder and dimension the index was built with (a mismatch refuses to start), and the applied migrations. |

Redis (`REDIS_KEY_PREFIX`, default `emb:`):

| Key | What it holds |
|---|---|
| `emb:ec:<sha256(embedder, text)>` | A cached embedding, 24 hours (`EMBED_CACHE_TTL`). |
| `emb:dedup:<tenant>/<entity>:<event id>` | A seen event, for `DEDUP_WINDOW` (event ids are unique only within their source). |
| `emb:rl:<tenant>` | The tenant's token bucket (a Lua script refills and takes atomically). |
| `emb:stats:<instance>`, `emb:stats:instances` | Each pipeline instance's counters and histograms, and a sorted set of live instances by last report. |

Without `DATABASE_URL` the index is in memory (optionally saved to `EMB_SNAPSHOT_FILE`); without `REDIS_URL` the cache, dedup window, rate limit and statistics are in process.

## Observability

`log/slog` JSON logs with request ids. Prometheus metrics on `/metrics` of the API and on the pipeline's `:9090`: `emb_event_to_searchable_seconds`, `emb_stage_duration_seconds{stage}`, `emb_pipeline_records_total{outcome}`, `emb_records_in_flight`, `emb_offset_commits_total`, `emb_dead_letters_total{reason}`, `emb_retries_total`, `emb_enrichments_total`, `emb_enrichment_attempts_total`, `emb_embedding_cache_total`, `emb_embedded_texts_total`, `emb_embed_rate_limit_wait_seconds`, `emb_llm_tokens_total`, `emb_http_request_duration_seconds` and `emb_rate_limited_total`. Consumer lag per partition is the broker's view and is best read with the usual Kafka exporter; the pipeline reports the end-to-end lag that matters to a user, from the change to the searchable vector.

## Configuration

Everything is read from the environment; the defaults run the whole service offline.

| Variable | Default | Meaning |
|---|---|---|
| `EMB_HTTP_ADDR`, `EMB_PIPELINE_ADDR` | `:8080`, `:9090` | API listener; pipeline health and metrics listener. |
| `EMB_API_KEYS` | (none) | `key=tenant,...`; required for `serve`. |
| `EMB_OPERATOR_TENANTS` | (none) | Tenants that may see unattributed dead letters. |
| `EMB_CORS_ORIGINS` | (none) | Allowed origins, if the UI is served from another origin. |
| `EMB_SHUTDOWN_TIMEOUT`, `DRAIN_TIMEOUT` | `20s`, `30s` | HTTP shutdown; pipeline drain before the final commit. |
| `LOG_LEVEL`, `LOG_FORMAT` | `info`, `json` | |
| `DATABASE_URL`, `DB_SCHEMA`, `DB_MAX_CONNS`, `DB_AUTO_MIGRATE` | (memory), (public), `10`, `true` | PostgreSQL with pgvector. |
| `HNSW_EF_SEARCH`, `SEARCH_CANDIDATES` | `100`, `60` | Vector search breadth; chunk candidates before grouping by entity. |
| `EMB_SNAPSHOT_FILE` | (none) | Load and save the in-memory index. |
| `REDIS_URL`, `REDIS_KEY_PREFIX`, `REDIS_CA_CERT` | (in process), `emb:`, (none) | |
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_CLIENT_ID`, `KAFKA_TOPIC_PREFIX`, `KAFKA_CONSUMER_GROUP` | (none), `embedpipe`, `emb.`, `emb-indexer` | |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SASL_OAUTH_TOKEN_FILE`, `KAFKA_TLS_CA_FILE` | `PLAINTEXT` | See Kafka design. |
| `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR`, `KAFKA_CREATE_TOPICS`, `KAFKA_PUBLISH_TIMEOUT`, `KAFKA_COMPRESSION` | `6`, `1`, `false`, `10s`, `lz4` | Compression: `none`, `gzip`, `lz4`, `snappy` or `zstd`. |
| `PIPELINE_LANES`, `PIPELINE_STAGE_BUFFER`, `ENRICH_CONCURRENCY` | `4`, `64`, `4` | Parallelism and channel depth (the backpressure point). |
| `EMBED_BATCH_SIZE`, `EMBED_LINGER`, `SINK_BATCH`, `COMMIT_INTERVAL` | `64`, `10ms`, `64`, `1s` | |
| `EMBED_TOKENS_PER_MINUTE`, `EMBED_CACHE_TTL`, `EMBED_CACHE_SIZE` | `1000000`, `24h`, `50000` | Provider budget per process; Redis TTL; in-process LRU entries. |
| `RETRY_MAX_ATTEMPTS`, `RETRY_BASE`, `RETRY_MAX` | `5`, `100ms`, `5s` | |
| `DEDUP_WINDOW`, `CHUNK_MAX_TOKENS`, `CHUNK_OVERLAP_TOKENS`, `STATS_INTERVAL` | `1h`, `120`, `20`, `2s` | |
| `ENRICH_PROVIDER`, `LLM_PROVIDER` | stand-in, or the provider whose key is set | `standin`, `openai` or `anthropic` for enrichment and the answerer. |
| `EMBEDDINGS_PROVIDER`, `EMBEDDING_DIM` | `hashing`, `384` (`1536` for OpenAI) | |
| `OPENAI_API_KEY`, `OPENAI_BASE_URL`, `OPENAI_MODEL`, `OPENAI_EMBED_MODEL` | -, `https://api.openai.com/v1`, `gpt-4o-mini`, `text-embedding-3-small` | |
| `ANTHROPIC_API_KEY`, `ANTHROPIC_BASE_URL`, `ANTHROPIC_MODEL` | -, `https://api.anthropic.com`, `claude-sonnet-5-5` | |
| `HTTP_TIMEOUT` | `60s` | Model calls. |
| `RATE_LIMIT_RPS`, `RATE_LIMIT_BURST` | `10`, `40` | Per tenant. |

## Run on Docker and Kubernetes

### Docker

The `Dockerfile` is a two-stage build: `golang:1.27-alpine` builds a static binary (`CGO_ENABLED=0`, `-trimpath`, version stamped with `-ldflags`), and the runtime image is `gcr.io/distroless/static-debian12:nonroot` with the binary only (migrations and schemas are embedded), running as user 10001, with a `HEALTHCHECK` that runs `embedpipe healthcheck`. The same image runs `serve`, `pipeline`, `migrate`, `topics` and `generate`.

```sh
make docker       # docker build -t realtime-embedding-pipeline:local .
make ui-docker    # the web UI image
```

### docker compose: the whole stack

`docker-compose.yml` runs PostgreSQL with pgvector (`pgvector/pgvector:pg16`), Redis (`redis:7-alpine`), Kafka in KRaft mode (`apache/kafka:3.9.0`), a `kafka-init` job that creates the three topics, a `db-init` job that runs `embedpipe migrate`, the pipeline (metrics on 9090), the API on port 8080, a generator that produces the seed-7 stream at 20 events per second once the pipeline is healthy, and the web UI on port 3000 (read-only, with tmpfs for nginx's rendered config and temp files).

```sh
docker compose up --build
sh examples/curl.sh
docker compose down -v
```

### Kubernetes (kustomize)

`k8s/base` has a ConfigMap (`emb-config`), a ServiceAccount (`automountServiceAccountToken: false`), the API Deployment (`emb-api`: two replicas, an init container that runs `migrate`, startup, readiness and liveness probes, a `preStop` pause so the load balancer drains first, `runAsUser: 10001`, read-only root filesystem, all capabilities dropped), a Service, an HPA (2 to 6 replicas at 70% CPU) and a PodDisruptionBudget; the pipeline Deployment (`emb-pipeline`: two replicas that share the partitions through the consumer group, probes on `:9090`, a 45 second termination grace period for the drain, a metrics Service, a PodDisruptionBudget, and no HPA, since more replicas than partitions would idle); and the web UI (`emb-ui`: Deployment, Service, PodDisruptionBudget and its own ServiceAccount with no cloud identity; nginx as uid 101, read-only root filesystem, `API_UPSTREAM=emb-api:80`). Secrets (`DATABASE_URL`, `REDIS_URL`, Kafka credentials, model keys, `EMB_API_KEYS`) come from a Secret named `emb-secrets` that each overlay provides.

In every cloud overlay the Ingress sends `/v1` to the API and everything else to the web UI; the backend-only patches select `app.kubernetes.io/component!=ui`, so the UI pods get none of them.

| Overlay | What it adds |
|---|---|
| `k8s/overlays/local` (kind) | Namespace with the restricted Pod Security Standard, in-cluster PostgreSQL (pgvector), Redis and single-node Kafka, a topics Job, a generator Job, a generated `emb-secrets` with local-only values, one replica of each. `kind load docker-image realtime-embedding-pipeline:local realtime-embedding-pipeline-ui:local`, then `kubectl apply -k k8s/overlays/local`; `kubectl port-forward svc/emb-ui 3000:80` for the UI. |
| `k8s/overlays/aws` | ECR images, IRSA (`eks.amazonaws.com/role-arn`), ALB Ingress with ACM (health checks on `/readyz` and `/healthz`), External Secrets from AWS Secrets Manager into `emb-secrets` (RDS for PostgreSQL with `sslmode=require`, ElastiCache with `rediss://`, Amazon MSK over TLS with SASL/SCRAM-SHA-512 on 9096; a commented patch switches to TLS-only on 9094), replication factor 3. IAM authentication on 9098 is not implemented. |
| `k8s/overlays/azure` | ACR images, Microsoft Entra Workload ID (`azure.workload.identity/client-id` on the ServiceAccount, `azure.workload.identity/use: "true"` on the backend pods), the application routing ingress, External Secrets from Key Vault (Azure Database for PostgreSQL Flexible Server with `sslmode=require`, Azure Cache for Redis on `rediss://...:6380`, Event Hubs on `:9093` with `SASL_SSL`, `PLAIN` and gzip, user `$ConnectionString`). |
| `k8s/overlays/gcp` | Artifact Registry images, Workload Identity (`iam.gke.io/gcp-service-account`), GCE Ingress with a ManagedCertificate and a BackendConfig per backend, External Secrets from Secret Manager (Cloud SQL over private IP, with a commented Cloud SQL Auth Proxy sidecar patch; Memorystore with `REDIS_CA_CERT`), and Google Managed Service for Apache Kafka on `bootstrap.<cluster>.<region>.managedkafka.<project>.cloud.goog:9092` with `SASL_SSL` and `OAUTHBEARER`: a small native sidecar refreshes a Google access token from the metadata server into a shared in-memory volume, and the pipeline reads it on each connection. |

Placeholders are written as `REPLACE_WITH_...` or `<...>`. The cloud infrastructure these overlays expect (cluster, registry, database, cache, Kafka, identities and the runtime secret) is created by the Terraform in [`../../../infra/terraform/`](../../../infra/terraform/); the overlays use this project's name, `realtime-embedding-pipeline`, as the namespace and ServiceAccount, so that name has to be in the Terraform `projects` list.

```sh
make k8s-render     # kubectl kustomize for base and every overlay
```

## Testing

```sh
make test                                    # go test ./...  (offline: no servers needed)
go test -race -count=1 ./...                 # what CI runs
make lint                                    # gofmt, go vet and staticcheck, with and without the integration tag

# integration tests against real PostgreSQL + pgvector, Redis and Kafka
export DATABASE_URL='postgresql://user:pass@localhost:5432/embedpipe?sslmode=disable'
export REDIS_URL=redis://localhost:6379/12 KAFKA_BOOTSTRAP_SERVERS=localhost:9092
go test -race -tags integration -count=1 ./...
sh scripts/ci-kafka-e2e.sh                   # the end-to-end run over Kafka that CI does

# the web UI (Node 22)
cd frontend && npm ci && npm run lint && npm run format:check && npm run typecheck && npm test && npm run build
```

Counted from the code: **140 offline tests plus 15 subtests**. The `integration` build tag adds **19 tests plus 13 subtests**, for 159 tests and 28 subtests in all; they pass with `-race` against PostgreSQL 16 with pgvector 1.0.0, Redis 7 and Kafka 3.9.0 on localhost. The web UI has **31 Vitest tests in 6 files**, all passing, run in jsdom with the API mocked at the network layer by MSW using payloads recorded from this service.

What they cover:

- **Unit tests**: redaction, chunking (budgets, overlap, offsets), the hashing embedder, the token bucket, the embedding cache, the dedup window, retries and error classification, the enricher (schema validation of model output, fallback, re-redaction) and the answerer (citations checked against the sources given), the OpenAI and Anthropic adapters against `httptest` servers, configuration validation, JSON Schemas, the generator's determinism and labels, the offset tracker (contiguous commits, revokes), the evaluation metrics.
- **Pipeline tests** over the in-memory bus: the full seed-7 stream indexed with the end offsets committed, versions applied in order with duplicates and stale versions skipped, deletes removed from search, PII redacted before indexing, poison records dead-lettered with their headers and shown by the browser, transient embedding errors retried and permanent ones dead-lettered, a store outage that stops the pipeline without committing, idempotent redelivery after a crash, one refused text that does not take its neighbours along, a dead letter sent again, an announcement made up for after an outage of its topic, a dead letter too large for its topic, a misconfigured provider that stops the pipeline, a dedup window whose host vanished, a revoke that drains, commits and resumes, lag measurement, the offset tracker (commits stop at the first unfinished offset; an empty revoke does not wait for other partitions), and the shared store conformance suite against the memory store.
- **API and CLI tests** over a real HTTP server: authentication and tenant selection, search and entities, similar tickets and suggestions, stats and the dead-letter browser, rate limiting with `Retry-After` and CORS, a Redis outage; the CLI's usage errors, generate, replay and search, the evaluation gate, a small bench, and `serve` refusing to start without API keys.
- **Integration tests** (`-tags integration`), each isolated in its own PostgreSQL schema, Redis key prefix, Kafka topics and consumer group, all removed afterwards: the store conformance suite, idempotent migrations and the embedder check on pgvector, full results for a small tenant and a narrow filter, data that PostgreSQL refuses, concurrent writers of different versions of one entity (the newest always wins), the Redis embedding cache, dedup window and rate limit (one bucket shared by two limiter instances), produce, consume, commit and resume and the dead-letter headers on a real broker, records near the broker's size limit with every codec, and the pipeline wired as in production (`app.New`) over Kafka, PostgreSQL and Redis: end to end, a store outage after which the next group member redoes the work, and two members rebalancing without losing records.
- **End to end over Kafka** (`scripts/ci-kafka-e2e.sh`): migrate, create topics, produce the seed-7 stream, run `embedpipe pipeline` until every event is processed, check that exactly the poison records were dead-lettered, stop it with SIGTERM (exit 0), start it again and check that nothing is reprocessed, then evaluate on PostgreSQL with the quality gate. Measured here: 1,152 of 1,152 events processed (1,082 upserted, 15 deleted, 28 duplicates and 25 stale versions skipped, 2 dead-lettered, which were the 2 poison records), 0 records on the second start, and the evaluation scores above; 12.5 seconds in all.

The CI workflow (`.github/workflows/go-realtime-embedding-pipeline.yml`) runs four jobs: tests (gofmt, vet, staticcheck, race tests, build, the smoke run with the quality gate and a short bench), integration (PostgreSQL with pgvector, Redis and Kafka as service containers, the integration tests and the end-to-end script), the web UI (lint, format, typecheck, tests, build) and containers (both images, `docker compose config` and every kustomize overlay).

## Results

Everything below was measured by running the code here, on a shared 4-CPU machine, with the offline stand-ins; the commands are above.

| Measurement | Result |
|---|---|
| Tests | 140 offline tests + 15 subtests; 19 integration tests + 13 subtests; 0 failures |
| Web UI | 31 Vitest tests, 0 failures; production build 390 kB of JavaScript (120 kB gzipped) and 20 kB of CSS |
| Search quality (seed 7, memory and PostgreSQL) | similar tickets hit@1 1.000, P@5 0.997; article suggestions hit@1 0.994, MRR@10 0.9965 (random: 0.057 and 0.036) |
| Steady load, 200 events/s for 2,000 events (`make bench`) | event-to-searchable lag p50 11.6 ms, p95 13.3 ms, p99 13.3 ms, max 15.1 ms |
| Backlog of 5,371 events, 1,000,000 tokens/min budget | 11.5 s, 467 events/s, bound by the embedding budget (batch embed p95 662 ms waiting on the token bucket) |
| Backlog of 5,371 events, budget lifted (`--embed-tpm 100000000 --rate 0`) | 0.35 s, 15,353 events/s; another run gave 0.77 s, 6,993 events/s (shared machine) |
| Offered 1,000 events/s for 5,000 events, 1,000,000 tokens/min | sustained 462 events/s, lag p50 2.7 s, p95 6.2 s, all 5,000 events processed, none dropped |
| Kafka to PostgreSQL end to end (seed 7) | 1,152 of 1,152 events, 2 dead letters for 2 poison records, 0 reprocessed after a restart |

The bench stream of 2,000 tickets has 5,371 events, including 94 duplicates, 103 stale versions and 15 poison records; the backlog's lag percentiles (p50 6.2 s) measure queueing behind the budget, since every event was offered at once. p95 and p99 often coincide because the histograms are log-bucketed so that they can be merged across instances. Latencies with a real model are dominated by the model and were not measured.

## Limitations and next steps

- The default embedder, enricher and answerer are stand-ins. The hashing embedder is lexical and the synthetic tickets share template phrasing, which makes the evaluation favourable; the rule-based sentiment is crude (a billing complaint that opens with thanks is labelled positive). Real model quality, latency and cost were not measured; `emb_llm_tokens_total` and `emb_stage_duration_seconds{stage="enrich"}` are the metrics to watch when a model is switched on.
- An embedding provider outage dead-letters records after the retries are spent rather than pausing consumption behind a circuit breaker; a breaker, and a tool to redrive the dead-letter topic, are the next steps. Until then, a dead-lettered event can be sent again as it is.
- Delivery is at least once with an idempotent sink, not Kafka exactly-once transactions; `emb.index.updated` may be published twice for one version after a crash.
- Amazon MSK IAM authentication (port 9098) is not implemented; the AWS overlay uses SASL/SCRAM. The GCP OAUTHBEARER token sidecar and every cloud overlay were rendered with `kubectl kustomize` but never applied to a real cluster.
- Changing the embedding model or dimension needs a re-index into a fresh database; there is no online migration between embedders.
- `emb.index.updated` has no consumer in this project; it is there for downstream systems.

## Project structure

```text
cmd/embedpipe/          CLI: serve, pipeline, generate, replay, search, migrate, topics, bench, eval, healthcheck
internal/
  api/                  HTTP API: auth, rate limit, routes, errors, request ids
  app/                  wiring (app.New), the in-process demo, replay and bench
  pipeline/             the stages, lanes, backpressure, retries, DLT and the offset tracker
  stream/               Kafka (franz-go) and an in-memory bus behind one interface; topics; headers
  enrich/ llm/          enrichment with guardrails; OpenAI and Anthropic chat adapters and the stand-in
  embed/ embcache/      hashing and OpenAI embedders; the Redis and LRU embedding cache
  chunk/ textproc/      chunking; tokens and PII redaction
  dedup/ bucket/        dedup window; token bucket for the provider budget
  store/                memstore, pgstore (pgx + pgvector) and the shared conformance suite
  query/                search, similar tickets, suggestions and the cited answerer
  ratelimit/            per-tenant Lua token bucket in Redis, in-process fallback
  stats/ metrics/       mergeable histograms, per-instance statistics in Redis; Prometheus metrics
  synth/ eval/          the deterministic generator and its labels; the evaluation
  config/ domain/ schema/ migrate/ retry/ httpx/ testenv/
migrations/             SQL, embedded in the binary
schemas/                JSON Schemas of every payload, embedded
frontend/               the web UI (Vite, React, TypeScript), its Dockerfile and nginx config
k8s/                    kustomize base and overlays: local, aws, azure, gcp
scripts/ci-kafka-e2e.sh end-to-end run over Kafka used by CI
examples/               a change event, request bodies and a curl walkthrough
docs/architecture.png   the diagram (source: docs/diagrams/realtime-embedding-pipeline_diagram.py at the repository root)
```

## Built with AI assistance

Every command and number in this README (test counts aside) was produced by running the code in this repository locally on the synthetic data: the offline and integration tests, the end-to-end run over Kafka, the benchmarks, the evaluation in memory and on PostgreSQL, the HTTP walkthrough and the web UI's lint, tests and build, against a local PostgreSQL 16 with pgvector 0.6.0 and later 1.0.0, Redis 7 and Apache Kafka 3.9.0. Both images were built and started. Not run here: the whole docker compose stack and any Kubernetes deployment (the compose file was checked with `docker compose config` and every kustomize overlay was rendered with `kubectl kustomize`), and any real OpenAI or Anthropic API call.

## License

MIT, see [LICENSE](LICENSE).
