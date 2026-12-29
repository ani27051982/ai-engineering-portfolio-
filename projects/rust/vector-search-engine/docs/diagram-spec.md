# Architecture diagram specification

This file describes `docs/architecture.png`, which is drawn separately from this spec (by
`docs/diagrams/vector-search-engine_diagram.py` at the root of the repository). The layout is six
horizontal bands, read top to bottom. Each band holds at most five boxes. Each box has a bold name
and two to four short lines. Arrows carry the label given in the arrow list; some that the footer of
the picture puts into words are not drawn.

Colours: clients and entry points in grey, the in-memory index in blue, stores in green, the
query and answer path in orange, Kafka in purple, Redis and the checks that can refuse in red.
Rounded rectangles for everything, with a double border for each Kafka topic. A key at the bottom
explains the colours and the lines.

## Band 0: Web UI

| Box | Lines |
|-----|-------|
| Vector Console | React 19, Vite, TanStack Query: overview,<br>collections, index stats and upserts,<br>search playground, ask with citations |
| nginx (UI container) | serves the build with SPA fallback and a strict CSP<br>proxies /api/ to the API (API_UPSTREAM) with buffering off |
| Not in the UI | vse bench and vse eval are CLI commands that write JSON |

## Band 1: Clients and entry points

| Box | Lines |
|-----|-------|
| HTTP API (axum 0.8) | /v1/collections CRUD, documents, vectors<br>search, ask, ask/stream (SSE)<br>/healthz, /readyz, /metrics |
| Auth and rate limit | API keys kept as SHA-256 digests<br>token bucket per key (Redis Lua)<br>local bucket when Redis is down |
| CLI `vse` | serve, migrate, ingest, ask<br>search, eval, bench |
| Model adapters (reqwest) | OpenAI embeddings and chat<br>Anthropic messages<br>offline stand-ins: hashing, extractive |

## Band 2: Engine (one per replica)

| Box | Lines |
|-----|-------|
| Write path | per-collection lock<br>chunk, hash, skip unchanged<br>store first, then index |
| HNSW index | own implementation, M / ef_construction / ef_search<br>cosine, dot, L2; neighbour heuristic<br>RwLock reads, tombstones, rebuild |
| Filtered search | selectivity estimate from a sample<br>widened ef, cost-based scan fallback |
| Snapshots | versioned binary format, CRC32 checksum<br>loaded when version and content match<br>otherwise rebuilt from chunks |
| Brute-force baseline | exact top-k for recall tests<br>eval and bench ground truth |

## Band 3: Stores and caches

| Box | Lines |
|-----|-------|
| PostgreSQL + pgvector | collections, documents, chunks (vector column)<br>index_snapshots, schema_migrations<br>version bumped in the write transaction |
| In-memory store | used when DATABASE_URL is unset<br>same Store trait, same rules |
| Redis (DB 9, prefix `vse:`) | search and ask results<br>key includes the collection version<br>token buckets for the rate limit |

## Band 4: Query and answer path

| Box | Lines |
|-----|-------|
| Search | embed text or take a vector<br>k, filter, ef; result cache |
| Retrieve for ask | top answer_k chunks<br>numbered sources [1]..[n] |
| Generate | extractive stand-in, OpenAI or Anthropic<br>prompt asks for [n] after each sentence |
| Citation check | drop sentences with no or invalid [n]<br>support = idf-weighted share of question terms<br>in the best retrieved passage<br>refuse below MIN_SUPPORT 0.5 |
| SSE stream | retrieval, then checked sentences, then done |

## Band 5: Kafka

| Box | Lines |
|-----|-------|
| `vse.vectors.upsert` | key = collection/id, 3 partitions<br>JSON Schema v1, text or vector |
| Ingest consumer (group `vse-ingest`) | manual commit after the store write<br>waits out outages of the store and the models |
| `vse.vectors.upsert.dlt` | 1 partition<br>headers: reason, error type and message,<br>attempts, original topic/partition/offset |
| `vse.collection.changed` | key = collection, 3 partitions<br>idempotent producer, acks=all |
| Replica sync (group per instance) | skip own events and old versions<br>reload changed docs, else compare with the store |

## Arrows

- Vector Console -> nginx: "/api"
- nginx -> HTTP API: "HTTP"
- HTTP API -> Auth and rate limit: "every /v1 request"
- Auth and rate limit -> Redis: "EVALSHA token bucket"
- HTTP API -> Search: "POST search"
- HTTP API -> Retrieve for ask: "POST ask, ask/stream"
- HTTP API -> Write path: "POST documents, vectors, delete"
- CLI `vse` -> Write path: "ingest --via direct"
- CLI `vse` -> `vse.vectors.upsert`: "ingest --via kafka"
- Write path -> Model adapters: "embed chunks"
- Write path -> PostgreSQL + pgvector: "one transaction, version + 1"
- Write path -> HNSW index: "apply after commit"
- Write path -> `vse.collection.changed`: "one event per batch"
- Snapshots -> PostgreSQL + pgvector: "save every 60 s and at shutdown"
- PostgreSQL + pgvector -> Snapshots: "load at start"
- Search -> Redis: "cache lookup (collection version in key)"
- Search -> HNSW index: "k, ef, filter"
- HNSW index -> Filtered search: "filter given"
- Retrieve for ask -> Generate -> Citation check -> SSE stream: "sources", "draft", "checked answer"
- Generate -> Model adapters: "chat / messages"
- `vse.vectors.upsert` -> Ingest consumer: "consume"
- Ingest consumer -> Write path: "apply"
- Ingest consumer -> `vse.vectors.upsert.dlt`: "poison or retries exhausted"
- `vse.collection.changed` -> Replica sync: "other replicas"
- Replica sync -> HNSW index: "reload documents"

## Footer

Measured on this machine (Intel Xeon 2.30 GHz, nproc=4), 50,000 synthetic 128-dim vectors, M=16,
ef_construction=200: recall@10 0.976 at ef_search=64 with p50 99 us; exact scan p50 1,078 us.
