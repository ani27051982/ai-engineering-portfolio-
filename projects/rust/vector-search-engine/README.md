# Vector Search Engine: Hand-written HNSW, Collections API and Cited RAG Answers in Rust

[![rust / vector-search-engine](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/rust-vector-search-engine.yml/badge.svg?branch=main)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/rust-vector-search-engine.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/rust-vector-search-engine.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/rust-vector-search-engine.yml)
![Rust](https://img.shields.io/badge/Rust-2024%20Edition-000000?logo=rust&logoColor=white)
![HNSW](https://img.shields.io/badge/HNSW-Hand--written-8B5CF6)
![Axum](https://img.shields.io/badge/Axum-Tokio-000000?logo=rust&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-rdkafka-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-pgvector-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Cache-DC382D?logo=redis&logoColor=white)
![React](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)
![Tests](https://img.shields.io/badge/Tests-cargo%20test-000000?logo=rust&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Manifests-326CE5?logo=kubernetes&logoColor=white)

A vector database and retrieval augmented generation (RAG) service written in Rust, with its own HNSW index rather than a vector search crate. The index implements the Malkov and Yashunin graph with the parameters `M`, `ef_construction` and `ef_search`, cosine, dot product and L2 metrics, the paper's neighbour selection heuristic, tombstone deletes with a rebuild once they pile up, and filtered search that estimates a filter's selectivity, widens the beam and switches to an exact scan when that is cheaper. Indexes are saved as versioned binary snapshots with a CRC-32 checksum. A brute-force index serves as the ground truth: a unit test holds HNSW to recall@10 >= 0.95 against it, and the benchmark and evaluation commands report recall, latency and throughput side by side.

Around the index sits an HTTP service (axum 0.8, tokio): collections are created, listed and deleted, and take either raw vectors or text documents that are chunked and embedded on write. Search takes a vector or text with `k`, a metadata filter and `ef`. `POST /v1/collections/{name}/ask` retrieves numbered sources, asks a model for an answer that cites them as `[n]`, keeps only the sentences whose citations point at a retrieved source, and refuses when the retrieved text does not support the question; `/ask/stream` sends the same answer as server-sent events. Requests need an API key and are rate limited per key. The model adapters call OpenAI (embeddings and chat) and Anthropic (messages) with reqwest; deterministic offline stand-ins (a hashing embedder and an extractive answerer) are the defaults, so everything in this README runs without an API key.

PostgreSQL with pgvector is the system of record: collections, documents and chunks (with a `vector` column) and the newest index snapshot per collection, behind numbered migrations. Each service replica holds the HNSW indexes in memory, loads them from the snapshot at start (or rebuilds them from the chunks when the snapshot is stale) and learns about other replicas' writes from Kafka. With no `DATABASE_URL` everything runs in memory. Kafka carries an ingestion topic with a consumer that commits after the write, waits while the store or the model provider is away and dead-letters bad records with error headers, and a change-event topic written by an idempotent producer. Redis caches search and ask results under the collection's version and holds a Lua token bucket per API key. The `vse` command line serves, migrates, ingests a 31-document corpus about a fictional cloud provider, asks, evaluates retrieval and citations, and benchmarks the index. A Dockerfile, a compose file for the whole stack and kustomize manifests (kind plus AWS, Azure and GCP overlays) are included.

Vector Console (`frontend/`, React and TypeScript) is the web UI: it lists, creates and drops collections, shows each index's size, tombstones and HNSW parameters, adds documents or vectors, runs searches by text or vector with `k`, `ef` and a metadata filter, showing scores, distances and the server's search statistics, and streams cited answers from `/ask/stream`. See [Web UI](#web-ui).

## Architecture

![Architecture: web UI, API and CLI, per-replica engine with the HNSW index, Postgres, Redis, the answer path and Kafka](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    UI["Vector Console (React, nginx)<br/>collections, search playground,<br/>ask with citations"] -->|"HTTPS /api: JSON + SSE"| API
    subgraph ENTRY["Entry points"]
        API["HTTP API (axum)<br/>/v1/collections ..., search, ask, ask/stream<br/>/healthz /readyz /metrics"]
        CLI["vse CLI<br/>serve migrate ingest ask<br/>search eval bench"]
    end
    API --> AUTH["API key (SHA-256 digest)<br/>token bucket per key"]
    AUTH -.->|"EVALSHA"| RD[("Redis DB 9, prefix vse:<br/>results keyed by version,<br/>token buckets")]

    subgraph ENGINE["Engine (one per replica)"]
        W["write path<br/>per-collection lock,<br/>chunk, hash, skip unchanged"]
        IDX["HNSW index (RwLock)<br/>M, ef_construction, ef_search<br/>cosine, dot, L2; tombstones"]
        FLT["filtered search<br/>selectivity sample, widened ef,<br/>cost-based exact scan"]
        BF["brute-force index<br/>ground truth"]
        SNAP["snapshots<br/>versioned, CRC-32"]
    end
    API --> W
    CLI --> W
    CLI -->|"bench"| BF
    W -->|"embed"| MOD["model adapters (reqwest)<br/>OpenAI, Anthropic,<br/>hashing + extractive stand-ins"]
    W -->|"1. one transaction, version + 1"| PG[("PostgreSQL + pgvector<br/>collections, documents,<br/>chunks(vector), index_snapshots")]
    W -->|"2. apply"| IDX
    IDX --> FLT
    SNAP <-->|"save every 60 s, load at start"| PG

    subgraph ASK["Answer path"]
        RET["retrieve top answer_k<br/>numbered sources"] --> GEN["generate<br/>[n] after each sentence"]
        GEN --> CHK["citation check<br/>drop invalid sentences,<br/>support gate, refusal"]
        CHK --> SSE["JSON or SSE:<br/>retrieval, sentence..., done"]
    end
    API -->|"search, ask"| RD
    API --> RET
    RET --> IDX
    GEN --> MOD

    subgraph KAF["Kafka"]
        T1[["vse.vectors.upsert<br/>key collection/id, 3 partitions"]] --> C1["ingest consumer<br/>group vse-ingest<br/>commit after write"]
        C1 -->|"poison or retries exhausted"| DLT[["vse.vectors.upsert.dlt<br/>error headers"]]
        T2[["vse.collection.changed<br/>key collection"]] --> C2["replica sync<br/>group per instance"]
    end
    CLI -->|"ingest --via kafka"| T1
    C1 --> W
    W -->|"3. one event per batch,<br/>idempotent producer"| T2
    C2 -->|"reload changed documents"| IDX
```

</details>

The write order is the core of the design. A write takes the collection's lock in this process, then commits the documents and chunks to Postgres in one transaction that also increments the collection's `version` (`SELECT ... FOR UPDATE`), then applies the change to the in-memory index, then publishes one `collection.changed` event for the batch. Postgres decides the order of writes; the index and every cache follow its version. A replica that sees an event for `version = local + 1` reloads just the named documents from Postgres. When versions were skipped, whether by a lost event, by a write of its own that came after another replica's, or by a request that was cut off after its commit, it compares the content hash of every document with the store's and takes over what differs. A background check every 30 seconds compares every collection's id and version with the store, so a lost event delays a replica but does not leave it wrong.

## Quick start

Requirements: Rust 1.85 or newer to build (edition 2024); the tests need a newer one, CI uses the current stable. librdkafka is built from source by the `rdkafka` crate, which needs `cmake`, a C++ compiler and `perl`.

```bash
make build                     # cargo build --release; target dir defaults to ~/cargo-target/vse
make ask                       # in memory: loads the bundled corpus, answers one question
make run                       # serves http://127.0.0.1:8080 in memory mode, no key required (one that is sent is ignored)
sh examples/requests.sh        # in another shell: collections, documents, search, ask, SSE, vectors
make ui-install && make ui-dev # Vector Console on http://localhost:5173, /api proxied to :8080
```

```text
$ vse ask "How long are automatic snapshots kept?"
Automatic snapshots are kept for 35 days [1].

[1] Volume snapshots (volume-snapshots#0): Larkspur takes an automatic snapshot of every block volume
at 02:00 UTC each night. Automatic snapshots are kept for 35 days. Manual snapshots are kept until
they are deleted.

support=1.000 min_support=0.50 generator=extractive-stand-in

$ vse ask "What is the carbon footprint of a c4 instance?"
I cannot answer that from the documents in this collection.

(refused: support 0.098 is below min_support 0.50)
```

To use real models, set `EMBEDDINGS_PROVIDER=openai` and/or `LLM_PROVIDER=openai|anthropic` with `OPENAI_API_KEY` or `ANTHROPIC_API_KEY`. Model names are configurable (`OPENAI_MODEL` defaults to `gpt-4o-mini`, `OPENAI_EMBED_MODEL` to `text-embedding-3-small`, `ANTHROPIC_MODEL` to `claude-sonnet-5-5`). A collection records the embedder it was built with and refuses text documents and text queries from a different one.

## API

Every `/v1` route requires `Authorization: Bearer <key>` or `X-API-Key: <key>` unless `VSE_ALLOW_ANONYMOUS=true`; when keys are set as well, a wrong key is still refused. Errors are JSON: `{"error": {"code": "...", "message": "..."}}`.

| Method and path | Body or effect |
|---|---|
| `POST /v1/collections` | `{"name", "dimension"?, "metric"?: "cosine"\|"dot"\|"l2", "m"?, "ef_construction"?, "ef_search"?}`; without `dimension` the collection takes text and uses the configured embedder, with one it takes vectors only |
| `GET /v1/collections`, `GET /v1/collections/{name}` | name, dimension, metric, HNSW parameters, version, documents, vectors, tombstones, memory |
| `DELETE /v1/collections/{name}` | drops the collection, its rows and snapshot |
| `POST /v1/collections/{name}/documents` | `{"documents": [{"id", "text", "title"?, "metadata"?}]}`: chunk, embed, upsert; unchanged documents are skipped by content hash |
| `POST /v1/collections/{name}/vectors` | `{"vectors": [{"id", "vector", "metadata"?, "text"?, "title"?}]}`; vectors so long that `dot` or `l2` distances overflow are refused |
| `DELETE /v1/collections/{name}/documents/{id}`, `POST .../delete` | delete one, or `{"ids": [...]}` |
| `POST /v1/collections/{name}/search` | `{"vector"? \| "text"?, "k"?, "ef"?, "filter"?, "include_text"?}`; returns hits and stats (strategy, ef, distance computations, selectivity) |
| `POST /v1/collections/{name}/ask` | `{"question", "k"?, "filter"?, "min_support"?, "ef"?}`; returns the answer, `refused`, `support`, citations and sources |
| `POST /v1/collections/{name}/ask/stream` | the same as `text/event-stream`: `retrieval`, one `sentence` per checked sentence, `done` |
| `POST /v1/collections/{name}/snapshot`, `.../compact` | save a snapshot now; rebuild the graph without tombstones (goes on when the request times out) |
| `GET /healthz`, `/readyz`, `/metrics` | liveness; readiness (store reachable; Redis reported, not required); Prometheus text |

Filters are JSON over document metadata: `{"eq": {"key": "team", "value": "storage"}}`, `in`, `range` (`gte`, `gt`, `lte`, `lt`), `exists`, `and`, `or`, `not`, at most 8 levels and 64 clauses. A request carries up to 1,000 documents (1 MB of text each) or 10,000 vectors and at most `MAX_BODY_BYTES`; text, titles and metadata must not contain NUL (`\u0000`), which Postgres cannot store. Responses to rate-limited requests are `429` with `Retry-After`; every authorised response carries `X-RateLimit-Remaining`.

## CLI

```text
vse serve                      the HTTP service (plus the Kafka consumers when KAFKA_BROKERS is set)
vse migrate                    apply the numbered SQL migrations (DATABASE_URL, DB_SCHEMA)
vse ingest [--via direct|http|kafka] [--dir DIR] [--collection larkspur]
vse ask "question" [--url URL --api-key KEY] [--json]
vse search "text" [--k 10] [--ef 64]
vse eval [--k 5] [--json FILE]  retrieval recall@k and MRR for HNSW, exact and pgvector; citation checks
vse bench [--quick] [--n --dim --queries --k --m --ef-construction --ef 10,32,64 --threads --metric
          --clusters --spread] [--pgvector] [--json FILE]
```

`ask`, `search` and `eval` work against the configured store; in memory mode they load the bundled corpus first. `make criterion` runs the criterion benchmarks in `benches/hnsw.rs`.

## Web UI

Vector Console (`frontend/`) is a separate deployable that uses only the HTTP API above. It is Vite, React 19 and TypeScript (strict), React Router, TanStack Query for server state and Tailwind CSS v4, with no component kit.

| Screen | What it does |
|---|---|
| Overview | `/readyz` (store kind and health, Redis, change events, collections loaded) and totals over all collections: vectors, documents, index memory, tombstones. A banner says when collections use the hashing stand-in embedder. |
| Collections | Every collection with its content (text with the embedder's dimension, or raw vectors), metric, vectors, tombstones (flagged above 20%), memory and version; a form to create one for text or raw vectors with a metric and optional `M`, `ef_construction` and `ef_search`. |
| Collection | Index statistics (vectors, documents, tombstone share of graph nodes, memory, version) and parameters (dimension, metric, `M`, `ef_construction`, `ef_search`, max level, seed, embedder); Snapshot, Compact and Delete (with confirmation); a form that upserts a text document or a vector with JSON metadata (the vector's length is checked against the dimension first) or deletes an id. |
| Search | Text or vector queries with `k`, `ef`, a metadata filter (a row builder for `=`, `!=`, `in`, `>=`, `<=`, `exists` combined with AND, or the raw JSON expression) and whether to return chunk text. Each hit shows its score, distance, id, chunk, heading and metadata; the statistics show the strategy the engine chose (`hnsw` or `brute_force`), `ef`, distance computations, the filter's estimated selectivity, the index time on the server, the round trip measured in the browser, and cache hit or miss. |
| Ask (RAG) | `POST .../ask/stream` read with `fetch`: the `retrieval` event fills the retrieved chunks, `sentence` events add each sentence that passed the citation check, `done` adds support against `min_support`, refused with the reason, dropped sentences, cache hit or miss and the generator, and marks the cited chunks. `k`, `min_support` and a filter are per question; Stop aborts the request. |
| Settings | The API key, kept in `sessionStorage` for the tab and sent as `X-API-Key`; never stored in the build. With `VSE_ALLOW_ANONYMOUS=true` (as in `make run`) no key is needed. |

The engine's benchmark (`vse bench`) and evaluation (`vse eval`) are CLI commands that write JSON files; they are not exposed over HTTP, so the console does not show them. The tables under [Results](#results) are their output.

EventSource cannot send a POST body or headers, so the stream is read with `fetch` and a small incremental SSE parser (`src/api/sse.ts`, unit tested with frames split mid-line and multi-byte characters split across chunks). Every screen has loading, empty and error states; when the API is down or refuses a request, the UI shows the API's own message.

In the container, `nginxinc/nginx-unprivileged` serves the build on port 8080 as uid 101 with a strict Content-Security-Policy and other security headers, gzip, long-lived caching for hashed assets, the single-page-app fallback, and a reverse proxy from `/api/` to `API_UPSTREAM` (all but `/metrics`) with response buffering off so streamed sentences are not held back. `docker compose up --build` serves it on http://localhost:3001. No screenshots are included: there was no browser on the machine this was built on.

## Design decisions

### The index

- **Graph construction.** Each node draws its top layer from `floor(-ln(U) / ln(M))` with a seeded SplitMix64 generator, so a build is reproducible from the seed and the insert order. Layer 0 allows `2M` links, higher layers `M`. Neighbours are chosen with the paper's heuristic (a candidate is kept only if it is closer to the new node than to every neighbour already kept), and pruned candidates fill the remaining slots. When a neighbour's link list overflows, it is shrunk with the same heuristic; a new node that would drop out takes the place of the nearest tombstone in the list, if there is one, because otherwise the old versions of a document that is updated often would fill the lists around it. A copy of a node does not count against the candidates behind it, so that up to `ef_construction` identical vectors (boilerplate texts) stay linked to the rest of the graph.
- **Metrics.** Cosine normalises vectors on insert and query and uses the dot product; dot uses the negated dot product as the distance; L2 uses the squared distance internally and reports the distance. Scores are "higher is better" for every metric.
- **Concurrency.** The index is not internally synchronised. The engine keeps one `parking_lot::RwLock` per collection: searches share the read lock, writes take the write lock only for the in-memory apply (embedding and the Postgres write happen before it).
- **Deletes and rebuilds.** A delete marks a tombstone. The node keeps routing searches but never appears in results, and new nodes link to it only when they can reach nothing else. When the last live node goes, the next insert starts an empty graph. When tombstones reach 25 percent of the nodes (and at least 64), after a write here or on another replica, the engine rebuilds the graph from the live nodes under a read lock and swaps it in. Searches go on meanwhile, writes to the collection wait. The request that set the rebuild off waits 2 seconds for it and then answers; the rebuild goes on without it.
- **Filtered search.** The selectivity of a filter is estimated on a sample of 512 nodes. `ef` is widened by the inverse of the expected share of matching live nodes (up to 2,048). The index scans the matching vectors exactly when fewer than 512 are expected to match, or when the widened graph search (about `ef * M` distances) would cost more than the scan. The benchmark below shows why: at 1 percent selectivity the forced graph search was 8 times slower than the scan. A graph search that finds fewer than `k` vectors, because the filter matched less than estimated or a node lost its last link, is answered by the scan as well.
- **Snapshots.** A binary format with a magic number, a format version, a SHA-256 digest of the documents behind the graph (ids, content hashes, chunk counts), the parameters and the generator state (so inserts after a load draw the same layers), every node's id, tombstone flag, vector, metadata and links, and a CRC-32 over everything before it. Loading checks the checksum, every length and the graph's invariants. The engine loads a snapshot only when its version equals the collection's version and its ids and digest match the stored documents; otherwise it rebuilds and saves a fresh one. Snapshots of format 1, which could hold missing or outdated vectors, are always rebuilt: the first start after the update takes about as long as building the graphs does (see [Results](#results)).

### Writes and replicas

- Writes are serialised per collection inside a process and by `SELECT ... FOR UPDATE` on the collection row across processes. Whether a document is unchanged is decided by the store, under that row lock, because a replica's memory can be behind. A batch that changes nothing (all documents unchanged, deletes of unknown ids) does not increment the version, so it does not invalidate caches or wake replicas.
- A write carries the id of the collection it was checked against, so it cannot land in a new collection that has taken the name of a deleted one. A collection that another replica has just created is looked up in the store when a request or a Kafka record names it; requests that arrive while it is being loaded share that load.
- A write that has waited 60 seconds for a collection that is being loaded, rebuilt or caught up is answered with `503` and the code `busy`; a Kafka record waits as in an outage.
- Change events carry the collection, the kind of change, the document ids and the new version. One event is published per batch, so a batch that both upserts and deletes cannot be applied halfway by a replica.
- A snapshot of every changed collection is saved every 60 seconds and at shutdown, so a restart usually loads instead of rebuilding.

### Answers

- The prompt numbers the retrieved chunks and asks for `[n]` after every sentence, or the fixed refusal text. The reply is never trusted: it is split into sentences, every `[n]` is checked against the sources, and sentences with no citation or an invalid one are dropped. If nothing is left, the answer becomes a refusal. The evaluation reports the share of generated sentences kept.
- Before generation, a support gate scores how well the best retrieved passage covers the question: the idf-weighted share of distinct question terms it contains, leaving out question-form words ("how long", "how many"). Terms that never occur in the collection carry the largest weight, so a question about something absent scores low even when its common words match. Below `MIN_SUPPORT` (0.5) the service refuses without calling the model.
- The SSE variant generates and checks the whole answer before streaming it sentence by sentence, so a client never shows a sentence that is later withdrawn.
- The Anthropic adapter sends no sampling parameters, reads `stop_reason == "refusal"` as a refusal, and treats empty content as an error. Current models think before they answer and `max_tokens` covers both, so the adapter asks for `ANSWER_MAX_TOKENS` plus 8,000. Provider errors are classified as retryable (429, 5xx, timeouts) or not; a failed generation is never cached.

### Caching and limits (Redis)

- Search and ask results are cached under `vse:{search|ask}:{collection}:v{version}:{collection id and creation time}:{sha256 of the request}` with a TTL (300 s by default). A write increments the version, and a collection created again under an old name has another id, so stale entries are never read and expire on their own; nothing needs to be deleted. `/ask` and `/ask/stream` share their entries.
- The rate limit is a token bucket in a Lua script (`EVALSHA`, atomic per key, refill computed from the Redis server time). When Redis is unreachable, each process falls back to a local bucket with the same settings. The service also starts without Redis and connects in the background. An outage is reported by `/readyz` without failing it. Refused connections cost nothing noticeable; a Redis that hangs costs up to 500 ms per call, so up to 1.5 s for a search (limit, cache read, cache write).

## Kafka design

| Topic | Key | Partitions | Producer | Consumer |
|---|---|---|---|---|
| `vse.vectors.upsert` | `<collection>/<id>` | 3 | any client (`vse ingest --via kafka`, `examples/kafka-produce.sh`) | `vse-ingest` group, one consumer per replica |
| `vse.vectors.upsert.dlt` | original key | 1 | the ingest consumer | operators (no consumer in this project) |
| `vse.collection.changed` | collection name | 3 | the engine after every committed write (idempotent, `acks=all`, lz4 unless `KAFKA_EXTRA_PROPERTIES` says otherwise) | `vse-sync-<instance>` group per replica, newest offsets only |

- **Schemas.** Messages are JSON, validated against `schemas/vectors.upsert.v1.json` (an upsert carries `text` or `vector`, never both; a delete carries neither) and `schemas/collection.changed.v1.json`. The record key must equal `<collection>/<id>` of the payload, so all writes to one document land in one partition and stay in order.
- **Commit after write.** Auto commit is off. The consumer commits a record's offset only after the write is in Postgres (or after the record is on the dead-letter topic). A crash between the two redelivers the record, and the content hash turns the repeat into a no-op.
- **Outages.** Each record gets 5 attempts with waits of 0.2, 0.4, 0.8 and 1.6 s. When they fail because Postgres or the model provider is away, refuses the login or limits the rate, nothing is wrong with the record: the consumer goes back to its offset and tries again after a wait of at most 5 s, for as long as it takes, while it keeps polling and stays in its group. `vse_ingest_records_total{outcome="waiting"}` counts these rounds. When the provider refuses only this record (429, or 401 to 404 and 408) and answers a trial call, the text may simply be above its limit; after 100 such rounds, 5 to 15 minutes, the record is dead-lettered.
- **Dead letters.** A record that is not JSON, fails the schema or has a mismatched key (`poison`), one the engine or the database rejects (`rejected`, for example a wrong dimension or an unknown collection) and one that keeps failing while the store and the provider answer (`retries_exhausted`) goes to the dead-letter topic with its original key, value and headers plus `dlt-reason`, `dlt-error-type`, `dlt-error-message` (up to 1,000 bytes), `dlt-attempts`, `dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset`, `dlt-consumer-group` and `dlt-failed-at`. A record too large for the dead-letter topic with these headers goes there without its own headers and with the first 100,000 bytes of its value; `dlt-payload-cut-from-bytes` tells its size, and the original offset where to find it. If the dead-letter write itself fails, the offset is not committed and the record is tried again.
- **Restarts.** A consumer that ends with an error is started again after 1 to 30 s (`vse_consumer_restarts_total`). The service starts while Kafka is away and creates the topics once it answers.
- **Topics** that do not exist are created through the admin API at start (`KAFKA_CREATE_TOPICS=true`, the default), and the consumers start after the first attempt; compose and the kind overlay create them with a job instead.
- **Security.** `KAFKA_SECURITY_PROTOCOL` (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL), `KAFKA_SASL_MECHANISM` (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER), `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CA_LOCATION` (the system store is probed when unset) and `KAFKA_EXTRA_PROPERTIES` for any other librdkafka property. Invalid combinations fail at start.

## Data model

```text
collections      id, name (unique, [a-z0-9][a-z0-9_-]{0,62}), dimension, metric, hnsw_m,
                 hnsw_ef_construction, hnsw_ef_search, hnsw_seed, embedder, version, timestamps
documents        (collection_id, doc_id) primary key, title, body, metadata jsonb (GIN index),
                 content_sha256, timestamps
chunks           (collection_id, doc_id, chunk_index) primary key, heading, text,
                 embedding vector (no type modifier, so collections of any dimension share it)
index_snapshots  collection_id primary key, version, format_version, node_count, live_count,
                 size_bytes, data bytea
schema_migrations version, name, checksum (SHA-256 of the file), applied_at
```

Migrations live in `migrations/` as numbered SQL files compiled into the binary. `vse migrate` (or `MIGRATE_ON_START=true`) applies the missing ones in one transaction each under an advisory lock, creates `DB_SCHEMA` first when it is set, and refuses to start if an applied file has changed. The `vector` extension is created in `public` so that every schema sees the type. A bare vector is stored as a document with one chunk; a text document is split into chunks of up to 120 words on sentence boundaries, with one sentence of overlap where it fits (a single longer sentence is a chunk of its own). Line breaks inside a paragraph only wrap it; blank lines, list items and table rows end a sentence.

## Results

All numbers below come from local runs of the code in this repository on 2026-12-16, on a shared machine with an Intel Xeon @ 2.30 GHz, `nproc` = 4 and 15 GiB of RAM. Other workloads ran on the machine at the same time, so latencies and especially the 4-thread throughput varied between runs (index build time was 13.3 s, 14.4 s and 17.7 s in three runs of the same configuration); the tables show one complete run.

### Recall and latency against ef_search

`vse bench --pgvector --json results/bench-pg.json`: 50,000 synthetic vectors of dimension 128 in 64 Gaussian clusters, 1,000 held-out queries, cosine, k = 10, M = 16, ef_construction = 200. Recall is measured against the exact brute-force result.

| ef_search | recall@10 | p50 (us) | p99 (us) | QPS, 1 thread | QPS, 4 threads | distances per query |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 0.648 | 30 | 87 | 29,744 | 49,614 | 318 |
| 16 | 0.771 | 39 | 100 | 22,588 | 30,451 | 419 |
| 32 | 0.911 | 69 | 140 | 12,651 | 27,852 | 626 |
| 64 | 0.976 | 99 | 185 | 9,304 | 17,445 | 915 |
| 128 | 0.990 | 167 | 289 | 5,473 | 15,408 | 1,319 |
| 256 | 0.995 | 290 | 458 | 3,382 | 7,746 | 2,077 |

| Measure | Value |
|---|---|
| Build time, 50,000 inserts | 17.7 s (2,820 inserts per second, one thread) |
| Index memory | 48.6 MiB: 1,019 bytes per vector, of which 512 bytes are the vector itself |
| Exact brute force, same queries | p50 1,078 us, 916 QPS on one thread |
| pgvector exact search (sequential scan, `ORDER BY embedding <=> $1 LIMIT 10`) | p50 20,113 us, p99 28,319 us over 200 queries; the same top 10 as the in-memory exact search for every query |

At `ef_search = 64` (the default) the index returns 97.6 percent of the exact top 10 about 11 times faster than the in-memory exact scan and about 200 times faster than pgvector's exact scan, which is the price of not building a pgvector index.

### Filtered search

Same index and queries, filter `bucket < b` on a metadata field that is uniform over 0..99:

| Selectivity | Strategy chosen | recall@10 | p50 (us) | Exact filtered scan p50 (us) | Graph forced: recall@10 | Graph forced: p50 (us) |
|---:|---|---:|---:|---:|---:|---:|
| 0.50 | hnsw | 0.989 | 473 | 2,102 | 0.989 | 661 |
| 0.10 | brute_force | 1.000 | 4,551 | 4,630 | 1.000 | 13,124 |
| 0.01 | brute_force | 1.000 | 3,813 | 3,980 | 1.000 | 32,018 |

The "graph forced" columns run the same queries with the scan fallback switched off. At 10 and 1 percent selectivity the widened graph search visits most of the graph to find enough matches and is 3 and 8 times slower than the scan the policy picks. The scan itself is dominated by evaluating the filter on JSON metadata (about 3.8 ms for 50,000 checks, against 1.1 ms for 50,000 distances), see Limitations.

### Smoke benchmark and criterion

`vse bench --quick` (run in CI): 5,000 vectors of dimension 64, 200 queries: recall@10 0.844, 0.938, 0.979 and 0.995 at `ef_search` 16, 32, 64 and 128, build 0.53 s, 767 bytes per vector. `cargo bench --bench hnsw -- --quick`: building 2,000 vectors of dimension 64 took 137 ms; a k = 10 search on 20,000 vectors took 18.7 us at ef 16, 56.9 us at ef 64 and 210 us at ef 256, against 212 us for the exact scan.

### Retrieval and answer evaluation

`vse eval --json results/eval.json` on the bundled corpus (31 documents, 94 chunks) with the offline stand-ins (384-dimensional hashing embeddings, extractive answerer), 48 questions: 40 answerable with a labelled relevant document and an expected phrase, 8 about things the corpus does not mention. Recall@5 and MRR are over documents (chunks deduplicated to their document).

| Method | recall@5 | MRR | hit@1 | p50 search (us) |
|---|---:|---:|---:|---:|
| HNSW (in memory) | 1.000 | 1.000 | 1.000 | 24 |
| Exact (in-memory brute force) | 1.000 | 1.000 | 1.000 | 10 |
| pgvector exact (with `DATABASE_URL`) | 1.000 | 1.000 | 1.000 | 477 |

| Answers | Value |
|---|---:|
| Answerable questions answered | 35 / 40 |
| Answers containing the expected phrase | 34 / 35 |
| Answers citing the relevant document | 35 / 35 |
| Citation validity (sentences kept / generated) | 1.000 |
| Unanswerable questions refused | 7 / 8 |

The retrieval numbers are at the ceiling because the corpus is small and every question shares rare terms with its document; they show that HNSW matches exact search here, not that the embedder is good. The answer gate errs on the side of refusing: the five answerable questions it refused had support scores between 0.40 and 0.52 because their wording differs from the document's ("largest object" against "maximum object size"). The one unanswerable question it answered asks whether a managed MongoDB service exists, and the overview's list of services scores above the threshold. Citation validity is 1.000 by construction with the extractive answerer, which only emits cited sentences; with a real model the share of dropped sentences is the number to watch.

## Run on Docker and Kubernetes

### Docker

```bash
docker build -t vector-search-engine:local .
docker run --rm -p 8080:8080 -e VSE_ALLOW_ANONYMOUS=true -e SEED_COLLECTION=larkspur vector-search-engine:local
docker run --rm vector-search-engine:local ask "How long are automatic snapshots kept?"
```

A two-stage build on `rust:1.97-slim-bookworm`. Dependencies are compiled first against stub sources so that the layer is cached until `Cargo.toml` or `Cargo.lock` changes; the corpus, questions, migrations and schemas are compiled into the binary. The runtime stage is `debian:bookworm-slim` with `ca-certificates` and `curl` (for the health check), runs as uid 10001 and starts `vse serve`.

### docker compose: the whole stack

`docker compose up --build` starts PostgreSQL with pgvector, Redis, Kafka in KRaft mode, a job that creates the three topics, a job that runs the migrations, two replicas of the service on ports 8080 and 8081 that share the store and keep their indexes in step through `vse.collection.changed`, and Vector Console on port 3001 (nginx proxying `/api/` to the first replica). The first replica loads the corpus into `larkspur`. `docker compose --profile demo run --rm ingest-kafka` writes the corpus into a second collection through `vse.vectors.upsert`. The API key in the compose file is a local placeholder; set `VSE_API_KEYS`.

### Kubernetes (kustomize)

```text
k8s/base                 Deployment vse-api (2 replicas, migrate init container, POD_NAME as instance id,
                         probes, restricted security context, read-only root), Service, HPA (CPU),
                         PDB, NetworkPolicy, ServiceAccount, ConfigMap; Secret vse-secrets is
                         referenced, not included; Vector Console: Deployment vse-ui (2 replicas,
                         nginx as uid 101, read-only root, API_UPSTREAM=vse-api:80), Service, PDB,
                         NetworkPolicy, its own ServiceAccount
k8s/overlays/local       kind: Postgres, Redis and Kafka in the namespace, topic Job, dev secrets from a
                         secretGenerator, images :local with IfNotPresent, corpus seeded on start
k8s/overlays/aws         EKS: IRSA role annotation, ALB ingress (alb.ingress.kubernetes.io/*), ExternalSecret
                         from Secrets Manager, ECR image, RDS (sslmode=require, checked against the
                         CA bundle in the ConfigMap rds-ca), ElastiCache rediss://,
                         MSK SASL/SCRAM on 9096 (TLS-only 9094 documented)
k8s/overlays/azure       AKS: workload identity (client-id annotation, pod label), web app routing ingress,
                         ExternalSecret from Key Vault, ACR image, Flexible Server (sslmode=require),
                         Azure Cache for Redis rediss://...:6380, Event Hubs <ns>.servicebus.windows.net:9093
                         with SASL_SSL PLAIN and gzip, the only compression it accepts
k8s/overlays/gcp         GKE: Workload Identity (iam.gke.io/gcp-service-account), gce ingress with a
                         ManagedCertificate and BackendConfig, ExternalSecret from Secret Manager,
                         Artifact Registry image, Cloud SQL through the Auth Proxy (sidecar), Memorystore with REDIS_CA_CERT, Managed Kafka
                         bootstrap.<cluster>.<region>.managedkafka.<project>.cloud.goog:9092
```

On kind:

```bash
docker build -t vector-search-engine:local .
docker build -t vector-search-engine-ui:local frontend
kind load docker-image vector-search-engine:local vector-search-engine-ui:local
kubectl apply -k k8s/overlays/local
kubectl -n vector-search-engine port-forward svc/vse-api 8080:80
kubectl -n vector-search-engine port-forward svc/vse-ui 3000:80   # Vector Console on :3000
```

In the cloud overlays the ingress sends `/v1` to `vse-api` and everything else to `vse-ui`, whose own health check is nginx's `/healthz` (an ALB Service annotation on AWS, a second BackendConfig on GCP). Each UI image is set next to the API image in the overlay's `images:` list.

The cloud overlays expect the infrastructure from `../../../infra/terraform/` (one directory per cloud) and use its names: namespace and service account `vector-search-engine`, database `vector_search_engine`, and the runtime secret it writes to each cloud's secret store (`DATABASE_URL`, `REDIS_URL`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*`; the service reads `KAFKA_BOOTSTRAP_SERVERS` when `KAFKA_BROKERS` is unset). Values that depend on your account are placeholders such as `<account-id>` and `REPLACE_WITH_IMAGE_TAG`. Four points to check:

- **Database certificates:** `sslmode=require` always verifies the certificate, against the public roots and the file in `DATABASE_CA_FILE`. RDS uses its own CA: create the ConfigMap `rds-ca` from the RDS global bundle (command in `k8s/overlays/aws/kustomization.yaml`). On GCP the URL has to point at the Auth Proxy on `127.0.0.1` with `sslmode=disable`; the proxy encrypts the connection (see `k8s/overlays/gcp/kustomization.yaml`). Azure's certificates come from public roots.
- **AWS:** MSK with SASL/SCRAM on 9096 is the Terraform default and works as is. TLS-only on 9094 is a configuration change; IAM on 9098 needs the MSK IAM signer, which this client does not ship.
- **Azure:** Event Hubs exposes Kafka on 9093 with SASL_SSL PLAIN, user `$ConnectionString` and the connection string as the password. The service creates its topics (event hubs) through the admin API, which needs the Manage right on the SAS rule (the Terraform default).
- **GCP:** the Terraform runtime secret sets `KAFKA_SASL_MECHANISM=OAUTHBEARER`, which librdkafka cannot satisfy without a Google token provider. The overlay overrides it with SASL_SSL PLAIN and a service account key from the Secret `vse-kafka-sasl`, which Managed Kafka accepts.

Every overlay renders with `kubectl kustomize` (base 12 objects, local 22, aws 16, azure 16, gcp 20); none was applied to a real cluster.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `HTTP_ADDR` | `0.0.0.0:8080` | listen address |
| `VSE_API_KEYS`, `VSE_ALLOW_ANONYMOUS` | unset, `false` | comma-separated keys of at least 16 characters; the service refuses to start with neither |
| `RATE_LIMIT_RPS`, `RATE_LIMIT_BURST` | 20, 40 | token bucket per key |
| `DATABASE_URL`, `DB_SCHEMA`, `DB_POOL_MAX`, `DATABASE_CA_FILE` | unset, unset, 16, unset | Postgres store; `sslmode` is read from the URL (`disable`, `prefer`, `require`; `verify-ca` and `verify-full` are read as `require`, which with rustls always verifies the chain and host name against the public roots plus `DATABASE_CA_FILE`) |
| `MIGRATE_ON_START` | `false` | run migrations in `serve` |
| `REDIS_URL`, `REDIS_KEY_PREFIX`, `REDIS_CA_CERT` / `REDIS_CA_FILE` | unset, `vse:`, unset | cache and rate limit; `rediss://` for TLS, with an optional private CA |
| `KAFKA_BROKERS` (or `KAFKA_BOOTSTRAP_SERVERS`), `KAFKA_TOPIC_PREFIX` | unset, `vse.` | Kafka; see "Kafka design" for security settings |
| `KAFKA_INGEST_GROUP`, `KAFKA_INGEST_ENABLED`, `KAFKA_SYNC_ENABLED`, `KAFKA_CREATE_TOPICS`, `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR` | `vse-ingest`, true, true, true, 3, 1 | consumers and topic creation |
| `EMBEDDINGS_PROVIDER`, `HASHING_DIM`, `OPENAI_EMBED_MODEL`, `OPENAI_EMBED_DIM` | `hashing`, 384, `text-embedding-3-small`, 1536 | embedder |
| `LLM_PROVIDER`, `OPENAI_MODEL`, `ANTHROPIC_MODEL`, `MODEL_TIMEOUT_SECS` | `extractive`, `gpt-4o-mini`, `claude-sonnet-5-5`, 60 | answer generator |
| `OPENAI_API_KEY`, `OPENAI_BASE_URL`, `ANTHROPIC_API_KEY`, `ANTHROPIC_BASE_URL` | unset, provider defaults | credentials and endpoints |
| `HNSW_M`, `HNSW_EF_CONSTRUCTION`, `HNSW_EF_SEARCH` | 16, 200, 64 | defaults for new collections |
| `MIN_SUPPORT`, `ANSWER_K`, `ANSWER_MAX_TOKENS` | 0.5, 5, 600 | answer gate and generation (the limit is for the answer, without a model's thinking) |
| `CHUNK_MAX_WORDS`, `CHUNK_OVERLAP_SENTENCES` | 120, 1 | chunking |
| `COMPACTION_TOMBSTONE_RATIO`, `COMPACTION_MIN_TOMBSTONES` | 0.25, 64 | when to rebuild a graph |
| `CACHE_TTL_SECS`, `SNAPSHOT_INTERVAL_SECS`, `RECONCILE_INTERVAL_SECS` | 300, 60, 30 | background work |
| `INSTANCE_ID` (or `POD_NAME`, `HOSTNAME`) | random | replica id in events and the sync group |
| `SEED_COLLECTION` | unset | load the bundled corpus into this collection when it is empty |
| `LOG_FORMAT`, `RUST_LOG` | `json`, `info` | logs |
| `MAX_BODY_BYTES`, `REQUEST_TIMEOUT_SECS` | 16 MiB, 120 | HTTP limits; the console's nginx and the Azure ingress allow 16 MiB as well |

Configuration is validated at start: URLs, the Kafka protocol and mechanism and their required credentials, key lengths, ranges of numeric settings, schema and prefix names. The summary logged at start redacts passwords.

## Testing

Measured in this repository on 2026-12-29:

```bash
# offline: no services, about 30 seconds of test time
cargo test --locked
# 180 passed: 166 unit and API tests in the library, 8 adapter tests (tests/adapters.rs),
# 6 tests of the vse binary (tests/cli.rs)

# integration: PostgreSQL with pgvector, Redis and Kafka on localhost
TEST_DATABASE_URL=postgresql://user:password@localhost:5432/vectorsearch \
TEST_REDIS_URL=redis://localhost:6379/9 TEST_KAFKA_BROKERS=localhost:9092 \
cargo test --locked --features integration
# 29 integration tests passed (postgres 12, redis 7, kafka 6, full stack 2, the vse binary 2),
# plus the 180 above; about a minute of test time

# smoke run, as in CI
vse bench --quick && vse ingest && vse ask "How long are automatic snapshots kept?" && vse eval

# web UI (Node 22)
cd frontend && npm ci && npm run lint && npm run format:check && npm run typecheck && npm test && npm run build
# 46 Vitest tests passed in 12 files; production build 396 kB of JavaScript (121 kB gzipped), 21 kB of CSS
```

The web UI's tests render the whole app in jsdom with the API mocked by MSW, using response bodies recorded from `vse serve` (memory mode, seeded corpus): readiness and totals, a store that is down, the API key prompt and anonymous mode, the collection list, creating a vector collection with custom HNSW parameters, a name conflict, index statistics, upserting a document with metadata, the vector length check, compaction and deletion, text and vector searches with builder and JSON filters (the exact request bodies are asserted), an SSE answer streamed in chunks split mid-line, a refusal, an error before the stream starts, a stream that breaks off, and results that disappear when another collection is chosen; plus the SSE parser, the API client, the filter builder and the formatters. The Vite dev proxy was also checked against a running `vse serve` (readiness and a streamed answer through `/api`).

The offline tests cover the HNSW index (exact match first for every metric, recall@10 >= 0.95 on 2,000 random Gaussian vectors of dimension 32 with M = 16 and ef_search = 100, recall rising with ef, tombstones, upserts, documents replaced again and again (every live node stays reachable), many copies of one vector, rebuilds, filtered search and the cost model, reproducible builds, the layer distribution, memory accounting), snapshots (round trip, corruption and truncation detection, the content digest), filters, the brute-force index, chunking and tokenising, the support gate, the citation checker, configuration validation, cache keys and the local rate limiter, the ingest decoder, retries, outages and dead-letter headers, the engine over the in-memory store (versions, no-op writes, unchanged documents, compaction, snapshot loading, remote change events, reconciliation, two replicas writing one collection, requests cut off after their commit or during a compaction, collections deleted and created again, busy collections, caching rules), the HTTP API (auth, rate limit, errors, every route, SSE) and the OpenAI and Anthropic adapters against a mock HTTP server (wiremock): request shape, batching, ordering, refusals and error classification. `tests/cli.rs` runs the `vse` binary: every subcommand, `serve` with SIGTERM, and `serve` while Redis and Kafka are away.

The integration tests run against real services, each in its own Postgres schema, Redis key prefix and Kafka topics and groups, which are removed afterwards: idempotent migrations and schema creation, concurrent writers and version order, two replicas that lose none of each other's writes, data Postgres refuses, snapshot storage, a snapshot of the previous format, pgvector exact search equal to the in-memory exact search for all three metrics, rebuild then snapshot load, reconciliation, the evaluation on Postgres; Redis TTLs, the token bucket, caches keyed by version and collection, streamed answers from the cache, a rate limit shared by two replicas, and the fallback while Redis is unreachable until it comes back; topic creation with leaders, schema-valid change events, ingestion with dead-lettering and committed offsets, an outage of the store, bad records at the broker's size limit, two replicas converging through change events; and the HTTP API on Postgres, Redis and Kafka together, with Kafka ingestion surviving a restart.

The CI workflow (`.github/workflows/rust-vector-search-engine.yml`) has five jobs: `test` (rustfmt, clippy with `-D warnings` on all targets, offline tests, release build, `vse bench --quick`, ingest and ask in memory mode, eval), `integration` (service containers `pgvector/pgvector:pg16`, `redis:7-alpine`, `apache/kafka:3.9.0`; the integration tests with a 90 percent line coverage gate, then migrate, ask and eval against Postgres), `frontend` (npm ci, ESLint, Prettier, typecheck, Vitest with the same coverage gate, production build of Vector Console), `container` (docker build of the API and the UI images, a non-root and CLI check of the API image, `docker compose config --quiet`, `kubectl kustomize` for the base and every overlay) and `coverage` (the coverage badges). Every step except the Docker image builds was reproduced locally.

## Limitations and next steps

- **Single node index per replica.** Every replica holds every collection in memory (about 1 KiB per 128-dimension vector at M = 16). There is no sharding, no cluster membership and no coordination between replicas beyond Postgres versions and change events; scaling beyond one machine's memory would need collections or shards assigned to replicas.
- **Redis is not cluster-aware.** The cache and the token bucket use one Redis endpoint and one logical database. Redis Cluster (hash slots for the Lua script's keys, failover handling) and coordination of rate limits across regions are not covered.
- **Filter evaluation** walks JSON metadata for every candidate. At low selectivity the exact scan the policy picks is about 3.5 times slower than an unfiltered scan, mostly spent in the filter. A columnar or bitmap representation of indexed metadata fields would make filtered scans close to the cost of the distances.
- **Writes are applied one batch at a time** under the collection lock, and the index is updated in place; there is no write-ahead log of its own (Postgres is the log) and no background segment merging. Bulk loads of millions of vectors would want parallel graph construction.
- **Several replicas that write one large collection at the same time** pay for it: whenever versions of the other replica lie between two writes, the writer compares the id and content hash of every document with the store (about 60 ms in Postgres for 200,000 documents, plus the transfer), once per write and under the collection lock. Send bulk loads in large batches, or run ingestion on one replica (`KAFKA_INGEST_ENABLED=false` on the others). A log of changed ids per version would remove the comparison.
- **Kafka authentication** supports PLAIN, SCRAM and TLS. AWS MSK IAM (9098) and Google OAUTHBEARER need token providers that are not implemented.
- **Stand-in quality.** The hashing embedder and the extractive answerer make the evaluation reproducible and offline, but they measure the pipeline, not model quality. The support gate is lexical and refuses paraphrased questions (5 of 40 here); with a real embedder, a semantic support score would be the next step. Real model APIs were only exercised against a mock server.
- **Not verified here:** the Docker image builds (they run in the CI `container` job; the UI's nginx configuration was tried in the nginx image), deployment of any overlay to a cluster, connections to managed Postgres, Redis and Kafka (TLS to Postgres was tried with a private CA on this machine), and calls to the real OpenAI and Anthropic APIs.

## Project structure

```text
src/
  index/            HNSW (hnsw.rs), brute force, metrics, filters, snapshots, seeded RNG
  engine.rs         collections, write path, search, ask, replica sync, compaction (tests in engine/)
  store/            Store trait, in-memory store, PostgreSQL store, migration runner
  events/           event types and schema validation, ingest decoding and retry, Kafka clients
  api.rs            axum router, auth, rate limit, SSE (tests in api/)
  embed.rs, llm.rs  embedders and generators: OpenAI, Anthropic, offline stand-ins
  rag.rs, text.rs   support gate, prompt, citation checker; tokenising and chunking
  cache.rs          Redis cache and Lua token bucket, local fallback limiter
  config.rs, app.rs configuration and validation; wiring, background tasks, graceful shutdown
  bench.rs, eval.rs benchmark and evaluation behind `vse bench` and `vse eval`
  main.rs           the `vse` command line
benches/hnsw.rs     criterion benchmarks
migrations/         numbered SQL migrations
schemas/            JSON Schemas of the Kafka messages
data/corpus/        31 Markdown documents about the fictional "Larkspur Cloud"; data/eval/questions.jsonl
tests/              adapter and command line tests (offline), integration tests (--features integration)
k8s/                kustomize base and overlays
examples/           curl walkthrough, request bodies, Kafka messages and producer script, .env.example
docs/diagram-spec.md  specification of the architecture diagram
frontend/           Vector Console: React + TypeScript (src/api, src/pages, src/components, src/test),
                    nginx template, Dockerfile
```

## Built with AI assistance

This project was written with the help of an AI coding assistant; the design, the code and every number in this README were checked by running the code in this repository.

## License

MIT. See [LICENSE](LICENSE).
