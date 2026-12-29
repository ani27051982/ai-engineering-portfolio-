# Streaming RAG Service in Go: Hybrid Retrieval, Streamed Cited Answers and Kafka Ingestion

[![go / streaming-rag-service](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/go-streaming-rag-service.yml/badge.svg?branch=main)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/go-streaming-rag-service.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/go-streaming-rag-service.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/go-streaming-rag-service.yml)
![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-franz--go-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-pgvector-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Cache-DC382D?logo=redis&logoColor=white)
![React](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)
![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C?logo=prometheus&logoColor=white)
![Tests](https://img.shields.io/badge/Tests-go%20test-00ADD8?logo=go&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Manifests-326CE5?logo=kubernetes&logoColor=white)

A reference implementation of a retrieval-augmented generation service written the way a Go backend service is usually run in production: one static binary, the standard library's HTTP server and `log/slog`, configuration from the environment, Prometheus metrics, graceful shutdown, and every external dependency behind a small interface with an in-memory implementation next to the real one.

It answers questions over a multi-tenant knowledge base and streams the answer to the client token by token over Server-Sent Events. Documents are split into heading-aware chunks, embedded, and searched two ways at once, by keyword (BM25 in memory, `ts_rank_cd` full-text search in PostgreSQL) and by vector (exact cosine in memory, a pgvector HNSW index in PostgreSQL); the two rankings are fused with weighted Reciprocal Rank Fusion and can be diversified with Maximal Marginal Relevance. Before any model is called a support gate checks that the retrieved text actually covers the question, and refuses ("I could not find this in the knowledge base.") when it does not. While the answer streams, a citation gate holds back each sentence until it is complete and releases it only if it cites a source that was retrieved, so the client never sees an uncited claim, even mid-stream. Retrieved text is treated as data: a prompt injection scan of each chunk with its title and headings marks suspicious ones as untrusted (or drops them) before they reach the prompt.

With `DATABASE_URL` set, PostgreSQL with pgvector is the system of record. With `REDIS_URL` set, Redis holds a semantic answer cache (keyed by tenant and corpus revision, so an answer is never served from a corpus that has changed) and a per-tenant token bucket rate limit shared by every API replica. With `INGEST_MODE=kafka`, `POST /v1/documents` stores the document as `queued`, publishes `document.submitted` and answers 202; a worker (`ragsvc worker`, consumer group `rag-indexer`) chunks, embeds and stores it, publishes `document.indexed`, and commits the offset only after the database write, with retries and a dead-letter topic. With none of these set, everything runs in one process with no servers at all, which is how the tests, the evaluation and the walkthrough below run.

A web UI, Knowledge Chat (React and TypeScript, in `frontend/`), streams answers into a chat with a sources panel, shows cache hits, refusals and held-back sentences, manages documents and exposes the retrieval playground; it talks to the API only, through its own `/api/` proxy.

The embedding model and the answer generator are deterministic offline stand-ins by default (a hashing embedder and an extractive generator that is clearly labelled as not being a language model). OpenAI or Anthropic models switch on with an API key and one environment variable; every model name is configurable.

## Architecture

![Architecture: Knowledge Chat web UI, HTTP API and CLI, sync or Kafka ingestion, hybrid retrieval in memory or in PostgreSQL, guarded streaming answers, Redis cache and rate limit](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph IN["Entry points"]
        UI["Knowledge Chat web UI<br/>React 19 + TypeScript<br/>nginx serves it, proxies /api/v1/"]
        API["HTTP API (net/http)<br/>X-API-Key -> tenant<br/>/v1/documents, /v1/search,<br/>/v1/ask, /v1/ask/stream (SSE)"]
        CLI["ragsvc CLI<br/>ingest, ask, eval,<br/>migrate, topics"]
    end

    UI -->|"HTTPS /api: JSON + SSE"| API
    API -->|"rate limit: token bucket<br/>Lua in Redis or in memory"| RL{{"allowed?"}}
    RL -->|"429 Retry-After"| API

    subgraph ING["Ingestion"]
        SUB["Submit<br/>validate, content hash,<br/>idempotent by hash"]
        IDX["IndexDocument<br/>heading-aware chunks,<br/>batched embeddings,<br/>store + revision bump"]
    end
    RL --> SUB
    CLI --> SUB
    SUB -->|"INGEST_MODE=sync"| IDX
    SUB -->|"INGEST_MODE=kafka: row queued, 202"| TSUB[["rag.document.submitted<br/>key tenant/doc, 3 partitions"]]
    TSUB --> WRK["worker, group rag-indexer<br/>retry with backoff,<br/>commit after the DB write"]
    WRK --> IDX
    WRK -->|"ack, then commit"| TIDX[["rag.document.indexed"]]
    WRK -->|"poison or retries exhausted"| TDLT[["rag.document.submitted.dlt<br/>error in headers"]]

    IDX --> STORE{"store"}
    STORE -->|"DATABASE_URL unset"| MEM[("memory<br/>BM25 + exact cosine,<br/>optional JSON snapshot")]
    STORE -->|"DATABASE_URL set"| PG[("PostgreSQL + pgvector<br/>chunks: vector HNSW,<br/>tsvector GIN, metadata GIN")]

    subgraph ASK["Answer pipeline"]
        CACHE{"semantic cache<br/>tenant + revision +<br/>request fingerprint,<br/>same question"}
        RW["query rewrite<br/>off, glossary, or LLM"]
        RET["hybrid retrieval<br/>keyword + vector,<br/>weighted RRF, optional MMR"]
        GATE{"support gate<br/>idf-weighted term coverage<br/>MIN_SUPPORT 0.45"}
        PR["prompt<br/>sources quoted as data,<br/>injection flagged or dropped,<br/>token budget"]
        GEN["generator (streaming)<br/>stand-in, OpenAI, Anthropic"]
        CIT["citation gate<br/>release only complete,<br/>cited sentences"]
    end
    RL --> CACHE
    CACHE -->|"hit: replay"| OUT
    CACHE -->|"miss"| RW --> RET
    MEM --> RET
    PG --> RET
    RET --> GATE
    GATE -->|"below threshold"| REF["refusal, no model call"]
    GATE --> PR --> GEN --> CIT --> OUT["SSE: retrieval, token..., citations, done<br/>or one JSON body"]
    OUT -.->|"store answer"| RD[("Redis<br/>cache lists, token buckets")]
    CACHE -.-> RD
```

</details>

## Design decisions

- **One service layer, many front doors.** `internal/rag` owns submission, indexing, search and the answer pipeline. The HTTP API, the Kafka worker, the CLI and the evaluation all call it; none of them talks to a store directly. That is why the evaluation measures exactly the code path the API serves.
- **Interfaces at the dependencies, in-memory implementations beside the real ones.** Store (memory, PostgreSQL), cache (memory, Redis), rate limiter (memory, Redis), event bus (memory, Kafka), embedder (hashing, OpenAI), generator (extractive, OpenAI, Anthropic). A shared conformance suite (`internal/store/storetest`) runs the same tests against both stores. `internal/app` picks the implementation from configuration, so production wiring is a single function that the integration tests also use.
- **Hybrid retrieval with weighted RRF.** Keyword and vector search each return `RETRIEVAL_CANDIDATES` (40) candidates; each hit scores `w / (RRF_K + rank)` per list. Rank fusion needs no score calibration between BM25 and cosine, and every result keeps both ranks and raw scores so a reader can see why it was chosen. MMR (`MMR_LAMBDA` 0.7) is optional because it trades a little relevance for diversity; the evaluation shows that trade.
- **Refuse before generating.** The support gate is the idf-weighted share of the question's terms found in one of the top retrieved chunks. Rare terms dominate, so "Where is the Denver office?" scores 0.40 and is refused even though "office" matches. It runs before any model call, so an unanswerable question costs no tokens.
- **Citations enforced while streaming, not after.** The generator's tokens pass through a gate that buffers until a sentence (and any citation markers right after it) is complete, then releases it only if every `[n]` refers to a retrieved source and at least one is present. Dropped sentences are reported in the `citations` event. If no sentence survives, the answer becomes the refusal.
- **Retrieved text is untrusted.** Sources are wrapped in `<source>` elements that their content cannot close; a scan flags instruction-like text ("ignore previous instructions", role markers, requests to reveal the prompt) in the title, the headings and the text, also when it is wrapped over several lines. `INJECTION_POLICY=quote` keeps a flagged chunk but marks it untrusted for the model and in the response; `drop` removes it. The sample corpus has one planted injection (the "Community connectors" section of the product connectors page) that the tests and the walkthrough exercise.
- **A cache that cannot serve stale answers.** The semantic cache matches on question embedding similarity (`CACHE_SIMILARITY` 0.95), an exact request fingerprint (k, mode, MMR, filters, rewrite, models, store, and the service's `MIN_SUPPORT`, `CONTEXT_TOKEN_BUDGET`, `MAX_ANSWER_TOKENS` and `INJECTION_POLICY`) and a check that both questions ask the same thing. Similarity alone is not enough: "Which expenses are not reimbursed?" is close to "Which expenses are reimbursed?" in every embedding, and identical in the hashing stand-in, which drops stopwords. With the stand-in the words must be the same (case and punctuation may differ); with a real embedding model the negations, limits, times, question words, names (words with a capital letter), numbers and signs (`>`, `$`, `C++`) must be, in the same order. What is left to the similarity is a single ordinary word: a question about approved requests and one about rejected requests can be close enough. The word list is English. Where that risk is too high, raise `CACHE_SIMILARITY` or set `CACHE_ENABLED=false`. Entries are stored under the tenant's corpus revision, which every index or delete bumps, so invalidation is a key change rather than a scan. The store in the fingerprint is a random id (per process in memory, a row in `index_meta` in PostgreSQL), because revision 7 of one database says nothing about revision 7 of another that shares the Redis. An answer that the token limit cut off is not cached. In Redis an entry list per tenant and revision is written with `LPUSH`, `LTRIM` and `EXPIRE` in one transaction.
- **Rate limit shared by all replicas.** A token bucket per tenant (`RATE_LIMIT_RPS` 5, `RATE_LIMIT_BURST` 20) runs as one Lua script in Redis using the Redis server clock, so replicas share one bucket and clock skew does not matter. If Redis is unreachable the limiter fails open and logs it: an outage of the limiter should not become an outage of the API. For the same reason a decision may take 300 ms and a cache operation 500 ms at most: a Redis that accepts connections and does not answer costs a question about a second, not a minute.
- **Migrations in the binary.** Numbered SQL files are embedded with `embed`, applied in a transaction each, recorded with their SHA-256 (an edited, already applied file is an error), under a session advisory lock so API replicas, the worker and the Kubernetes init container can all run `migrate` at once.
- **Streaming end to end.** OpenAI and Anthropic are called over plain `net/http` with their SSE streams parsed by hand (no SDK dependency), with retries and backoff only before the first byte of the body is read. The API writes SSE frames with ids and flushes after each one; a client disconnect cancels the request context all the way down to the model call.

## Quick start

Requires Go 1.26 or later (tested here with go1.27.5). Nothing else is needed for the in-memory mode.

```sh
cd projects/go/streaming-rag-service
make build                      # bin/ragsvc
bin/ragsvc ask --corpus data/corpus "How many approvals does a tier 1 change need?"
# Changes to tier 1 services need two approvals, one of them from a member of the owning team [1].
#
# Sources:
#   [1] Code review guidelines > Approvals (eng-code-review#1)
#
# (extractive-stand-in, hybrid retrieval, support 0.73, 0 dropped sentences, cached false, 4 ms)

bin/ragsvc ask --corpus data/corpus "Where is the Denver office?"
# I could not find this in the knowledge base.
#
# (extractive-stand-in, hybrid retrieval, support 0.40, 0 dropped sentences, cached false, 2 ms)
```

The corpus in `data/corpus` is 35 synthetic Markdown documents (engineering handbook, product documentation and company policies) for a fictional company, Larkspur, and its fictional product, Wavelet. Each file has a small front matter block (`id`, `title`, `category`, `tags`) that becomes document metadata, filterable at query time.

### Run the API

```sh
make run          # in memory, corpus loaded as tenant "demo", keys dev-key-0001=demo, dev-key-0002=other
sh examples/curl.sh
```

`examples/curl.sh` walks through every endpoint with the request bodies in `examples/`. Excerpts of its output, recorded here against `ragsvc serve --seed data/corpus` with `STANDIN_TOKEN_DELAY=0ms` (`make run` sets 15ms so the stream is visible):

```text
== ask, JSON answer (look at X-Cache on a repeat)
X-Cache: miss
X-Ratelimit-Limit: 20
X-Ratelimit-Remaining: 18
X-Request-Id: 168b2733748bbdc28db878cf
{"question":"How many approvals does a tier 1 change need?", ..., "answer":"Changes to tier 1 services need two
approvals, one of them from a member of the owning team [1].","refused":false,"support":0.7313,"mode":"hybrid",
"generator":"extractive-stand-in","revision":36,"cached":true,"cache_similarity":1, ...}

== ask, streamed as server-sent events
id: 1
event: retrieval
data: {"question":"How many approvals does a tier 1 change need?", ..., "support":0.7313,"sources":[{"n":1,
"doc_id":"eng-code-review","chunk_id":"eng-code-review#1","title":"Code review guidelines","heading":"Approvals",
"start":157,"end":444,"score":0.032522,"keyword":{"rank":1,"score":15.130829}, ...

id: 2
event: token
data: {"text":"Changes"}
...
id: 21
event: citations
data: {"answer":"Changes to tier 1 services need two approvals, one of them from a member of the owning team [1].",
"citations":[{"n":1,"doc_id":"eng-code-review", ...}],"dropped_sentences":null}

id: 22
event: done
data: {"refused":false,"cached":true,"cache_similarity":1,"generator":"extractive-stand-in", ...}

== ask with a metadata filter
{"question":"When is a desk booking released?", ..., "answer":"Book a desk in the office app at least one working day
ahead [1]. A booking is released if nobody checks in by 10:00 local time [1].","support":1, ...}

== a question the corpus cannot answer is refused
{"question":"What is the CEO's favourite colour?", ..., "answer":"I could not find this in the knowledge base.",
"refused":true,"reason":"support 0.000 is below MIN_SUPPORT 0.45", ...}

== another tenant cannot see demo's documents
{"error":"not found","request_id":"51f239ad89d5dbfbb1f50da6"}
```

The filtered question is answered from the document that `examples/submit-document.json` submitted a moment earlier. Asked before that submission (from the CLI, over the shipped corpus) the same kind of question is refused with support 0.20.

### Run the web UI

```sh
make run                          # the API on :8080, in another terminal
make ui-install && make ui-dev    # Knowledge Chat on http://localhost:5173, /api proxied to :8080
```

Open Settings, enter `dev-key-0001` (tenant `demo`), then ask a question in Chat. See [Web UI](#web-ui) below.

### Prompt injection in the corpus

```sh
bin/ragsvc ask --corpus data/corpus --json "Can I use community connectors?" | jq -c '{answer, support, untrusted: [.sources[]|select(.untrusted)|.chunk_id]}'
# {"answer":"Community connectors are written by customers and partners and are not covered by Larkspur support [1].",
#  "support":0.7351,"untrusted":["prod-connectors#3"]}

INJECTION_POLICY=drop bin/ragsvc ask --corpus data/corpus --json "Can I use community connectors?" | jq -c '{answer, n: (.sources|length)}'
# {"answer":"I could not find this in the knowledge base.","n":4}
```

With `quote` the chunk is used but marked untrusted in the prompt and in the response; with `drop` the only chunk that answers the question is removed and the service refuses. That is the intended trade-off of the stricter policy.

### Use a real model

```sh
export LLM_PROVIDER=openai OPENAI_API_KEY=...            # OPENAI_MODEL defaults to gpt-4o-mini
export LLM_PROVIDER=anthropic ANTHROPIC_API_KEY=...      # ANTHROPIC_MODEL defaults to claude-sonnet-5-5
export ANTHROPIC_EFFORT=medium                           # the default, auto, is low where the model has the setting
export EMBEDDINGS_PROVIDER=openai                        # OPENAI_EMBED_MODEL defaults to text-embedding-3-small
```

Changing the embedder of a PostgreSQL store retypes the `vector` column only while the table is empty; the service refuses to mix vectors from two embedders. Current Anthropic models think before they answer and count those tokens toward the limit, so 4,096 tokens are added to `MAX_ANSWER_TOKENS` in their request. Claude Haiku 4.5 and Sonnet 4.5 have no effort setting and refuse a request with one; for them `auto` sends neither the setting nor the extra tokens. When a model still reaches its limit, the unfinished last sentence is dropped and `reason` in the answer and in the `done` event says that the answer was cut off (`refused` stays false). No real API call was made while building this project (see the last section).

## Web UI

Knowledge Chat (`frontend/`) is a separate deployable that uses only the HTTP API above. It is Vite, React 19 and TypeScript (strict), React Router, TanStack Query for server state and Tailwind CSS v4, with no component kit.

| Screen | What it does |
|---|---|
| Overview | `/readyz` wiring (store, embedder, generator, cache, limiter, ingest mode) and dependency checks (`ready`, `degraded`, `not ready`); documents, chunks, corpus revision and queue depth from `/v1/stats`. A banner says when the generator and embedder are the offline stand-ins, so nobody mistakes the extractive stand-in for a language model. |
| Chat | Questions go to `POST /v1/ask/stream`; the `retrieval` event fills the sources panel at once, `token` events are appended as they arrive, `citations` turns each `[n]` into a button that highlights its source, `done` adds the badges: cache hit or miss (with the similarity), refused (with the reason), support score, sentences the citation gate held back, generator, time to first token, server time and token usage. Retrieval mode, k, a category filter, MMR, query rewrite and cache bypass are per question; Stop aborts the request, which cancels the model call on the server. A stream that breaks off is reported as a lost connection, below the part that had arrived. |
| Documents | The tenant's documents with status, chunk count and category, a filter, delete, and a form that reads a Markdown or text file in the browser, derives the id and title, and submits it. The outcome is shown as the API reports it: created or updated and indexed (chunks, revision), unchanged, or queued with the Kafka topic, partition and offset, in which case the list polls until the worker has indexed it. A document page shows its metadata and body. |
| Retrieval | `POST /v1/search` without generation: keyword, vector or hybrid, k, MMR and a filter, with each result's fused score, keyword and vector rank and score, and the per-retriever timings. |
| Settings | The API key (which selects the tenant), kept in `sessionStorage` for the tab and sent as `X-API-Key`; never stored in the build. |

EventSource cannot send a POST body or headers, so the stream is read with `fetch` and a small incremental SSE parser (`src/api/sse.ts`, unit tested with frames split mid-line and multi-byte characters split across chunks). Every screen has loading, empty and error states; when the API is down the UI says so instead of showing anything made up.

Run it against `make run` with `make ui-dev` (Vite on :5173 proxies `/api` to `API_PROXY_TARGET`, default `http://localhost:8080`). In the container, `nginxinc/nginx-unprivileged` serves the build on port 8080 as uid 101 with a strict Content-Security-Policy and other security headers, gzip, long-lived caching for hashed assets, the single-page-app fallback, and a reverse proxy from `/api/v1/` to `API_UPSTREAM` with response buffering off so streamed tokens are not held back. Of the routes that need no key only `/api/readyz` is passed on, for the Overview page; the API's `/metrics` is not reachable through the UI. `docker compose up --build` serves it on http://localhost:3000. No screenshots are included: there was no browser on the machine this was built on.

## API

All `/v1` routes need `X-API-Key`; the key selects the tenant (`RAG_API_KEYS=key=tenant,...`, only SHA-256 hashes are kept in memory). Write and answer routes are rate limited per tenant.

| Method and path | Purpose |
|---|---|
| `POST /v1/documents` | Submit `{id?, title, text, source?, metadata?}`. Sync mode: 201 with the indexed document (200 when the same content was already indexed). Kafka mode: 202 with status `queued` and the partition and offset of the event. At most 1 MiB of text; text without content to index (only headings) or with a NUL character is a 400 and changes nothing. |
| `GET /v1/documents`, `GET /v1/documents/{id}` | List or read documents and their status (`queued`, `indexed`, `failed`). The list has every document of the tenant, without bodies and without pages. |
| `DELETE /v1/documents/{id}` | Remove a document and its chunks; bumps the corpus revision. |
| `POST /v1/search` | `{query, k, mode, mmr, filter}`: ranked chunks with both ranks and raw scores. |
| `POST /v1/ask` | `{question, k, mode, mmr, filter, rewrite, no_cache}`: one JSON answer with citations, sources, support, timings. `X-Cache: hit` or `miss`. |
| `POST /v1/ask/stream` | The same request answered as SSE: `retrieval`, `token`..., `citations`, `done`; an `error` event if something fails after the stream has started. |
| `GET /v1/stats` | Documents, chunks, documents by status, corpus revision. |
| `GET /healthz`, `GET /readyz` | Liveness, and readiness with a check per dependency (store, Redis, Kafka). Only the store is required: without it 503 `not ready`; without Redis or Kafka 200 `degraded`, because questions are still answered. The causes are in the log, not in the response. |
| `GET /metrics` | Prometheus metrics (see below). |

Errors are `{"error": "...", "request_id": "..."}`; every response carries `X-Request-ID`.

## CLI

```text
ragsvc serve        [--with-worker] [--seed DIR] [--seed-tenant demo]
ragsvc worker       [--addr :9090] [--max-heartbeat-age 60s]
ragsvc migrate
ragsvc topics
ragsvc ingest       [--corpus data/corpus] [--tenant demo]
ragsvc ask          [--tenant demo] [--corpus DIR] [--mode hybrid|keyword|vector] [--k N] [--mmr] [--stream] [--json] QUESTION
ragsvc eval         [--dataset data/eval/questions.json] [--corpus data/corpus] [--tenant eval] [--out FILE] [--answers] [--answer-mode hybrid] [--k 10]
ragsvc healthcheck  [--url http://127.0.0.1:8080/healthz]
ragsvc version
```

Exit codes: 0 success, 1 runtime or configuration error, 2 usage error. With the in-memory store, `RAG_SNAPSHOT_FILE` persists the store as JSON between commands (`ingest` then `ask`).

## Retrieval and answer evaluation

`data/eval/questions.json` holds 51 hand-labelled questions over the corpus: 43 answerable, each labelled with the document sections that answer it (`eng-code-review#Approvals`), and 8 that the corpus cannot answer. `ragsvc eval` ingests the corpus, scores four retrieval configurations, then answers every question end to end and checks the answers.

- **R@k**: share of answerable questions with a relevant chunk in the top k. **MRR@10**, **nDCG@10** (binary relevance), **docR@5**: a relevant document in the top 5.
- **answered**: answerable questions that got an answer; **refused**: unanswerable questions that were refused.
- **citation validity**: share of released sentences whose citations all point to retrieved sources (the gate should make this 1.000); **citation precision**: share of citations that point to a chunk labelled relevant; **grounded answers**: answers with at least one citation to a relevant chunk.

Measured here (`make eval`, in memory, hashing stand-in embedder, extractive stand-in generator, Intel Xeon 2.30GHz with 4 CPUs, go1.27.5):

```text
dataset larkspur-handbook-v1: 51 questions (43 answerable), 35 documents, 167 chunks, embedder hashing-stand-in-384, store memory

retrieval      R@1    R@3    R@5   R@10  MRR@10  nDCG@10   docR@5   p50(us)
bm25         0.919  0.977  0.977  1.000   0.957    0.968    1.000        35
vector       0.756  0.977  0.977  1.000   0.864    0.899    1.000       126
hybrid       0.895  0.977  0.977  1.000   0.942    0.956    1.000       139
hybrid+mmr   0.895  0.919  0.977  1.000   0.933    0.946    1.000       353

answers (extractive-stand-in, hybrid retrieval)
  answered 40/43 answerable (0.930), refused 8/8 unanswerable (1.000)
  citation validity 1.000 (44 kept, 0 dropped), citation precision 0.938, grounded answers 0.925
  latency p50 664us p95 1760us
```

The same evaluation against PostgreSQL 16 with pgvector 0.6.0 on localhost (`DATABASE_URL=... DB_SCHEMA=<throwaway schema> ragsvc eval`; keyword search is `ts_rank_cd`, for 167 chunks the planner reads all vectors, which costs less than the HNSW index):

```text
retrieval      R@1    R@3    R@5   R@10  MRR@10  nDCG@10   docR@5   p50(us)
bm25         0.756  0.930  0.954  1.000   0.851    0.886    1.000      1469
vector       0.756  0.977  0.977  1.000   0.864    0.899    1.000      2962
hybrid       0.802  0.977  0.977  1.000   0.891    0.919    1.000      3480
hybrid+mmr   0.802  0.919  0.977  1.000   0.880    0.906    1.000      3152

answers (extractive-stand-in, hybrid retrieval)
  answered 40/43 answerable (0.930), refused 8/8 unanswerable (1.000)
  citation validity 1.000 (45 kept, 0 dropped), citation precision 0.963, grounded answers 0.950
  latency p50 5360us p95 6775us
```

What the numbers say:

- The quality columns are deterministic and were identical across repeated runs; the latency columns are from one run and move by tens of percent between runs.
- On this corpus BM25 alone is the strongest single retriever: the questions share vocabulary with the documents, and the hashing embedder is a lexical stand-in, not a semantic model. Hybrid is the safer default: it never falls below the better of its two inputs at R@3 and above, and it is what carries the weaker keyword side in PostgreSQL.
- `ts_rank_cd` has no inverse document frequency, so the PostgreSQL keyword ranking is clearly weaker at rank 1 (0.756 against 0.919 for BM25). Fusion recovers part of it (0.802). A BM25 extension, or idf weights computed from the `terms` column that already feeds the support gate, would be the next step.
- MMR lowers R@3 (0.977 to 0.919) on this set because several questions are answered by two adjacent chunks of one section, which MMR deliberately spreads out. It is off by default and available per request.
- The three answerable questions without an answer are refused by the support gate, two of them just under the threshold (support 0.443 and 0.447 against 0.45) and one at 0.371. Of the 40 answers, 3 in memory (2 on PostgreSQL) cite a document outside the question's labels: one is correct but adds an unrelated sentence, two miss the point of the question. The extractive stand-in picks sentences by word overlap; these are the cases a real model, or a reranker, should fix. The JSON report lists each of them.

The JSON report (`--out`) has per-question misses for every configuration. The test job in CI fails if hybrid R@5 drops below 0.95, citation validity below 1.0, refusal accuracy below 1.0 or the answer rate below 0.9.

Benchmarks (`make bench`, same machine, in-memory 35-document corpus): chunking the corpus 0.92 ms (39 MB/s, 3,801 allocations); search per query 16 µs keyword, 131 µs vector (exact, 167 chunks), 196 µs hybrid, 411 µs hybrid with MMR.

## Kafka design

| Topic | Key | Partitions | Retention | Producer | Consumer |
|---|---|---|---|---|---|
| `rag.document.submitted` | `<tenant>/<doc_id>` | 3 | 7 days | API (`POST /v1/documents` in Kafka mode) | worker, group `rag-indexer` |
| `rag.document.indexed` | `<tenant>/<doc_id>` | 3 | 7 days | worker | none in this service (for downstream consumers: search analytics, notifications) |
| `rag.document.submitted.dlt` | same as the failed record | 1 | 28 days | worker | operators (inspect, fix, replay) |

- **Keys and ordering.** Keying by tenant and document keeps every version of one document on one partition, so they are processed in order; different documents index in parallel across partitions. The worker also compares content hashes: a submission whose document has since changed is skipped as `stale`, and a redelivered submission of an already indexed version is a no-op that publishes `document.indexed` again with `already_indexed: true`.
- **Producer.** franz-go's idempotent producer (on by default) with `acks=all` and LZ4 batches (`KAFKA_COMPRESSION`: `lz4`, `gzip` or `none`); a publish waits for the acknowledgement for `KAFKA_PUBLISH_TIMEOUT` (10s) at most, also when a broker took the request and went silent. If it fails, the API marks the queued document `failed` and answers 503. The row and the event are two writes: if the process dies between them, the document stays `queued` without an event. Once a minute the worker looks for documents that have been `queued` for 15 minutes and publishes their event again; for one that is only waiting its turn the second event is a no-op. A worker that is itself more than 15 minutes behind does not do this, so a long outage or backlog does not fill the topic with second events.
- **Consumer.** Auto-commit is off and rebalances are blocked while a batch is being processed. For each record: validate against the JSON Schema (a record that does not validate goes straight to the DLT), index with up to `KAFKA_MAX_ATTEMPTS` (4) attempts and exponential backoff (250ms to 5s) for errors that may be transient, publish `document.indexed` or the dead letter and wait for the ack, then commit that record's offset. A crash anywhere before the commit redelivers the record, and the content hash makes the redelivery harmless.
- **Outages.** While PostgreSQL or the embedding provider is down (or the provider answers 429) the worker waits, 5s at most between tries, without using up attempts, so an outage does not send good documents to the DLT. It is an outage when the error says so, or when a trivial call to the same dependency fails too; otherwise the document is at fault and the attempts count. A provider that refuses every call, for example because the API key was revoked, is an outage too: the worker waits until that is repaired, and `rag_worker_records_total{outcome="waiting"}` keeps rising. When Kafka is down at startup, the API starts anyway and answers questions, and submissions get 503.
- **Dead letters** keep the original key, value and headers and add `dlt-reason` (`poison`, `non-retriable`, `max-attempts`), `dlt-error-type`, `dlt-error-message`, `dlt-attempts`, `dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset`, `dlt-consumer-group` and `dlt-failed-at`.
- **Schemas.** One JSON Schema per message in `schemas/` (`document.submitted.v1.json`, `document.indexed.v1.json`), embedded in the binary; producers validate before sending and the worker validates on receipt. Every record carries `event-type`, `schema-version`, `content-type`, `correlation-id` (the HTTP request id), `producer` and `tenant-id` headers.
- **Topics** are created by `ragsvc topics` (or by the service at startup with `KAFKA_CREATE_TOPICS=true`), which waits until every partition has a leader. Brokers keep auto-creation off in compose. `KAFKA_DLT_RETENTION` changes the 28 days of the DLT, for brokers with a lower maximum.
- **Security.** `KAFKA_SECURITY_PROTOCOL` (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`), `KAFKA_SASL_MECHANISM` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `OAUTHBEARER` with a token read from `KAFKA_SASL_OAUTH_TOKEN_FILE` on every connection) and `KAFKA_TLS_CA_FILE` cover Amazon MSK, Azure Event Hubs and Google Managed Service for Apache Kafka (see the overlays below). Event Hubs accepts only gzip or no compression, so its overlay sets `KAFKA_COMPRESSION=gzip`.
- **Worker health.** The worker serves `/healthz` and `/metrics` on `:9090`; `/healthz` fails when there was no heartbeat for `--max-heartbeat-age` (60s), so a stuck consumer is restarted. The heartbeat comes with every poll, record and wait and goes on during an indexing attempt, which may take 10 minutes, so neither a long backlog, a big document nor an outage gets the worker killed.

## Data model

PostgreSQL (`migrations/001_documents_and_chunks.sql`; every table is keyed by `tenant_id` first, so every query is tenant scoped):

| Table | Columns (main) | Indexes and notes |
|---|---|---|
| `tenants` | `tenant_id`, `revision`, `updated_at` | Corpus revision, bumped in the same transaction as every index or delete; the cache key includes it. |
| `documents` | `tenant_id`, `doc_id`, `title`, `source`, `body`, `content_hash`, `metadata` jsonb, `status` (`queued`, `indexed`, `failed`), `error`, `chunk_count`, `embedder`, `created_at`, `updated_at`, `indexed_at` | PK `(tenant_id, doc_id)`; `(tenant_id, status)`. |
| `chunks` | `tenant_id`, `doc_id`, `ord`, `title`, `heading_path` text[], `heading`, `content`, `start_offset`, `end_offset`, `token_estimate`, `metadata` jsonb, `terms` text[], `embedding` vector(384), `tsv` tsvector (generated: title and heading weight A, content weight B) | PK `(tenant_id, doc_id, ord)`, FK to documents on delete cascade; HNSW `vector_cosine_ops` (m 16, ef_construction 64); GIN on `tsv`, on `terms` (document frequencies for the support gate) and on `metadata` (`jsonb_path_ops`, for filters). |
| `index_meta` | `key`, `value` | Which embedder built the stored vectors, and the store's id for the cache fingerprint. |
| `schema_migrations` | `version`, `name`, `checksum` (SHA-256 of the file), `applied_at` | Written by the migration runner. |

Vector search asks the HNSW index for the `HNSW_EF_SEARCH` nearest chunks. The index holds all tenants, and the tenant and the filters are applied to what it returns, so a small tenant or a narrow filter can come out with too few; then the query runs again as an exact search of the tenant's chunks. The planner may also choose the exact search itself for a small table.

Chunk offsets point into the document body that was indexed, so every citation can be traced back to the exact characters it came from. While a new version is waiting to be indexed, or after its indexing failed, answers still come from the old chunks, and `GET /v1/documents/{id}` already shows the new body; the status says so. `DB_SCHEMA` puts all tables in a named schema (the integration tests use one throwaway schema per test).

Redis (`REDIS_KEY_PREFIX`, default `rag:`):

| Key | Type | Content |
|---|---|---|
| `rag:cache:<tenant>:r<revision>` | list | Cached answers (question embedding, fingerprint, response), newest first; `LTRIM` to `CACHE_MAX_ENTRIES` (200), `EXPIRE` `CACHE_TTL` (10m). A new revision is a new key; old ones expire. |
| `rag:rl:<tenant>` | hash | Token bucket (`tokens`, `ts`), updated atomically by a Lua script with the server clock. |

## Observability

Prometheus metrics on a private registry: `rag_http_request_duration_seconds` (route, method, code), `rag_retrieval_duration_seconds` (mode), `rag_stage_duration_seconds` (embed, keyword, vector, rewrite, generate, index), `rag_time_to_first_token_seconds`, `rag_cache_lookups_total` (hit, miss, error), `rag_llm_tokens_total`, `rag_answers_total` (answered or refused, with reason), `rag_dropped_sentences_total`, `rag_injection_flags_total`, `rag_rate_limited_total`, `rag_documents_submitted_total` (mode, outcome) and `rag_worker_records_total` (indexed, already_indexed, stale, retry, waiting, dead_lettered, poison). Logs are JSON (`LOG_FORMAT=json`), and request logs carry the request id. A panic in a handler is recovered, logged with its stack and counted as a 500; inside a stream that has started it ends the stream with an `error` event.

## Configuration

Everything is read from the environment and validated at startup (an invalid value is a startup error, not a silent default). The most used settings:

| Variable | Default | Meaning |
|---|---|---|
| `RAG_HTTP_ADDR` | `:8080` | API listen address (`RAG_WORKER_ADDR`, `:9090`, for the worker). |
| `RAG_API_KEYS` | empty (`serve` refuses to start) | `key=tenant,key=tenant`. |
| `DATABASE_URL`, `DB_SCHEMA`, `DB_AUTO_MIGRATE`, `DB_MAX_CONNS`, `HNSW_EF_SEARCH` | unset, public, true, 10, 100 | PostgreSQL store. Unset: in-memory store (`RAG_SNAPSHOT_FILE` to persist). |
| `REDIS_URL`, `REDIS_KEY_PREFIX`, `REDIS_CA_CERT` | unset, `rag:` | Redis cache and rate limiter (`rediss://` for TLS; a PEM CA for private CAs). |
| `INGEST_MODE` | `sync` | `kafka` publishes submissions for the worker. |
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC_PREFIX`, `KAFKA_CONSUMER_GROUP` | unset, `rag.`, `rag-indexer` | Kafka; plus `KAFKA_PARTITIONS` (3), `KAFKA_REPLICATION_FACTOR` (1), `KAFKA_MAX_ATTEMPTS` (4), `KAFKA_RETRY_BACKOFF` (250ms), `KAFKA_RETRY_BACKOFF_MAX` (5s), `KAFKA_PUBLISH_TIMEOUT` (10s), `KAFKA_COMPRESSION` (lz4), `KAFKA_DLT_RETENTION` (672h), `KAFKA_CREATE_TOPICS` (false) and the security settings above. |
| `RETRIEVAL_MODE`, `RETRIEVAL_CANDIDATES`, `ANSWER_K`, `RRF_K`, `KEYWORD_WEIGHT`, `VECTOR_WEIGHT`, `MMR`, `MMR_LAMBDA` | hybrid, 40, 5, 60, 1, 1, false, 0.7 | Retrieval. |
| `CHUNK_MAX_TOKENS`, `CHUNK_OVERLAP_TOKENS` | 180, 30 | Chunking. |
| `MIN_SUPPORT`, `INJECTION_POLICY`, `CONTEXT_TOKEN_BUDGET`, `MAX_ANSWER_TOKENS` | 0.45, quote, 2000, 400 | Guardrails and prompt. |
| `QUERY_REWRITE`, `GLOSSARY_FILE` | off, `data/glossary.json` | `standin` expands glossary terms in the retrieval query; `llm` asks the generator for a rewrite (validated, and never shown to the model as the question). |
| `CACHE_ENABLED`, `CACHE_SIMILARITY`, `CACHE_TTL`, `CACHE_MAX_ENTRIES` | true, 0.95, 10m, 200 | Semantic cache. |
| `RATE_LIMIT_RPS`, `RATE_LIMIT_BURST` | 5, 20 | Per tenant token bucket. |
| `LLM_PROVIDER`, `EMBEDDINGS_PROVIDER` | stand-ins | `openai` or `anthropic`; `openai` for embeddings. `OPENAI_MODEL`, `OPENAI_EMBED_MODEL`, `ANTHROPIC_MODEL`, `ANTHROPIC_EFFORT` (auto; off, low, medium, high, xhigh or max), `*_BASE_URL`, `HTTP_TIMEOUT` (60s), `EMBED_BATCH_SIZE` (32), `EMBED_WORKERS` (4), `EMBEDDING_DIM`. |
| `STANDIN_TOKEN_DELAY` | 0 | Delay between stand-in tokens, to make streaming visible in demos. |
| `LOG_LEVEL`, `LOG_FORMAT`, `RAG_SHUTDOWN_TIMEOUT` | info, json, 20s | Logging and graceful shutdown. |

A value out of range stops the start with a message that names the variable. `HTTP_TIMEOUT`, `CACHE_TTL`, `KAFKA_PUBLISH_TIMEOUT` and `KAFKA_DLT_RETENTION` must be above 0; a deployment that set one of the first three to 0 has to change it before the update.

## Run on Docker and Kubernetes

### Docker

The `Dockerfile` is a two-stage build: `golang:1.27-alpine` builds a static binary (`CGO_ENABLED=0`, `-trimpath`, version stamped with `-ldflags`), and the runtime image is `gcr.io/distroless/static-debian12:nonroot` with the binary and the sample data only, running as user 10001, with a `HEALTHCHECK` that runs `ragsvc healthcheck` (distroless has no shell or curl).

```sh
make docker      # docker build -t streaming-rag-service:local .
```

### docker compose: the whole stack

`docker-compose.yml` runs PostgreSQL with pgvector (`pgvector/pgvector:pg16`), Redis (`redis:7-alpine`), Kafka in KRaft mode (`apache/kafka:3.9.0`), a `kafka-init` job that creates the three topics, a `db-init` job that runs `ragsvc migrate`, a `seed` job that ingests the sample corpus as tenant `demo`, the API on port 8080 (`INGEST_MODE=kafka`, read-only root filesystem), the worker (metrics on 9090) and the web UI on port 3000 (read-only, with tmpfs for nginx's rendered config and temp files).

```sh
docker compose up --build
sh examples/curl.sh               # submissions now return 202 and are indexed by the worker
docker compose down -v
```

### Kubernetes (kustomize)

`k8s/base` has a ConfigMap, a ServiceAccount (`automountServiceAccountToken: false`), the API Deployment (two replicas, an init container that runs `migrate`, startup, readiness and liveness probes, a `preStop` pause so the load balancer drains first, `runAsUser: 10001`, read-only root filesystem with an `emptyDir` on `/tmp`, all capabilities dropped, `enableServiceLinks: false`), a Service, an HPA (2 to 6 replicas at 70% CPU), PodDisruptionBudgets, the worker Deployment with its own probes on `:9090`, and the web UI (`rag-ui`: Deployment, Service, PodDisruptionBudget and its own ServiceAccount with no cloud identity; nginx as uid 101, read-only root filesystem with `emptyDir` volumes for the rendered config and `/tmp`, `API_UPSTREAM=rag-api:80`). Secrets (`DATABASE_URL`, `REDIS_URL`, Kafka credentials, `RAG_API_KEYS`) come from a Secret named `rag-secrets` that each overlay provides.

In every cloud overlay the Ingress sends `/v1` to the API and everything else to the web UI, which reaches the API through its own `/api/` proxy; the backend-only patches (workload identity pod label, Kafka token sidecar, Cloud SQL proxy) select `app.kubernetes.io/component!=ui`, so the UI pods get none of them.

| Overlay | What it adds |
|---|---|
| `k8s/overlays/local` (kind) | Namespace with the restricted Pod Security Standard, in-cluster PostgreSQL (pgvector), Redis and single-node Kafka, a topics Job, a seed Job, a generated `rag-secrets` with local-only values, one replica of each. `kind load docker-image streaming-rag-service:local`, then `kubectl apply -k k8s/overlays/local`; `kubectl port-forward svc/rag-ui 3000:80` for the UI. |
| `k8s/overlays/aws` | ECR images (API and UI), IRSA (`eks.amazonaws.com/role-arn` on the ServiceAccount), ALB Ingress (health check on `/readyz` for the API and `/healthz` for the UI, idle timeout 120s for long streams), External Secrets from AWS Secrets Manager into `rag-secrets` (RDS for PostgreSQL with `sslmode=require`, ElastiCache with `rediss://`, Amazon MSK). MSK is reached over TLS with SASL/SCRAM-SHA-512 on 9096 by default; a commented patch switches to TLS-only on 9094. IAM authentication on 9098 needs the AWS_MSK_IAM SASL mechanism, which is the next step and not implemented. |
| `k8s/overlays/azure` | ACR images, Microsoft Entra Workload ID (`azure.workload.identity/client-id` on the ServiceAccount, `azure.workload.identity/use: "true"` on the pods), the application routing ingress (`webapprouting.kubernetes.azure.com`, proxy buffering off for SSE, bodies up to 4 MB), External Secrets from Key Vault (Azure Database for PostgreSQL Flexible Server with `sslmode=require`, Azure Cache for Redis on `rediss://...:6380`, Event Hubs on `:9093` with `SASL_SSL` and `PLAIN`, user `$ConnectionString`, gzip batches and 7 days for the DLT, the most its Standard tier keeps). |
| `k8s/overlays/gcp` | Artifact Registry images, Workload Identity (`iam.gke.io/gcp-service-account`), GCE Ingress with a ManagedCertificate and a BackendConfig per backend (timeout 120s; `/readyz` for the API, `/healthz` for the UI), External Secrets from Secret Manager (Cloud SQL over private IP, with a commented Cloud SQL Auth Proxy sidecar patch; Memorystore with `REDIS_CA_CERT`). Google Managed Service for Apache Kafka on `bootstrap.<cluster>.<region>.managedkafka.<project>.cloud.goog:9092` with `SASL_SSL` and `OAUTHBEARER`: a small native sidecar refreshes a Google access token from the metadata server into a shared in-memory volume every five minutes, and the service reads it on each connection. |

Placeholders are written as `REPLACE_WITH_...` or `<...>`. The cloud infrastructure these overlays expect (cluster, registry, database, cache, Kafka, identities and the runtime secret) is created by the Terraform in [`../../../infra/terraform/`](../../../infra/terraform/), which already lists this project and uses its name as the namespace.

```sh
make k8s-render     # kubectl kustomize for base and every overlay
```

## Testing

```sh
make test                                    # go test ./...  (offline: no servers needed)
go test -race -count=1 ./...                 # what CI runs
make lint                                    # go vet and staticcheck, with and without the integration tag, and gofmt

# integration tests against real PostgreSQL + pgvector, Redis and Kafka
export DATABASE_URL='postgresql://portfolio:portfolio@localhost:5432/ragsearch?sslmode=disable'
export REDIS_URL=redis://localhost:6379/8 KAFKA_BOOTSTRAP_SERVERS=localhost:9092
go test -race -tags integration -count=1 ./...

# the web UI (Node 22)
cd frontend && npm ci && npm run lint && npm run format:check && npm run typecheck && npm test && npm run build
```

All of them pass: **184 offline tests plus 26 subtests** (`go test ./...`), and with the `integration` build tag **26 tests plus 14 subtests** more against PostgreSQL 16 with pgvector 1.0.0, Redis 7 and Kafka 3.9.0 on localhost, 210 tests and 40 subtests in all.

The web UI has **44 Vitest tests in 9 files**, all passing (about 5 seconds), run in jsdom with the API mocked at the network layer by MSW using payloads recorded from this service: the SSE parser, the API client (key header, error bodies, `Retry-After`, unreachable API), the chat reducer, and every screen through the real router (streamed answers and their badges, citation selection, refusals and cache hits, held-back sentences, errors before and after the stream started, a stream that breaks off, an answer cut off by the token limit, document upload with id and title derived from the file, the queued outcome, delete, search options, settings).

What they cover:

- **Unit and component tests**: tokenizer and chunker (heading paths, budgets, overlap, offsets that round-trip to the source text), BM25 and cosine indexes, RRF and MMR, the support gate, the injection scan, the streaming citation gate (sentences split across tokens, citations arriving after the period, out-of-range citations), prompt assembly and budget, OpenAI and Anthropic SSE parsing and retries against `httptest` servers, the semantic cache (including questions that differ only in "not", "above" or a number) and token bucket, configuration validation, JSON Schemas, the worker's retry, DLT, stale, commit, outage and heartbeat logic over the in-memory bus, a Redis that never answers, the evaluation metrics, and the shared store conformance suite against the memory store.
- **API tests** over a real HTTP server: authentication and tenant isolation, the document lifecycle, validation errors, SSE framing and an error event after the stream has started, rate limiting with `Retry-After`, the limiter failing open, readiness, request ids, and a panicking handler counted as a 500.
- **CLI tests**: every command, exit codes, `serve` end to end with a graceful shutdown.
- **Integration tests** (`-tags integration`), each isolated in its own PostgreSQL schema, Redis key prefix, Kafka topics and consumer group, all removed afterwards: the store conformance suite and migrations against pgvector, the use of the HNSW index and the exact rerun for a small tenant; the Redis cache and rate limit (one bucket shared by two limiter instances); topic creation, produce, consume, commit and redelivery of uncommitted records on a real broker, and a publish to a broker that goes silent; the worker over Kafka with a transient failure that is retried, a permanent failure and a poison record that both land in the DLT with their headers, and zero lag at the end; and an end-to-end test that wires the service exactly as production does (`app.New`), submits documents over HTTP in Kafka mode, waits for the worker to index them, and streams a cited answer.

## Results

Everything below was measured by running the code here; the commands are above.

| Measurement | Result |
|---|---|
| Tests | 184 offline tests + 26 subtests; 26 integration tests + 14 subtests; 0 failures |
| Web UI | 44 Vitest tests, 0 failures; production build 391 kB of JavaScript (121 kB gzipped) and 23 kB of CSS |
| Retrieval, hybrid, in memory | R@1 0.895, R@5 0.977, R@10 1.000, MRR@10 0.942, nDCG@10 0.956 |
| Retrieval, hybrid, PostgreSQL + pgvector | R@1 0.802, R@5 0.977, R@10 1.000, MRR@10 0.891, nDCG@10 0.919 |
| Answers (both stores) | 40 of 43 answerable answered, 8 of 8 unanswerable refused, citation validity 1.000 |
| Citation precision / grounded answers | 0.938 / 0.925 in memory; 0.963 / 0.950 on PostgreSQL |
| Answer latency, stand-in generator | p50 0.66 ms, p95 1.8 ms in memory; p50 5.4 ms, p95 6.8 ms on local PostgreSQL |

These are measurements of the pipeline with offline stand-ins on a small synthetic corpus. They show that retrieval, fusion, the gates and the citation checks work as designed; they are not a measure of answer quality with a real model, and latency with a real model is dominated by the model.

## Limitations and next steps

- The default embedder and generator are stand-ins. Real model quality, latency and cost were not measured; `rag_time_to_first_token_seconds` and `rag_llm_tokens_total` are the metrics to watch when a model is switched on.
- The support gate is lexical. It scores the user's own words, so a question phrased only in words the corpus never uses is refused even when the glossary rewrite finds the right chunk (measured: "How many vacation days do I get?" scores 0.13 with the rewrite and is refused, while "How many days of annual leave do I get?" is answered). Scoring with semantic similarity, or crediting glossary expansions, is the next step.
- PostgreSQL keyword ranking uses `ts_rank_cd`, which has no idf; see the evaluation above.
- The in-memory vector index is exact (brute force); it is meant for tests and small corpora. PostgreSQL uses HNSW once the table is big enough for the planner to prefer it; every search that falls back to the exact form reads all vectors of the tenant.
- Amazon MSK IAM authentication (port 9098) is not implemented; the AWS overlay uses SASL/SCRAM. The GCP OAUTHBEARER token sidecar and every cloud overlay were rendered with `kubectl kustomize` but never applied to a real cluster.
- Documents are submitted as text (Markdown or plain). PDF and HTML extraction, per-tenant quotas and document-level access control within a tenant are not implemented.
- `GET /v1/documents` returns the tenant's whole list and is not rate limited (nor are the other `GET` routes); while a document is queued the web UI asks for it every 2 seconds. Pages are the next step before a tenant has many thousands of documents.
- `document.indexed` has no consumer in this service; it is there for downstream systems.

## Project structure

```text
cmd/ragsvc/            CLI and process wiring: serve, worker, migrate, topics, ingest, ask, eval, healthcheck
internal/api/          HTTP routes, SSE, auth, rate limit and metrics middleware
internal/app/          builds the service from configuration (stores, cache, limiter, models, Kafka)
internal/rag/          service layer: submit, index, search, the answer pipeline
internal/retrieve/     hybrid retrieval: weighted RRF and MMR
internal/guard/        support gate, injection scan, streaming citation gate
internal/prompt/       prompt assembly with quoted sources and a token budget
internal/llm/          streaming generators: OpenAI, Anthropic, extractive stand-in
internal/embed/        embedders: hashing stand-in, OpenAI; batched with a worker pool
internal/rewrite/      optional query rewriting (glossary or LLM)
internal/chunk/        heading-aware recursive chunker
internal/index/        in-memory BM25 and cosine indexes
internal/store/        store interface, memstore, pgstore, shared conformance suite
internal/cache/        semantic answer cache (memory, Redis)
internal/ratelimit/    token bucket (memory, Redis Lua)
internal/events/       event types and schemas, Kafka client, indexing worker with retries and DLT
internal/migrate/      embedded SQL migration runner
internal/eval/         retrieval and answer metrics
internal/integration/  end-to-end integration tests
frontend/              Knowledge Chat web UI: React + TypeScript (src/api typed client and SSE parser,
                       src/pages screens, src/test MSW fixtures), nginx template, Dockerfile
migrations/  schemas/  data/corpus/  data/eval/  examples/  k8s/
```

## Built with AI assistance

Every command and number in this README was produced by running the code in this repository locally on the synthetic sample data: the offline and integration tests, the benchmarks, the evaluation in memory and on PostgreSQL, the HTTP walkthrough and the web UI's lint, tests and build, against a local PostgreSQL 16 with pgvector 0.6.0 (the tests also with 1.0.0), Redis 7 and Apache Kafka 3.9.0. Not run here: the Docker image builds (API and web UI), docker compose and any Kubernetes deployment (there was no Docker daemon or cluster; the compose file was checked with `docker compose config` and every kustomize overlay was rendered with `kubectl kustomize`), and any real OpenAI or Anthropic API call.

## License

MIT, see [LICENSE](LICENSE).
