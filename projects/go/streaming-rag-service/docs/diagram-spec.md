# Architecture diagram specification

This file describes `docs/architecture.png`, which is drawn separately from this spec. The
layout is five horizontal bands, read top to bottom. Each band holds at most five boxes. Each box
has a bold name and two to four short lines. Arrows carry the label given in the arrow list.

Colours: entry points in grey, ingestion in teal, the answer pipeline in blue, guardrails in red,
stores in green, Kafka in purple, models in orange. Rounded rectangles for processes, cylinders
for stores, a double-bordered box for each Kafka topic.

## Band 1: Entry points

| Box | Lines |
|-----|-------|
| HTTP API (Go net/http) | X-API-Key selects the tenant<br>/v1/documents, /v1/search, /v1/ask<br>/v1/ask/stream (Server-Sent Events)<br>/healthz, /readyz, /metrics |
| Rate limiter | token bucket per tenant<br>one Lua script in Redis, server clock<br>429 with Retry-After; fails open |
| ragsvc CLI | ingest, ask, eval<br>migrate, topics<br>serve, worker, healthcheck |
| Evaluation | 51 labelled questions (43 answerable)<br>R@k, MRR, nDCG per configuration<br>answers, refusals, citation checks |

## Band 2: Ingestion

| Box | Lines |
|-----|-------|
| Submit | validate, content hash (SHA-256)<br>identical content: no-op<br>sync: index now; kafka: row queued, 202 |
| `rag.document.submitted` | key = tenant/doc_id, 3 partitions<br>JSON Schema v1, idempotent producer, acks=all |
| Indexing worker (group `rag-indexer`) | validate, index, publish, then commit<br>4 attempts with exponential backoff; waits out an outage of the store<br>stale and already-indexed records skipped |
| `rag.document.indexed`, `rag.document.submitted.dlt` | indexed: key = tenant/doc_id, 3 partitions<br>DLT: 1 partition, 28 days<br>headers: dlt-reason, error type, attempts, original offset |
| IndexDocument | heading-aware chunks (180 tokens, overlap 30)<br>batched embeddings, worker pool<br>replace chunks, bump corpus revision |

## Band 3: Answer pipeline

| Box | Lines |
|-----|-------|
| Semantic cache | key: tenant + corpus revision<br>cosine >= 0.95, same request fingerprint, same question<br>hit replays the answer as a stream |
| Query rewrite (optional) | off, glossary stand-in or LLM<br>retrieval query only, validated |
| Hybrid retrieval | keyword (BM25 or ts_rank_cd) + vector<br>40 candidates each, weighted RRF (k 60)<br>optional MMR (lambda 0.7), metadata filters |
| Prompt | sources quoted in `<source>` elements<br>token budget 2000<br>untrusted sources marked or dropped |
| Generator (streaming) | extractive stand-in (not a model)<br>OpenAI Chat Completions, Anthropic Messages<br>plain HTTP + SSE, retries before the body |

## Band 4: Guardrails

| Box | Lines |
|-----|-------|
| Injection scan | 8 patterns: override, role change,<br>prompt exfiltration, chat markup, tag escape<br>INJECTION_POLICY quote or drop |
| Support gate | idf-weighted coverage of the question's terms<br>below MIN_SUPPORT 0.45: refuse<br>runs before any model call |
| Citation gate | buffers each sentence until complete<br>releases it only with a valid [n]<br>dropped sentences reported |
| SSE stream | retrieval, token..., citations, done<br>error event after the stream started<br>client disconnect cancels the model call |

## Band 5: Stores and deployment

| Box | Lines |
|-----|-------|
| PostgreSQL + pgvector | tenants, documents, chunks, index_meta<br>HNSW (cosine), tsvector GIN, metadata GIN<br>embedded migrations, advisory lock |
| In-memory store | BM25 + exact cosine<br>optional JSON snapshot<br>tests, evaluation, demos |
| Redis | `rag:cache:<tenant>:r<rev>` answer lists<br>`rag:rl:<tenant>` token buckets |
| Kubernetes | API (HPA 2 to 6) and worker Deployments<br>migrate init container, PDBs, non-root, read-only<br>overlays: kind, EKS, AKS, GKE |

## Arrows

- HTTP API -> Rate limiter: "every write and answer request"
- Rate limiter -> Redis: "token buckets"
- HTTP API -> Submit: "POST /v1/documents"
- ragsvc CLI -> Submit: "ingest"
- Submit -> IndexDocument: "INGEST_MODE=sync"
- Submit -> `rag.document.submitted`: "INGEST_MODE=kafka"
- `rag.document.submitted` -> Indexing worker: "consume, rebalances blocked while processing"
- Indexing worker -> IndexDocument: "same code as the sync path"
- Indexing worker -> `rag.document.indexed`, `rag.document.submitted.dlt`: "ack, then commit the offset"
- IndexDocument -> PostgreSQL + pgvector / In-memory store: "chunks + vectors, revision + 1"
- HTTP API -> Semantic cache: "POST /v1/ask, /v1/ask/stream"
- Semantic cache -> Redis: "LRANGE, LPUSH + LTRIM + EXPIRE"
- Semantic cache -> Query rewrite -> Hybrid retrieval: "miss"
- Hybrid retrieval -> PostgreSQL + pgvector / In-memory store: "keyword and vector search in parallel"
- Hybrid retrieval -> Injection scan -> Prompt: "top k sources"
- Prompt -> Support gate: "sources shown to the model"
- Support gate -> SSE stream: "refusal, no model call"
- Support gate -> Generator: "pass"
- Generator -> Citation gate -> SSE stream: "tokens"
- Evaluation -> Hybrid retrieval and Citation gate: "same pipeline as the API"

## Footer

Measured locally on the synthetic 35-document corpus with offline stand-ins: hybrid retrieval
R@5 0.977 and MRR@10 0.942 in memory (0.977 and 0.891 on PostgreSQL + pgvector); 40 of 43
answerable questions answered, 8 of 8 unanswerable refused, citation validity 1.000.
