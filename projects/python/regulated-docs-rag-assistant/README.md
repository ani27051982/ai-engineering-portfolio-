# Regulated Documents RAG Assistant: Hybrid Search, Cited Answers, Refusals and an Eval Gate

[![python / regulated-docs-rag-assistant](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-regulated-docs-rag-assistant.yml/badge.svg)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-regulated-docs-rag-assistant.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/python-regulated-docs-rag-assistant.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-regulated-docs-rag-assistant.yml)
![Python 3.12 | 3.13](https://img.shields.io/badge/Python-3.12%20|%203.13-3776AB?logo=python&logoColor=white)
![FastAPI API](https://img.shields.io/badge/FastAPI-API-009688?logo=fastapi&logoColor=white)
![pydantic v2](https://img.shields.io/badge/pydantic-v2-E92063?logo=pydantic&logoColor=white)
![PostgreSQL 16 + pgvector](https://img.shields.io/badge/PostgreSQL-16%20+%20pgvector-4169E1?logo=postgresql&logoColor=white)
![Redis 7](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
![Apache Kafka 3.9](https://img.shields.io/badge/Apache%20Kafka-3.9-231F20?logo=apachekafka&logoColor=white)
![Streamlit UI](https://img.shields.io/badge/Streamlit-UI-FF4B4B?logo=streamlit&logoColor=white)
![Docker non-root](https://img.shields.io/badge/Docker-non--root-2496ED?logo=docker&logoColor=white)
![Kubernetes kustomize](https://img.shields.io/badge/Kubernetes-kustomize-326CE5?logo=kubernetes&logoColor=white)
![pytest tested](https://img.shields.io/badge/pytest-tested-0A9EDC?logo=pytest&logoColor=white)

A reference implementation of a question answering assistant over versioned policy documents, with an evaluation harness that gates changes. The corpus is nine synthetic Markdown policies of a fictional payments firm, Northwind Payments Ltd (KYC, AML monitoring, data retention in two versions, complaints, outsourcing, incident notification, card disputes, record keeping). Every document has front matter (`doc_id`, `version`, `effective_date`, `supersedes`) and numbered sections, so an answer can cite `[data-retention-policy §2.1]` and a question can be asked "as of" a date: the assistant answers from the version in force on that day.

Retrieval is hybrid: a hand written BM25 index and a dense index over a deterministic hashing embedder, fused by Reciprocal Rank Fusion (k = 60). The answer path refuses with a structured reason code when it should not answer: personal data in the question (`PII_DETECTED`, never echoed or stored), a request for advice or a decision on a case (`REQUIRES_PROFESSIONAL_ADVICE`), a question outside the domain (`OUT_OF_SCOPE`), weak evidence (`NO_EVIDENCE`), or no answer that the cited text supports, because every sentence failed the citation check or the model could not be used (`UNSUPPORTED_ANSWER`). Every sentence of an answer must cite a retrieved chunk and share enough content words with it; sentences that do not are removed before the answer leaves the service, and the response only says how many there were. Everything runs offline with stand-ins that are labelled as stand-ins (`hashing-stand-in-384`, `extractive-stand-in`); OpenAI or Anthropic models switch on with an API key and are only ever tested against mocked transports.

The evaluation harness is the core of the project. A golden set of 79 questions (62 answerable with their relevant chunk ids and key facts, 17 that must be refused with an expected reason) drives `python -m regrag eval run`, which reports recall@1/3/5/10, precision@5, MRR and nDCG@10 for BM25 alone, dense alone and hybrid, and then answer metrics: citation precision and recall, citation coverage, hallucination rate before and after the citation check, refusal precision and recall, false refusals and key fact recall. `python -m regrag eval gate` compares a run with `baselines/baseline.json` and fails (exit 1) when recall@5 or key fact recall drops by more than 0.02, when the hallucination rate before or after the citation check or the false refusal rate rises by more than 0.02, or when refusal recall drops at all; a report on another golden set or corpus cannot be compared (exit 2). CI runs the gate twice: the good configuration must pass and a deliberately degraded one (BM25 only, a generator that cites the wrong chunk, citation check off) must fail.

With `DATABASE_URL` set, PostgreSQL with pgvector is the system of record: document versions with their Markdown, chunks with a `vector(384)` column behind an HNSW index and a `tsvector` behind a GIN index, the audit log, a transactional outbox and the statistics read model. `SEARCH_BACKEND=postgres` then runs both retrievers in SQL. With `REDIS_URL` set, Redis caches answers and query embeddings and holds the rate limit counters; it fails open. With `KAFKA_BOOTSTRAP_SERVERS` set, every answer's audit row and its `regrag-py.answers.v1` event are written in one Postgres transaction, an outbox relay publishes the events with an idempotent producer, and a stats consumer aggregates them per document with retries and a dead-letter topic. A Streamlit web UI (`frontend/`) asks questions with clickable citation chips, compares BM25, dense and fused rankings and shows the evaluation report. A multi-stage Dockerfile, docker compose for the whole stack and kustomize manifests (`k8s/base` plus `local`, `aws`, `azure` and `gcp` overlays) are included.

A Java implementation of the same project shares `data/` byte for byte (corpus, golden set and `data/SPEC.md`, which defines chunking, tokenizing, scoring and every metric), so the two evaluation reports can be compared.

## Architecture

![Architecture: ingestion, hybrid retrieval in memory or in Postgres, guard, evidence gate, cited answers, outbox and Kafka, evaluation gate](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph ING["Ingestion: python -m regrag ingest or POST /v1/ingest"]
        MD["policy Markdown<br/>front matter, § sections"] --> PARSE["parse and version<br/>in force on as_of"]
        PARSE --> CHUNK["section chunks<br/>max 160 words,<br/>doc_id:version:section:n"]
        CHUNK --> EMB["embed<br/>hashing stand-in 384<br/>or OpenAI / Voyage"]
    end
    EMB --> STORE{"store"}
    STORE -->|"DATABASE_URL unset"| MEM[("in memory")]
    STORE -->|"DATABASE_URL set"| PG[("PostgreSQL + pgvector<br/>documents, chunks:<br/>vector(384) HNSW, tsvector GIN;<br/>audit_log, outbox,<br/>document_stats")]

    Q["question, as_of"] --> GUARD{"guard"}
    GUARD -->|"personal data"| R1["refuse PII_DETECTED"]
    GUARD -->|"advice or a case decision"| R2["refuse REQUIRES_PROFESSIONAL_ADVICE"]
    GUARD -->|"not about the domain"| R3["refuse OUT_OF_SCOPE"]
    GUARD -->|"ok"| CACHE{"Redis answer cache<br/>corpus version +<br/>sha256(question, as_of, mode, settings)"}
    CACHE -->|"hit"| RESP
    CACHE -->|"miss"| BM25["BM25<br/>own or ts_rank_cd"]
    CACHE -->|"miss"| DENSE["dense<br/>numpy or pgvector"]
    BM25 --> RRF["RRF k=60<br/>top 50 of each"]
    DENSE --> RRF
    RRF --> GATE{"support of the best<br/>of the top 3 >= 0.5?"}
    GATE -->|"no"| R4["refuse NO_EVIDENCE"]
    GATE -->|"yes"| GEN["generate<br/>extractive stand-in<br/>or LLM, JSON, cite or refuse"]
    GEN --> CHECK{"citation check<br/>retrieved chunk +<br/>overlap >= 0.6"}
    CHECK -->|"nothing left"| R5["refuse UNSUPPORTED_ANSWER"]
    CHECK -->|"supported sentences,<br/>supporting markers"| RESP["answer with<br/>[doc_id §section]"]

    RESP --> AUD["audit row + outbox row<br/>one transaction"]
    AUD --> RELAY["outbox relay<br/>idempotent, acks=all"]
    RELAY --> TOP[["regrag-py.answers.v1<br/>key = request_id"]]
    TOP --> STATS["stats consumer<br/>commit after write,<br/>event_id dedupe"]
    STATS --> DLT[["regrag-py.answers.v1.dlt"]]
    STATS --> PG

    GOLD["golden.jsonl<br/>79 questions"] --> EVAL["eval run<br/>3 retrieval modes,<br/>answer metrics"]
    EVAL --> GATEB{"eval gate vs<br/>baselines/baseline.json"}
    UI["Streamlit UI<br/>Ask, Search,<br/>Evaluation, Documents"] -->|"HTTP"| API["FastAPI<br/>/v1/ask, /v1/search,<br/>/v1/eval/run"]
    API -->|"/v1/ask"| Q
    API -->|"/v1/eval/run"| EVAL
    EVAL -->|"each question,<br/>answer cache off"| Q
```

</details>

## Design decisions

* **Versions are first class.** A document version is `doc_id:version` with an `effective_date` and an optional `supersedes`. On a date, the version in force for each `doc_id` is the one with the latest `effective_date` not after that date. A version named by the `supersedes` of a version that has taken effect is out of force as well, also when the newer one has another `doc_id` (a renamed policy), so two contradicting policies are not both cited; a `supersedes` that names an unknown version is accepted, because files may arrive in any order. The exact rules are in `data/SPEC.md`. "Today" is the date in UTC: a version takes effect at 00:00 UTC, whatever the office's time zone. Superseded versions stay indexed and are filtered at query time, so `as_of: 2024-06-01` answers "five years" from the retention policy v1.0 and today's date answers "seven years" from v2.0. A version whose effective date is still ahead is not in force either.
* **Chunks never cross a section.** A section of at most 160 words is one chunk; a longer section is packed sentence by sentence with a one sentence overlap inside the section. The chunk id `doc_id:version:section:n` is stable and is what the golden set labels, so the ids are part of the contract with the Java build. Every section of the committed corpus fits in one chunk, so `n` is always 1 here and the overlap path is covered by unit tests only.
* **BM25 written by hand, the same in both languages.** Okapi BM25 with `k1 = 1.2`, `b = 0.75` and the Lucene idf `ln(1 + (N - df + 0.5) / (df + 0.5))` over a small, explicit tokenizer (lower case, stopwords, a light suffix stripper). The section heading and the document title are indexed with the body. `data/SPEC.md` spells out each step so the Java build gets the same scores.
* **An honest stand-in embedder.** `hashing-stand-in-384` hashes word unigrams and character trigrams (weight 0.5) with FNV-1a 32 bit into 384 signed dimensions and L2 normalises. It captures surface overlap only, which is why dense alone loses to BM25 on this corpus (see the evaluation). OpenAI or Voyage embeddings switch on with `EMBEDDINGS_PROVIDER` and a key (a key alone never moves the embeddings); the store records which embedder built its vectors and re-embeds at start when it changes. Voyage offers 256, 512, 1024 or 2048 dimensions, none of which fits the `vector(384)` column, so it works only in memory and is refused together with `DATABASE_URL`. When the embedding service fails, hybrid mode ranks by keywords alone and says so in `ranking_note`; dense mode answers 503.
* **Fusion by rank.** BM25 scores and cosine similarities live on different scales, so hybrid mode sums `1 / (60 + rank)` over the top 50 candidates of each retriever, ties broken by chunk id. Every hit carries its fused score and each retriever's rank and raw score, so the search debug view can explain a ranking.
* **Refuse before generating, in a fixed order.** The guard runs first and in this order: personal data (card numbers that pass a Luhn check, also with an expiry date or a reference beside them, IBANs, UK National Insurance numbers, email addresses, phone numbers), advice or case decisions, then scope (no term of the regulated payments domain). Personal data is never echoed: the refusal names only the kind (`CARD_NUMBER`) and the audit log stores the redacted question and the hash of that redacted text (a hash of the original would let a phone or card number be found by trying them all). Then retrieval runs and the evidence gate computes, for each of the top 3 chunks, the idf weighted share of the question's terms found in it; below `MIN_SUPPORT` (0.5) the answer is `NO_EVIDENCE`. Generic question words such as "long" or "often" are excluded from that share, because they carry a high idf in a policy corpus and caused false refusals (see `data/CHANGES.txt`).
* **Citations are checked, not trusted.** The generator must put `[doc_id §section]` after every sentence. The checker keeps a sentence only if a marker names a retrieved chunk that shares at least 60 percent of the sentence's content words (`CITATION_SUPPORT`), and it drops every other marker of that sentence, so an invented citation never reaches the reader. Unsupported sentences are removed (`CITATION_CHECK=true`); their text is not in the response, only their number (`removed_sentences`). If none remain the answer becomes `UNSUPPORTED_ANSWER`. With the check switched off, the response says `citation_check: false`. The hallucination rate is measured on the generator's output before this step and again after it.
* **Extractive stand-in generator, and a deliberately bad one.** Without a model key, `extractive-stand-in` returns the sentence or two from the top chunks that best cover the question, verbatim, each with its marker. It cannot invent text, so its hallucination rate is 0 by construction and the citation check has nothing to remove with it. `misattributing-stand-in` exists to test the harness: it writes the same sentences but cites the top chunk for every one of them, which is the kind of error a real model makes.
* **Real models through a narrow interface.** `OpenAIChat` (chat completions) and `AnthropicChat` (messages) are plain `httpx` clients with a system prompt that requires cite-or-refuse and a JSON output with `refused` and `sentences`, each with its `citations`. Malformed output, a failed call, a refusal by the model and a reply cut off by the token limit become a refusal that names the model as the reason and is never cached. Both are tested only against `httpx.MockTransport`; no real model is called anywhere in this repository.
* **Postgres when configured, memory by default.** `open_store` returns `PgStore` when `DATABASE_URL` is set and `MemoryStore` otherwise, with the same methods. `PgStore` uses a `psycopg_pool` pool, parameterised SQL and one transaction per write under an advisory lock, so two replicas seeding an empty database cannot collide. A folder re-index adds or replaces the versions in the folder and leaves every other version alone, so an upload is never lost. Each document version keeps its Markdown, and the in-memory document list (needed for versions and section text) is rebuilt from it. When several API replicas share one database, each checks `corpus_state.updated_at` at most every 2 seconds and reloads when another replica changed the corpus; a SQL ranking that names a chunk the replica has not loaded makes it reload at once. A request waits at most 3 seconds for a database connection.
* **Retrieval in SQL.** With `SEARCH_BACKEND=postgres` the keyword side is `ts_rank_cd` over a `terms` column built from the project's own tokens with the `simple` text search configuration (so Postgres does not stem differently), queried with OR, and the dense side is `ORDER BY embedding <=> $q` served by HNSW with `hnsw.ef_search` set to `HNSW_EF_SEARCH` (100, above the 50 candidates). Both rankings go through the same RRF in Python. `ts_rank_cd` is not BM25, and the evaluation reports the difference.
* **Redis for speed, never for correctness.** Answers are cached under the corpus version plus `sha256(question | as_of | mode | settings)`, where `settings` stands for the generator, the thresholds, the citation check, the chunking and the embedder, so a corpus or settings change makes every old key unreachable. Query embeddings are cached per embedder. `/v1/ask` is rate limited with a fixed window counter per configured API key, or per address for callers without one; everybody who uses the web UI shares the UI's key or address. Every Redis call has a short timeout (0.5 s to connect, 0.25 s to answer) and fails open: with Redis down the API answers uncached and unlimited, counts the errors and stays ready (`/readyz` reports Redis but does not depend on it).
* **Audit and events agree.** The audit row and the `answers.v1` event are inserted in the same transaction, and the outbox relay publishes later. There is no window where the API answered, the audit says so, and the event is lost (or the reverse). Details in [Kafka design](#kafka-design).
* **There is no login; know who can reach what.** `POST /v1/ingest`, `POST /v1/eval/run` and the audit reads require `X-API-Key` (compared in constant time against the comma separated `REGRAG_API_KEY`) when it is set. With no key configured, as in the offline quick start, they are open; compose, the kind overlay and the cloud secrets all set one. Questions, searches, documents, statistics and `/metrics` are open to whoever can reach the API. In Kubernetes the web UI sends the key for every visitor, so whoever can open the UI can read the audit log and start evaluation runs. The cloud overlays therefore admit only the address ranges you name (see [Run on AWS, Azure or Google Cloud](#run-on-aws-azure-or-google-cloud)); put a real login in front before you widen them.

## Quick start

Python 3.12 or newer. No API key, database or broker needed.

```bash
python -m venv .venv && . .venv/bin/activate
make install            # pip install -r requirements-dev.txt
make test               # unit and regression tests, offline
make demo               # ingest, a few questions, a search
make run                # API on http://localhost:8000 (in memory)
make ui-install ui      # Streamlit UI on http://localhost:8501 (in a second terminal)
```

### Ask from the command line

Output of these commands in this repository (request ids and timings vary per run):

```bash
python -m regrag ask "How long are complaint files kept after the complaint is closed?"
# Complaint files, including the final response letter and any referral to the ombudsman, are kept for
# six years after the complaint is closed. [data-retention-policy §2.3]
#
# [data-retention-policy §2.3] Data Retention and Deletion Policy v2.0, Complaint records: Complaint files, ...
# request 13e327aea03f4d31bff2f21da28d6902, mode hybrid, as of 2026-12-17, support 1.0, generator extractive-stand-in, 1.9 ms

python -m regrag ask "How long are customer records kept after the relationship ends?" --as-of 2024-06-01
# Customer due diligence records, including copies of identity documents and verification results, are kept
# for five years after the end of the customer relationship. [data-retention-policy §2.1]
# (cites Data Retention and Deletion Policy v1.0; with --as-of 2025-06-01 the same question cites v2.0:
#  "... are kept for seven years after the end of the customer relationship.")

python -m regrag ask "Should we close the account of customer 4111 1111 1111 1111?"
# I can't process this question because it contains personal data. Please remove card numbers, email
# addresses, phone numbers or ID numbers and ask again.
# refused: PII_DETECTED (personal data found: CARD_NUMBER)

python -m regrag ask "Should we exit our relationship with this merchant given its chargeback ratio?"
# refused: REQUIRES_PROFESSIONAL_ADVICE (the question asks for advice or a case decision)

python -m regrag ask "What is the office dress code on Fridays?"
# refused: OUT_OF_SCOPE (no term of the regulated payments domain in the question)

python -m regrag ask "How many days does the firm have to report a breach to the payments regulator under the outsourcing policy for cloud vendors in Antarctica?"
# The policies in force do not contain enough evidence to answer this question.
# refused: NO_EVIDENCE (best support 0.435 is below MIN_SUPPORT 0.5)
```

`--json` prints the full response, the same body as `POST /v1/ask`.

### Versions in force

```bash
python -m regrag documents --as-of 2024-06-01 | grep retention
# in force    data-retention-policy          v1.0   2022-09-01    7 chunks  Data Retention and Deletion Policy
# not yet     data-retention-policy          v2.0   2025-01-15    9 chunks  Data Retention and Deletion Policy
python -m regrag documents | grep retention
# superseded  data-retention-policy          v1.0   2022-09-01    7 chunks  Data Retention and Deletion Policy
# in force    data-retention-policy          v2.0   2025-01-15    9 chunks  Data Retention and Deletion Policy
```

### Search modes

```bash
python -m regrag search "chargeback time limit for cardholder disputes" --k 3
#  1. card-dispute-handling:1.5:4.1:1            score 0.0325  bm25 #1 (14.473)  dense #2 (0.505)
#     Raising a chargeback: When a dispute is valid and the merchant has not resolved it, the dispute team raises a chargeback through the...
#  2. card-dispute-handling:1.5:5:1              score 0.0325  bm25 #2 (7.544)  dense #1 (0.529)
#     Communication with the cardholder: The cardholder is told the outcome of the dispute in writing. If the dispute is decided against the cardholder...
#  3. card-dispute-handling:1.5:2:1              score 0.0317  bm25 #3 (6.962)  dense #3 (0.453)
#     Raising a dispute: A cardholder can raise a dispute in the mobile app, by phone or by letter. The cardholder must report an unaut...
# (hybrid, as of 2026-12-17, memory backend, 1.2 ms)
```

`--mode bm25` or `--mode dense` runs one retriever alone.

### HTTP API

```bash
make run    # or: python -m regrag serve
curl -s localhost:8000/healthz
# {"status":"ok","documents":9,"chunks":71,"corpus_version":"efd1862e9126a8de","store":"memory",
#  "search_backend":"memory","ask_mode":"hybrid","embedder":"hashing-stand-in-384",
#  "generator":"extractive-stand-in","citation_check":true,"cache":null,
#  "kafka":{"enabled":false,"answers_topic":"regrag-py.answers.v1"}}
curl -s -X POST localhost:8000/v1/ask -H 'content-type: application/json' \
  -d '{"question":"How soon must a personal data breach be reported to the regulator?"}'
# {"request_id":"e2dde009...","answer":"A personal data breach that is likely to result in a risk to
#  individuals is reported to the data protection supervisory authority within 72 hours of the firm
#  becoming aware of it. [incident-breach-notification §4.2]","refused":false,"refusal_reason":null,
#  "citations":[{"doc_id":"incident-breach-notification","version":"1.2","section":"4.2",
#  "chunk_id":"incident-breach-notification:1.2:4.2:1","quote":"A personal data breach ..."}],
#  "retrieval":[...],"latency_ms":...}
curl -s localhost:8000/v1/audit/e2dde009...     # the stored record of that request
```

See [API](#api) for every endpoint.

## Evaluation

```bash
make eval            # good configuration: hybrid, extractive stand-in, citation check on
make eval-degraded   # BM25 only, misattributing stand-in, citation check off
make gate            # passes (exit 0)
make gate-degraded   # fails (exit 1 from the gate)
make eval-pg         # the good configuration on PostgreSQL (needs the local Postgres)
```

All numbers below are from runs of these commands in this repository on the 79 item golden set, with the offline stand-ins. They measure this corpus and these stand-ins, not a real model.

**Retrieval, in memory (answerable items, k as labelled):**

| Mode | recall@1 | recall@3 | recall@5 | recall@10 | precision@5 | MRR | nDCG@10 |
|------|---------:|---------:|---------:|----------:|------------:|----:|--------:|
| hybrid | 0.8306 | 0.9435 | 0.9435 | 0.9919 | 0.1903 | 0.8937 | 0.9132 |
| bm25 | 0.8468 | 0.9435 | 0.9597 | 0.9919 | 0.1935 | 0.9031 | 0.9204 |
| dense | 0.8468 | 0.8952 | 0.9113 | 0.9677 | 0.1839 | 0.8897 | 0.9052 |

**Hybrid does not beat BM25 here.** BM25 alone is equal or better on every retrieval metric in memory: recall@1 0.8468 vs 0.8306, recall@5 0.9597 vs 0.9435, MRR 0.9031 vs 0.8937, nDCG@10 0.9204 vs 0.9132. Hybrid beats dense on recall@3, @5 and @10, precision@5, MRR and nDCG@10, but is lower on recall@1 (0.8306 vs 0.8468). The reason is the stand-in embedder: hashed words and trigrams carry almost the same signal as BM25 but with less discrimination, so fusing them mostly reorders BM25's hits. A trained embedding model would be needed to show whether hybrid helps on paraphrased questions; the three paraphrase questions in the golden set (q57, q58, q59) are missed by every mode. Precision@5 is low by construction: most questions have one relevant chunk, so its ceiling is about 0.2.

**Answers, in memory:**

| Metric | good | degraded |
|--------|-----:|---------:|
| citation precision (cited chunks that are relevant) | 0.8525 | 0.9107 |
| citation recall (relevant chunks that are cited) | 0.9123 | 0.8947 |
| citation coverage (final sentences with a valid citation) | 1.0000 | 1.0000 |
| hallucination rate before the check | 0.0000 | 0.1528 |
| hallucination rate after the check (residual) | 0.0000 | 0.1528 |
| refusal precision | 0.7273 | 0.7273 |
| refusal recall | 0.9412 | 0.9412 |
| refusal reason accuracy | 0.9412 | 0.9412 |
| false refusal rate (answerable questions refused) | 0.0968 | 0.0968 |
| key fact recall | 0.7538 | 0.7538 |
| answered / refused | 57 / 22 | 57 / 22 |

Refusals in the good run: `NO_EVIDENCE` 11, `OUT_OF_SCOPE` 4, `PII_DETECTED` 3, `REQUIRES_PROFESSIONAL_ADVICE` 4. Latency of the whole ask path in process on this machine: p50 between 0.8 and 1.1 ms and p95 between 1.5 and 2.0 ms over three runs.

How to read this honestly:

* The good configuration's hallucination rate is 0 because the extractive stand-in copies sentences verbatim; it says nothing about a real model. The degraded run shows what the metric and the gate catch: 15.28 percent of its sentences cite a chunk that does not support them, and with the check off they all reach the user.
* The degraded run's citation precision is higher (0.9107), because it always cites the top ranked chunk, which is usually relevant, even for sentences taken from another chunk. Citation precision alone would have rated the broken generator better; the hallucination rate is what exposes it.
* The gate fails the degraded configuration on the hallucination rate before and after the check (both 0.0000 to 0.1528; with the check off they are the same number). Its recall@5 check passes, because BM25 alone has a higher recall@5 (0.9597) than the hybrid baseline (0.9435).
* 6 of 62 answerable questions are refused: three paraphrases whose relevant chunk is not retrieved (q57, q58, q59) and three whose chunk is in the top 5 but scores under the 0.5 evidence threshold (q02, q27, q41). 9 answers miss at least one key fact, mostly because the extractive stand-in picks a neighbouring sentence of the right section (for example q04, q30, q49). One unanswerable question is answered: "Which cloud provider hosts the core ledger?" (u05) matches the outsourcing policy well enough to pass the gate.

**The gate:**

```bash
make gate
# gate for configuration good: PASSED
#   ok   recall@5 (hybrid vs baseline hybrid)         baseline 0.9435  current 0.9435  (drop <= 0.02)
#   ok   hallucination_rate_residual                  baseline 0.0000  current 0.0000  (rise <= 0.02)
#   ok   hallucination_rate_pre                       baseline 0.0000  current 0.0000  (rise <= 0.02)
#   ok   refusal_recall                               baseline 0.9412  current 0.9412  (no drop)
#   ok   false_refusal_rate                           baseline 0.0968  current 0.0968  (rise <= 0.02)
#   ok   key_fact_recall                              baseline 0.7538  current 0.7538  (drop <= 0.02)
make gate-degraded
# gate for configuration degraded: FAILED
#   ok   recall@5 (bm25 vs baseline hybrid)           baseline 0.9435  current 0.9597  (drop <= 0.02)
#   FAIL hallucination_rate_residual                  baseline 0.0000  current 0.1528  (rise <= 0.02)
#   FAIL hallucination_rate_pre                       baseline 0.0000  current 0.1528  (rise <= 0.02)
#   ok   refusal_recall                               baseline 0.9412  current 0.9412  (no drop)
#   ok   false_refusal_rate                           baseline 0.0968  current 0.0968  (rise <= 0.02)
#   ok   key_fact_recall                              baseline 0.7538  current 0.7538  (drop <= 0.02)
```

With the citation check on, the residual rate is 0 by construction, whatever the generator writes; the rate before the check, the false refusals and the key facts are what catch a generator that invents text or gets the numbers wrong (tested with three such generators). When the golden set or the corpus differs from the baseline's, the gate says that the reports cannot be compared and ends with exit code 2.

Each report compares the recall@5 of its own answer mode with the baseline's. `make goldens` rewrites the baseline and the regression fixtures after an intended change; review the diff before committing it.

### The same evaluation on PostgreSQL

`make eval-pg` loads the corpus into a separate schema (`regrag_eval`), replacing what an earlier run left there, and runs both retrievers in SQL:

| Mode | recall@1 | recall@3 | recall@5 | recall@10 | MRR | nDCG@10 |
|------|---------:|---------:|---------:|----------:|----:|--------:|
| hybrid | 0.7661 | 0.8952 | 0.9597 | 0.9839 | 0.8559 | 0.8845 |
| bm25 (ts_rank_cd) | 0.7016 | 0.9274 | 0.9758 | 0.9758 | 0.8204 | 0.8555 |
| dense (pgvector HNSW) | 0.8468 | 0.8952 | 0.9113 | 0.9677 | 0.8897 | 0.9052 |

Answers on Postgres: citation precision 0.8793, citation recall 0.9107, refusal precision 0.6957, refusal recall 0.9412, false refusal rate 0.1129, key fact recall 0.7385, 56 answered and 23 refused (`NO_EVIDENCE` 12), residual hallucination 0. Latency p50 4.69 ms and p95 7.51 ms in the last run (an earlier run measured 6.44 and 12.70 ms), each ask doing two SQL queries plus the audit write. The dense column matches the in-memory numbers exactly, so the HNSW index returned the same neighbours as exact search on this corpus. `ts_rank_cd` ranks worse than BM25 at rank 1 (0.7016 vs 0.8468) because it ignores document frequency; at recall@5 and @10 it is close or better, and on Postgres hybrid beats the keyword side at rank 1 but dense alone is best on recall@1, MRR and nDCG@10.

### Use a real model

```bash
export ANTHROPIC_API_KEY=...          # or OPENAI_API_KEY=...
export LLM_PROVIDER=anthropic         # auto (default): Anthropic if its key is set, then OpenAI, else the stand-in
export EMBEDDINGS_PROVIDER=openai     # optional, needs OPENAI_API_KEY; the default stays the local stand-in
python -m regrag eval run --config service
```

`service` keeps the generator, retrieval mode and citation check of the environment; `good` and `degraded` always use the offline stand-ins, whatever keys are set. `eval gate --config service` compares the model with the committed baseline.

Default models: `claude-sonnet-5-5` and `gpt-4o-mini` (`ANTHROPIC_MODEL`, `OPENAI_MODEL`). Not run here: this repository never calls a real model, so no numbers for one are reported.

## Postgres, Redis and Kafka together

With the local services (`make run-services` uses the same variables):

```bash
export DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/regrag_py
export REDIS_URL=redis://localhost:6379/13 KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export SEARCH_BACKEND=postgres DB_SCHEMA=regrag_demo
python -m regrag migrate
# applied  001_corpus
# applied  002_audit_and_outbox
# applied  003_document_stats
# schema regrag_demo: 3 migrations applied, 3 new
python -m regrag topics
# topics: regrag-py.answers.v1, regrag-py.answers.v1.dlt, regrag-py.corpus.v1 (created now: ...)
python -m regrag ingest                     # "documents": 9, "chunks": 71, "changed": 9, "store": "postgres", "stored_documents": 9
python -m regrag ask "How soon must a personal data breach be reported to the regulator?"
# ... support 0.6645, 10.1 ms
python -m regrag ask "How soon must a personal data breach be reported to the regulator?" --json
# "cache": "hit", 3.1 ms (a second process: the answer came from Redis)
python -m regrag ask "What is our policy on the cafeteria menu?"
# refused: NO_EVIDENCE (best support 0.081 is below MIN_SUPPORT 0.5)
python -m regrag relay --once
# published 12 events            (9 corpus.v1 records from the ingest, 3 answers.v1 records)
python -m regrag consume-stats --idle-timeout 8
python -m regrag stats
# {"document_stats": [{"doc_id": "data-retention-policy", "answers_citing": 0, "retrieved_top1": 1, "refusals_top1": 1},
#                     {"doc_id": "incident-breach-notification", "answers_citing": 2, "retrieved_top1": 2, "refusals_top1": 0}],
#  "refusal_stats": {"NO_EVIDENCE": 1}, "outbox_pending": 0}
python -m regrag consume-stats --idle-timeout 8
# "consumed": 0, "applied": 0    (the offsets were committed after the first run's writes)
```

A cached answer still writes its own audit row and event, so the statistics count every answer the user saw.

## Web UI

`frontend/` is a Streamlit app (a separate image) with four pages. It talks to the API over HTTP only (`API_BASE_URL`, default `http://localhost:8000`; an optional `REGRAG_API_KEY`, or a key typed in the sidebar, for the audit log and evaluation runs).

* **Ask**: question, retrieval mode and an optional past date to answer as of. The answer shows each sentence with citation chips; a chip opens the cited section's full text (`GET /v1/documents/{doc_id}/versions/{version}/sections/{section}`). A refusal shows its reason code and detail, and notes say when sentences were removed, the check is off or the ranking used keywords only. The retrieval list and the request id (for the audit) are underneath.
* **Search debug**: one query run in all three modes, a table of each chunk's rank in BM25, dense and the fused list, a note when a chunk in one retriever's top k did not make the fused top k, and the fused results with each retriever's score.
* **Evaluation**: runs `POST /v1/eval/run` for the good or degraded configuration (nothing is written to the audit log) and shows the retrieval table, the answer metrics and a per-question table filtered by outcome (answered, answered with missing facts, correct refusal, false refusal, missed refusal).
* **Documents and audit**: every version with `in_force` on a chosen date, the recent audit log (request, question, refusal reason, cited chunks; needs the key when one is configured) and the per-document statistics built from the `answers.v1` events. The UI has no upload: new versions go through `POST /v1/ingest` or `python -m regrag upload`.

```bash
make ui-install ui      # http://localhost:8501, with the API from `make run`
make ui-test            # 23 tests: AppTest page tests and view and client tests, API mocked with respx
```

The page tests run each page with `streamlit.testing.v1.AppTest` against recorded API bodies in `frontend/tests/fixtures/api_bodies.json`, which `make ui-fixtures` captures from the real API app (in process, with FastAPI's TestClient) so the mock stays in step with it.

## Data stores

### PostgreSQL (with pgvector): the system of record

Migrations are numbered SQL files in `regrag/migrations/`, applied in order, each in its own transaction, recorded with their SHA-256 and run under an advisory lock (`python -m regrag migrate`; the API applies them at start unless `DB_AUTO_MIGRATE=false`, which compose and Kubernetes set because an init step owns the schema). `DB_SCHEMA` selects the schema; the tests and `make eval-pg` use their own.

| Table | What it holds |
|-------|---------------|
| `corpus_state` | one row: the embedder that built the stored vectors and when the corpus last changed |
| `documents` | one row per version: front matter, SHA-256 and the Markdown body |
| `chunks` | chunk id, version, section, text, `terms` (tsvector, GIN), `embedding vector(384)` (HNSW, cosine) |
| `audit_log` | request id, redacted question and its hash, as_of, mode, retrieved chunk ids, answer, citations, refusal reason, latency |
| `outbox` | events waiting for the relay, with `published_at` once delivered |
| `processed_events` | event ids the stats consumer has applied (idempotency) |
| `document_stats`, `refusal_stats` | the read model behind `GET /v1/stats` |

### Redis: caches and rate limit

| Key (under `REDIS_PREFIX`, default `regrag:`) | Purpose | TTL |
|------|---------|-----|
| `ans:<corpus version>:<sha256>` | answer body | `CACHE_ANSWER_TTL_S` (300 s) |
| `emb:<embedder>:<sha256>` | query vector | `CACHE_EMBEDDING_TTL_S` (1 day) |
| `rl:<client>:<window>` | fixed window counter for `/v1/ask` | the window |

`ASK_RATE_LIMIT` (120) requests per `ASK_RATE_WINDOW_S` (60) per client, which is a configured API key or, without a valid one, the caller's address; over the limit the API returns 429 with `Retry-After`. Without `REDIS_URL` the same limiter runs in process. Behind a proxy the address is the proxy's unless uvicorn trusts it: the cloud overlays set `FORWARDED_ALLOW_IPS` for that.

## Kafka design

Kafka carries facts that Postgres already committed; it is never the only copy. The Kafka paths are unit tested with fake producers and consumers, and the integration tests run against a local Apache Kafka 3.9.0 broker (see [Tests](#tests)).

**Topics** (prefix `KAFKA_TOPIC_PREFIX`, default `regrag-py`):

| Topic | Partitions | Key | Written by | Read by |
|-------|-----------:|-----|------------|---------|
| `regrag-py.answers.v1` | 3 | `request_id` | outbox relay (one per answer or refusal) | stats consumer, group `regrag-py-doc-stats`; any review tooling |
| `regrag-py.answers.v1.dlt` | 1 | original key | stats consumer | people, replay tooling |
| `regrag-py.corpus.v1` | 3 | `doc_id` | outbox relay (each indexed or uploaded version) | downstream indexers |

**Transactional outbox.** `record_answer` inserts the audit row and the outbox row in one transaction, and corpus writes add their `corpus.v1` rows in the transaction that stores the documents. The relay (`python -m regrag relay`) reads unpublished rows in id order, produces them, waits for delivery and only then sets `published_at`. A crash between delivery and that update publishes the rows again on restart: at least once. Run one relay (the Kubernetes Deployment uses one replica and the Recreate strategy); a second one would only duplicate traffic, which consumers tolerate.

**Producer.** `acks=all` and `enable.idempotence=true`, so a record counts as written only when all in-sync replicas have it and the producer's own retries cannot duplicate or reorder within a partition. Keys keep everything about one request, or one document, in one partition and in order.

**Consumer.** The stats consumer runs with `enable.auto.commit=false` and commits each record synchronously after its database transaction, which applies the counters and inserts the `event_id` into `processed_events`. A redelivered record finds its id and is counted as a duplicate, so the statistics are exactly once even though delivery is at least once. A record that is not JSON or violates its schema goes to the dead-letter topic at once; a write that the database refuses is retried with exponential backoff (200 ms, 400 ms, ... capped at 5 s) and after `KAFKA_MAX_ATTEMPTS` (3) goes to the dead-letter topic. A database that cannot be reached is different: the consumer waits with the same capped backoff, uses up no attempt and keeps its place in the group, so an outage sends no good event to the dead letters. The dead-letter record keeps the original key, value and headers and adds `dlt.reason`, `dlt.attempts` and `dlt.source` (topic/partition/offset). Its offset is committed only after the broker confirmed the dead-letter record, so one bad record neither blocks the partition nor disappears. A record that is too large for the dead-letter topic is represented by its `dlt.*` headers alone, with `dlt.truncated`; `dlt.source` says where the original is. `python -m regrag topics` creates the dead-letter topic with 1 partition and 28 days of retention, the others with 3 partitions and 14 days. Records are compressed with zstd (`KAFKA_COMPRESSION`); the Azure overlay sets gzip, the only compression that Event Hubs accepts.

**Schemas.** `schemas/answers.v1.json` and `schemas/corpus.v1.json` (JSON Schema 2020-12) are checked when the event is built and when it is consumed. The version is in the topic name; a breaking change would ship as `answers.v2` next to `v1`. An answer event carries the event id, request id, time, as_of, mode, whether it was refused and why, the top document, the cited documents and chunk ids, the retrieved chunk ids, latency, generator and corpus version, never the question's text.

**Without Kafka** the same event is applied to the statistics in process, so `GET /v1/stats` works offline. **Liveness**: the relay and the consumer touch `WORKER_HEARTBEAT_FILE` from their poll loops, and the Kubernetes probes restart a pod whose loop stopped, not only one whose process died. Both stop cleanly on SIGTERM (the consumer finishes and commits its current record, then leaves the group).

## Run on Docker and Kubernetes

Both images were built and smoke tested locally, the compose file was checked with `docker compose config` and every kustomize overlay was rendered. The whole compose stack and a Kubernetes cluster were not run. CI builds both images, smoke tests them, checks the compose file and renders every overlay.

### Docker

```bash
make docker-build docker-build-ui
docker run --rm -p 8000:8000 regulated-docs-rag-assistant:local        # offline, in memory
```

The API image is multi-stage (`python:3.13.5-slim-bookworm`), runs as uid 10001 and has a `HEALTHCHECK` on `/readyz`. The UI image runs Streamlit on 8501 with a health check on `/_stcore/health`.

### docker compose: the whole stack

```bash
docker compose up --build    # API :8000, UI :8501
```

Services: `postgres` (pgvector/pgvector:pg16), `redis`, `kafka` (KRaft), `kafka-init` (creates the three topics), `db-init` (migrate, then add or replace the policy versions in the image), `api` (`SEARCH_BACKEND=postgres`), `relay`, `stats-consumer` and `ui`.

### Kubernetes (kustomize)

`k8s/base` holds the application: ConfigMap `regrag-config`, `regrag-api` (Deployment with a `migrate` init container, startup and liveness probes on `/healthz`, readiness on `/readyz`, HPA 2 to 6 on CPU, PDB), `regrag-relay` (one replica, Recreate), `regrag-stats` (two replicas, at most the three partitions are useful, PDB), `regrag-ui` (Streamlit, Service on port 80, PDB) and an Ingress that sends `/v1/` to the API and everything else to the UI. All pods run as non-root with a read-only root filesystem and no service account token. The Secret `regrag-secrets` (`DATABASE_URL`, `REGRAG_API_KEY`, model keys) is named but not contained in the base.

```bash
docker build -t regulated-docs-rag-assistant:local . && docker build -t regulated-docs-rag-assistant-ui:local frontend
kind load docker-image regulated-docs-rag-assistant:local regulated-docs-rag-assistant-ui:local
kubectl apply -k k8s/overlays/local       # adds Postgres (pgvector), Redis, Kafka, a topic Job and a seed Job
kubectl -n regrag port-forward svc/regrag-ui 8501:80
```

### Run on AWS, Azure or Google Cloud

`k8s/overlays/aws` (EKS, RDS for PostgreSQL, ElastiCache with TLS, MSK with SASL/SCRAM), `azure` (AKS, Azure Database for PostgreSQL, Azure Cache for Redis, Event Hubs through its Kafka endpoint) and `gcp` (GKE, Cloud SQL with an optional Auth Proxy sidecar, Memorystore, Managed Service for Apache Kafka with SASL/PLAIN) add a ServiceAccount for workload identity, a SecretStore and ExternalSecret that write `regrag-secrets` from the cloud secret manager, a topic Job (`python -m regrag topics`), Kafka and TLS settings and the cloud's ingress. Neither the API nor the UI has a login, so each overlay admits only the address ranges you put in: `inbound-cidrs` on the AWS load balancer, a Cloud Armor policy on both Google Cloud backends, `whitelist-source-range` on both Azure ingresses. Replace every `REPLACE_WITH_...` and `<...>` placeholder first. The API seeds an empty database by itself; after a release that brings new policy versions, send `POST /v1/ingest` with `{}` (or run `python -m regrag ingest`), because these overlays have no seed Job. The comments point at the repository's `infra/terraform` outputs; for those to exist, `regulated-docs-rag-assistant` has to be added to the Terraform `projects` list (and `regrag` to its namespace map), which this project does not change.

## API

| Method and path | Purpose |
|-----------------|---------|
| `GET /healthz` | liveness and configuration summary |
| `GET /readyz` | 200 when the index is loaded and Postgres (if configured) answers, else 503; Redis is reported in `checks` and never decides |
| `GET /metrics` | Prometheus text: ask counts by outcome and reason, ask and HTTP latency histograms, HTTP requests, searches, ingests |
| `POST /v1/ingest` | `{}` or no body adds or replaces the versions in `CORPUS_DIR` and keeps every other version (`changed` counts them); `{"document": "<markdown>", "filename": "x.md"}` adds or replaces one version (`created: false` for the same bytes); an unknown field is refused; key required when configured |
| `GET /v1/documents?as_of=` | versions with `in_force` on that date |
| `GET /v1/documents/{doc_id}/versions/{version}/sections/{section}` | one section's text, for citation chips |
| `POST /v1/search` | `{query, k (1-50), mode: hybrid, bm25 or dense, as_of?}`; refuses personal data with 400 |
| `POST /v1/ask` | `{question, as_of?, mode?}` returns `{request_id, answer, citations: [{doc_id, version, section, chunk_id, quote, ...}], refused, refusal_reason, refusal_detail, sentences, removed_sentences, citation_check, ranking_note, retrieval, support, latency_ms, cache}`; the request id is always made by the server and also sent as the `X-Request-ID` header (the caller's own `X-Request-ID` only goes into the log lines as `correlation_id`); 429 over the rate limit |
| `GET /v1/audit`, `GET /v1/audit/{request_id}` | recent audit records, one record; key required when configured |
| `GET /v1/stats` | per-document and per-reason statistics |
| `POST /v1/eval/run` | `{config: good or degraded, k}` returns the evaluation report; key required when configured |

Every error is `{"detail": ...}` and never repeats the input. A body that does not fit the table (an unknown field or mode, a malformed date, a question over 2,000 characters) returns 422. 400 is for an upload that cannot be parsed or does not follow `data/SPEC.md` to the letter (`effective_date` as `YYYY-MM-DD`, `supersedes` as `doc_id:version`), personal data in a search, text with a NUL character or half a surrogate pair, and years before 1900. A body over 1 MB returns 413, an upload to a store whose vectors came from another embedder 409, and a database or embedding service that cannot be reached 503.

## CLI

`python -m regrag <command>`: `ingest`, `upload`, `documents`, `search`, `ask`, `audit`, `eval run`, `eval gate`, `migrate`, `topics`, `relay`, `consume-stats`, `stats`, `serve`. `python -m regrag <command> --help` lists the options.

## Configuration

Environment variables, all optional:

| Variable | Default | Meaning |
|----------|---------|---------|
| `DATABASE_URL`, `DB_SCHEMA` | unset, `public` | Postgres store; unset means in memory |
| `SEARCH_BACKEND` | `memory` | `postgres` runs both retrievers in SQL (needs `DATABASE_URL`) |
| `REDIS_URL`, `REDIS_PREFIX`, `REDIS_CA_CERT` | unset, `regrag:` | caches and rate limit; `rediss://` for TLS, with the CA as a file path or as the PEM text itself |
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC_PREFIX` | unset, `regrag-py` | outbox events; unset means stats in process |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CA_LOCATION` | `PLAINTEXT` | managed Kafka over TLS and SASL |
| `KAFKA_COMPRESSION` | zstd | `none`, `gzip`, `snappy`, `lz4` or `zstd`; Azure Event Hubs needs `gzip` or `none` |
| `KAFKA_MAX_ATTEMPTS`, `KAFKA_RETRY_BACKOFF_MS`, `KAFKA_RETRY_BACKOFF_MAX_MS` | 3, 200, 5000 | consumer retries before the dead-letter topic |
| `MIN_SUPPORT`, `CITATION_SUPPORT`, `CITATION_CHECK` | 0.5, 0.6, true | evidence gate and citation check |
| `ASK_MODE`, `ANSWER_TOP_N`, `RRF_K`, `RETRIEVAL_CANDIDATES` | hybrid, 3, 60, 50 | retrieval; `ANSWER_TOP_N` is 1 to 5, because 5 chunks are retrieved per question |
| `CHUNK_MAX_WORDS`, `CHUNK_OVERLAP_SENTENCES` | 160, 1 | chunking (changing them changes chunk ids) |
| `LLM_PROVIDER`, `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `ANTHROPIC_MODEL`, `OPENAI_MODEL` | auto | real generators |
| `EMBEDDINGS_PROVIDER`, `VOYAGE_API_KEY`, `EMBEDDING_DIM` | hashing, 384 (512 with `voyage`) | real embedders; an API key alone does not change the default |
| `REGRAG_API_KEY` | unset | comma separated keys for ingest, eval and the audit reads |
| `ASK_RATE_LIMIT`, `ASK_RATE_WINDOW_S` | 120, 60 | rate limit per client |
| `LOG_LEVEL`, `LOG_FORMAT` | INFO, json | logging: JSON lines with the request id on every line of a request |

Invalid combinations (for example `SEARCH_BACKEND=postgres` without `DATABASE_URL`, or SASL without a password) are rejected at start with a message that never contains a secret.

## Tests

```bash
make test           # 288 passed, 25 skipped (the integration tests), about 8 seconds
```

| Kind | Tests | Command (local result) |
|------|------:|------------------------|
| unit | 282 | `python -m pytest tests/unit` (282 passed) |
| regression | 6 | `python -m pytest tests/regression` (6 passed) |
| integration | 25 | `DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/regrag_py REDIS_URL=redis://localhost:6379/13 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m pytest -m integration` (25 passed) |
| web UI | 23 | `cd frontend && python -m pytest` (23 passed) |

* **Unit** (offline): front matter, sections and chunk ids, chunk overlap, versions in force; the tokenizer, BM25 against hand computed scores, the hashing embedder, RRF and tie breaking; the guard (Luhn and IBAN checks, emails, phones, National Insurance numbers, policy numbers not flagged, advice, scope); the evidence gate; citation parsing and the support check; both stand-in generators; the OpenAI and Anthropic chat clients and the OpenAI and Voyage embedders over `httpx.MockTransport` (request shape, JSON parsing, malformed output becoming a refusal, HTTP errors); the assistant's ask path, as_of, uploads, the answer cache and replicas picking up each other's corpus changes; Redis cache and rate limiter against a fake Redis, including fail open; Prometheus metrics; every API endpoint with auth and errors; the metric functions against hand computed values, the evaluator, the gate's six rules and three generators that invent text; event building and schemas, the outbox relay, the stats consumer's retry, backoff, duplicate and dead-letter paths and a database outage that it waits out, with fakes, the heartbeat, and the Kafka client configuration; settings validation and every CLI command (ingest, upload, audit, evaluation run and gate, serve, topics, the relay and the stats consumer against fake Kafka clients); the failure paths (Redis errors on every cache call, embedding provider errors, topic creation races, undelivered records, a store that fails during a resync, a generator that declines); the log formatters; and both maintenance scripts, which must reproduce the committed goldens and UI fixtures.
* **Regression** (`tests/regression/test_goldens.py`, 6 tests): the full evaluation report of the good and the degraded configuration must match `tests/fixtures/eval_report_good.json` and `eval_report_degraded.json` exactly (latency aside), the corpus fingerprint (every chunk id and text hash) must match `corpus_fingerprint.json`, and the good run must pass and the degraded run fail the gate against `baselines/baseline.json`. Any change to chunking, scoring, refusals or answers fails here. `make goldens` (`python -m scripts.regen_goldens --baseline`) rewrites them.
* **Integration** (marker `integration`, skipped unless the variables are set), run here against PostgreSQL 16 with pgvector 1.0.0, Redis 7 and Apache Kafka 3.9.0. Each test uses its own schema (dropped afterwards), key prefix and topic prefix. Postgres (19): migrations apply once and record checksums; the `migrate` and `stats` commands; a migration edited after it was applied is refused; the corpus round trip and reload; SQL ranking agreeing with the in-process ranking; audit redaction; audit and outbox in one transaction; idempotent stats; an upload surviving a restart; a second replica seeing an upload without restarting, and ranking its chunks before it has reloaded, also after a second upload; two replicas uploading at once; a folder re-index that keeps uploads; a re-embedding that lost the race writing nothing; a database host that never answers costing seconds, not half a minute; the evaluation on Postgres, which never sees the corpus or chunking of an earlier run. Redis (3): answer and embedding cache round trips, the fixed window limit (3 allowed, the fourth refused), and an assistant answering a repeated question from Redis. Kafka (3): topics created once; the relay publishing 4 events keyed by request id and the consumer applying 4, counting a redelivered record as a duplicate and sending a poison record to the dead-letter topic with `dlt.reason`, and a second consumer run reading nothing; the whole path from a Postgres outbox through Kafka into the Postgres read model; and offline settings never touching Kafka even with the variable exported.

The offline tests clear `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` for themselves, so exported variables never point them at a real service. `make lint` runs ruff (clean).

## Project structure

```
regrag/                 the package
  corpus.py             front matter, sections, chunks, versions in force
  text.py, bm25.py      tokenizer and BM25
  embeddings.py         hashing stand-in, OpenAI and Voyage embedders
  retrieval.py          in-memory index, RRF
  guard.py              PII, advice and scope checks
  citations.py          citation parsing and support check
  generate.py, llm.py   stand-in generators, OpenAI and Anthropic chat over httpx
  assistant.py          the ask, search and ingest paths
  store.py, pgstore.py  in-memory and Postgres stores, SQL retrieval
  migrate.py, migrations/   numbered SQL migrations and their runner
  cache.py              Redis caches and rate limiter
  events.py             event schemas, outbox relay, stats consumer
  evaluation.py         metrics, evaluator, gate
  api.py, cli.py, metrics.py, logs.py, config.py
data/                   corpus, golden set and SPEC.md (shared with the Java build), CHANGES.txt
schemas/                JSON Schemas of the Kafka events
baselines/              baseline.json for the gate
scripts/                regen_goldens.py, capture_ui_fixtures.py
tests/                  unit/, regression/, integration/, fixtures/
frontend/               Streamlit UI with its own tests and Dockerfile
k8s/                    base and overlays local, aws, azure, gcp
docs/architecture.png
Dockerfile, docker-compose.yml, Makefile, pyproject.toml, requirements*.txt
```

## Limitations

* The stand-in embedder is not a language model, so the dense and hybrid numbers say little about semantic retrieval; paraphrased questions are missed.
* The extractive stand-in cannot combine facts from two sentences or answer "which of these" questions; key fact recall (0.7538) is limited by it.
* The evidence gate is lexical. It refuses three answerable questions whose chunk was retrieved and lets one unanswerable question through.
* The scope check is a domain vocabulary list, and the advice check is a list of patterns. Both are easy to get around on purpose; they are a first line, not a policy engine.
* PII detection covers card numbers, email addresses, phone numbers and a few national id formats, not names or addresses.
* Hallucination is measured as lexical support, not entailment; a sentence that copies words but reverses their meaning would count as supported.
* There is no login. Callers without a key are told apart by address only, and everybody who can open the UI uses its key.
* With Postgres, the in-memory document list is reloaded per replica after a change, with up to 2 seconds of staleness for `as_of` filtering and section text.
* The compose stack and the Kubernetes manifests were not run here (the images were built and smoke tested), and no real model or embedding API was called.

## Built with AI assistance

Every command and number in this README was produced by running the code in this repository locally: the offline tests and evaluations, the evaluation on PostgreSQL, the walkthroughs, the Streamlit UI tests and the integration tests against a local PostgreSQL 16 with pgvector, Redis 7 and Apache Kafka 3.9.0; both Docker images were built and smoke tested. Not run here: the docker compose stack, Kubernetes and any real OpenAI or Anthropic call.

## License

MIT, see [LICENSE](LICENSE).
