# Regulated Documents RAG Assistant (Java): Hybrid Search, Cited Answers, Refusals and an Eval Gate

[![java / regulated-docs-rag-assistant](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-regulated-docs-rag-assistant.yml/badge.svg)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-regulated-docs-rag-assistant.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/java-regulated-docs-rag-assistant.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-regulated-docs-rag-assistant.yml)
![Java 21](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot 3.4](https://img.shields.io/badge/Spring%20Boot-3.4-6DB33F?logo=springboot&logoColor=white)
![Maven build](https://img.shields.io/badge/Maven-build-C71A36?logo=apachemaven&logoColor=white)
![PostgreSQL 16 + pgvector](https://img.shields.io/badge/PostgreSQL-16%20+%20pgvector-4169E1?logo=postgresql&logoColor=white)
![Redis 7](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
![Apache Kafka 3.9](https://img.shields.io/badge/Apache%20Kafka-3.9-231F20?logo=apachekafka&logoColor=white)
![React 19](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)
![TypeScript 5](https://img.shields.io/badge/TypeScript-5-3178C6?logo=typescript&logoColor=white)
![Docker non-root](https://img.shields.io/badge/Docker-non--root-2496ED?logo=docker&logoColor=white)
![Kubernetes kustomize](https://img.shields.io/badge/Kubernetes-kustomize-326CE5?logo=kubernetes&logoColor=white)
![JUnit 5](https://img.shields.io/badge/JUnit-5-25A162?logo=junit5&logoColor=white)
![Vitest UI tests](https://img.shields.io/badge/Vitest-UI%20tests-6E9F18?logo=vitest&logoColor=white)

A Java 21 and Spring Boot 3.4 implementation of a question answering assistant over versioned policy documents, with an evaluation harness that gates changes. The corpus is nine synthetic Markdown policies of a fictional payments firm, Northwind Payments Ltd (KYC, AML monitoring, data retention in two versions, complaints, outsourcing, incident notification, card disputes, record keeping). Every document has front matter (`doc_id`, `version`, `effective_date`, `supersedes`) and numbered sections, so an answer can cite `[data-retention-policy §2.1]` and a question can be asked "as of" a date: the assistant answers from the version in force on that day.

Retrieval is hybrid: a hand written BM25 index and a dense index over a deterministic hashing embedder, fused by Reciprocal Rank Fusion (k = 60). The answer path refuses with a structured reason code when it should not answer: personal data in the question (`PII_DETECTED`, never echoed or stored), a request for advice or a decision on a case (`REQUIRES_PROFESSIONAL_ADVICE`), a question outside the domain (`OUT_OF_SCOPE`), weak evidence (`NO_EVIDENCE`), or an answer whose sentences all failed the citation check (`UNSUPPORTED_ANSWER`). Every sentence of an answer must cite a retrieved chunk and share enough content words with it; sentences that do not are removed before the answer leaves the service, and the response gives only their number. Everything runs offline with stand-ins that say they are stand-ins (`hashing-stand-in-384`, `extractive-stand-in`); OpenAI or Anthropic chat models switch on with an API key and are only ever tested against a fake HTTP transport.

The evaluation harness is the core of the project. A golden set of 79 questions (62 answerable with their relevant chunk ids and key facts, 17 that must be refused with an expected reason) drives `java -jar app.jar eval run`, which reports recall@1/3/5/10, precision@5, MRR and nDCG@10 for BM25 alone, dense alone and hybrid, and then answer metrics: citation precision and recall, citation coverage, hallucination rate before and after the citation check, refusal precision and recall, false refusals and key fact recall. `eval gate` compares a run with `baselines/baseline.json` and exits 1 when recall@5 or key fact recall drops by more than 0.02, the hallucination rate (before or after the citation check) or the false refusal rate rises by more than 0.02, or refusal recall drops at all; it exits 2 when the two reports cover different questions or another corpus. CI runs the gate twice: the default configuration must pass and a deliberately degraded one (BM25 only, a generator that cites the wrong chunk, citation check off) must fail.

With `DATABASE_URL` set, PostgreSQL with pgvector is the system of record: document versions with their Markdown, chunks with a `vector(384)` column behind an HNSW index and a `tsvector` behind a GIN index, the audit log, a transactional outbox and the statistics read model, all created by Flyway. Both retrievers then run in SQL. With `REDIS_URL` set, Redis caches answers and query embeddings and holds the rate limit windows; it fails open. With `KAFKA_BOOTSTRAP_SERVERS` set, every answer's audit row and its `regrag-java.answers.v1` event are written in one Postgres transaction, an outbox relay publishes the events with an idempotent producer, and a stats consumer aggregates them per document with retries, a dead-letter topic and patience during a database outage. A React web UI (`frontend/`) asks questions with clickable citation chips, compares BM25, dense and fused rankings and shows the evaluation report. A multi-stage Dockerfile, docker compose for the whole stack and kustomize manifests (`k8s/base` plus `local`, `aws`, `azure` and `gcp` overlays) are included.

A Python implementation of the same project shares `data/` byte for byte (corpus, golden set, `data/CHANGES.txt` and `data/SPEC.md`, which defines chunking, tokenizing, scoring and every metric). The Java evaluation report matches the Python one on every quality metric, and a regression test checks that the top 10 rankings of all three modes agree with rankings dumped from the Python build for every golden question.

## Architecture

![Architecture: ingestion, hybrid retrieval in memory or in Postgres, guard, evidence gate, cited answers, outbox and Kafka, evaluation gate](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph ING["Ingestion: at start or POST /v1/ingest"]
        MD["policy Markdown<br/>front matter, § sections"] --> PARSE["parse and version<br/>in force on as_of"]
        PARSE --> CHUNK["section chunks<br/>max 160 words,<br/>doc_id:version:section:n"]
        CHUNK --> EMB["embed<br/>hashing stand-in 384<br/>or OpenAI / Voyage"]
    end
    EMB --> STORE{"store"}
    STORE -->|"DATABASE_URL unset"| MEM[("in memory")]
    STORE -->|"DATABASE_URL set"| PG[("PostgreSQL + pgvector<br/>documents, chunks:<br/>vector(384) HNSW, tsvector GIN;<br/>audit_log, outbox,<br/>doc_answer_stats")]

    Q["question, as_of"] --> GUARD{"guard"}
    GUARD -->|"personal data"| R1["refuse PII_DETECTED"]
    GUARD -->|"advice or a case decision"| R2["refuse REQUIRES_PROFESSIONAL_ADVICE"]
    GUARD -->|"not about the domain"| R3["refuse OUT_OF_SCOPE"]
    GUARD -->|"ok"| CACHE{"answer cache<br/>sha256(corpus version,<br/>as_of, configuration,<br/>question)"}
    CACHE -->|"hit"| RESP
    CACHE -->|"miss"| BM25["BM25<br/>own or ts_rank_cd"]
    CACHE -->|"miss"| DENSE["dense<br/>in memory or pgvector"]
    BM25 --> RRF["RRF k=60<br/>top 50 of each"]
    DENSE --> RRF
    RRF --> GATE{"support of the best<br/>of the top 3 >= 0.5?"}
    GATE -->|"no"| R4["refuse NO_EVIDENCE"]
    GATE -->|"yes"| GEN["generate<br/>extractive stand-in<br/>or LLM, JSON, cite or refuse"]
    GEN --> CHECK{"citation check<br/>retrieved chunk +<br/>overlap >= 0.6"}
    CHECK -->|"nothing left"| R5["refuse UNSUPPORTED_ANSWER"]
    CHECK -->|"supported sentences,<br/>supporting markers"| RESP["answer with<br/>[doc_id §section]"]

    R1 --> AUD
    R2 --> AUD
    R3 --> AUD
    R4 --> AUD
    R5 --> AUD
    RESP --> AUD["audit row + outbox row<br/>one transaction"]
    AUD --> RELAY["outbox relay<br/>SKIP LOCKED, idempotent,<br/>acks=all"]
    RELAY --> TOP[["regrag-java.answers.v1<br/>key = request_id"]]
    TOP --> STATS["stats consumer<br/>ack after write,<br/>event_id dedupe"]
    STATS --> DLT[["regrag-java.answers.v1.dlt"]]
    STATS --> PG

    GOLD["golden.jsonl<br/>79 questions"] --> EVAL["eval run<br/>3 retrieval modes,<br/>answer metrics"]
    EVAL --> GATEB{"eval gate vs<br/>baselines/baseline.json"}
    UI["React UI<br/>Ask, Search debug,<br/>Evaluation"] -->|"/api via nginx"| API["Spring Boot<br/>/v1/ask, /v1/search,<br/>/v1/eval/run"]
    API -->|"/v1/ask"| Q
    API -->|"/v1/eval/run"| EVAL
    EVAL -->|"each question,<br/>answer cache off"| Q
```

</details>

The ask path lives in `RagEngine` (pure Java, no Spring) and `AskService` (cache, rate limit, audit, events):

1. **Guard**: personal data, then advice, then scope. A refusal here never reaches retrieval or the cache.
2. **Cache**: a hit returns the stored answer (marked `cached: true`) and is still audited. An answer behind a temporary failure (the model or the embedding service) is never stored.
3. **Retrieval**: BM25 and dense each return their top 50 chunks among the versions in force on `as_of`, fused by RRF. When the embedding service fails, hybrid mode ranks by keywords only and says so in `ranking_note`; dense mode answers 503.
4. **Evidence gate**: below `min-support` the answer is `NO_EVIDENCE`.
5. **Generation**: the extractive stand-in or a chat model, both returning sentences with citation markers.
6. **Citation check**: unsupported sentences are removed, and a kept sentence keeps only the markers whose section supports it; nothing left means `UNSUPPORTED_ANSWER`. A model that cannot be reached or whose reply cannot be used gives the same reason code with a text that says so.
7. **Audit and event**: the audit record and the `answers.v1` event (one transaction with Postgres), then the response. A question that ends in an error is audited too, as long as the store can be reached.

## Design decisions

* **Versions are first class.** A document version is `doc_id:version` with an `effective_date` and an optional `supersedes`. On a date, the version in force for each `doc_id` is the one with the latest `effective_date` not after that date ("today" is the UTC date, so a version takes effect at 00:00 UTC). Superseded versions stay indexed and are filtered at query time, so `as_of: 2024-06-01` answers "five years" from the retention policy v1.0 and today's date answers "seven years" from v2.0. A version whose effective date is still ahead is not in force either. A version that another effective version names in `supersedes` is not in force, also when the new policy has another `doc_id`; `data/SPEC.md` has the exact rule. There is no other way to withdraw a policy.
* **Chunks never cross a section.** A section of at most 160 words is one chunk; a longer section is packed sentence by sentence with a one sentence overlap inside the section. The chunk id `doc_id:version:section:n` is stable and is what the golden set labels, so the ids are part of the contract with the Python build. Every section of the committed corpus fits in one chunk, so `n` is always 1 here and the overlap path is covered by unit tests only.
* **BM25 written by hand, the same in both languages.** Okapi BM25 with `k1 = 1.2`, `b = 0.75` and the Lucene idf `ln(1 + (N - df + 0.5) / (df + 0.5))` over a small, explicit tokenizer (lower case, stopwords, a light suffix stripper). The section heading and the document title are indexed with the body. `data/SPEC.md` spells out each step; `PythonParityTest` holds the Java rankings to the Python ones.
* **An honest stand-in embedder.** `hashing-stand-in-384` hashes word unigrams and character trigrams (weight 0.5) with FNV-1a 32 bit into 384 signed dimensions and L2 normalises. It captures surface overlap only, which is why it adds little to BM25 on this corpus (see the evaluation). OpenAI embeddings switch on with `REGRAG_EMBEDDER=openai` and a key, behind the same `Embedder` interface. Voyage needs `REGRAG_EMBEDDING_DIMENSIONS` as well (256, 512, 1024 or 2048) and works only without Postgres, whose column is `vector(384)`; a combination that cannot work stops the start with a message.
* **Fusion by rank.** BM25 scores and cosine similarities live on different scales, so hybrid mode sums `1 / (60 + rank)` over the top 50 candidates of each retriever, ties broken by chunk id. Every hit carries its fused score and each retriever's rank and raw score, so the search debug view can explain a ranking.
* **Refuse before generating, in a fixed order.** The guard runs first: personal data (email addresses, IBANs with a mod-97 check, card numbers that pass a Luhn check, also with other digits next to them, UK National Insurance numbers, phone numbers), then advice or case decisions, then scope (no term of the regulated payments domain). Personal data is never echoed: the refusal names only the kind (`found CARD_NUMBER`), the question is not cached, and the audit log stores a redacted question. A search with personal data is refused with 400. Then retrieval runs and the evidence gate computes, for each of the top 3 chunks, the idf weighted share of the question's terms found in it; below `min-support` (0.5) the answer is `NO_EVIDENCE`. Generic question words such as "long" or "often" are left out of that share, because they carry a high idf in a policy corpus and caused false refusals (see `data/CHANGES.txt`).
* **Citations are checked, not trusted.** The generator must put `[doc_id §section]` after every sentence. `CitationChecker` keeps a sentence only if at least one marker names a retrieved chunk that holds at least 60 percent of the sentence's content words, and drops the sentence's other markers. Unsupported sentences are removed and counted (`removed_sentences`), their text is not returned; if none remain the answer becomes `UNSUPPORTED_ANSWER`. The hallucination rate is measured on the generator's output before this step and again after it.
* **Extractive stand-in generator, and a deliberately bad one.** Without a model key, `extractive-stand-in` returns the sentence or two from the top chunks that best cover the question, verbatim, each with its marker. It cannot invent text, so its hallucination rate is 0 by construction. `misattributing-stand-in` exists to test the harness: it writes the same sentences but cites the top chunk for every one of them, which is the kind of error a real model makes.
* **Real models through a narrow interface.** `OpenAiChat` (chat completions) and `AnthropicChat` (messages) are plain clients over `java.net.http` behind an `HttpTransport` interface, with a system prompt that requires cite-or-refuse and a JSON output with `refused` and `sentences`. A reply that is malformed, empty, refused or cut off by the token limit becomes a refusal that is not cached. Both are tested only with a fake transport; no real model is called anywhere in this repository.
* **Postgres when configured, memory by default.** `StoreProfiles` turns `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` into Spring profiles (`postgres`, `redis`, `kafka`), and `StoreConfiguration` picks the matching beans. With Postgres, `PgChunkIndex` ranks in SQL: `ts_rank_cd` over a generated `tsvector` with a GIN index for the keyword side, and pgvector cosine distance with an HNSW index (with `hnsw.ef_search` raised to 100 for the query) for the dense side. Both rankings go through the same RRF in Java. `ts_rank_cd` is not BM25, so SQL rankings differ from the in-memory ones; the eval gate measures the in-memory index, which follows the specification exactly, and the numbers for Postgres are listed separately below.
* **Several replicas, one corpus.** An ingest adds or replaces the versions it names and never removes another one. A version and its search rows change in one transaction, under one Postgres advisory lock, with the embeddings computed before it, so an ingest that fails leaves nothing behind. An ingest that meets another one waits for it, up to 60 seconds. Before each question, search and document list a replica compares a hash of the `documents` table with the one its index was built from and rebuilds when another replica changed the corpus.
* **Redis for speed, never for correctness.** Answers are cached under `sha256(corpus version | as_of | configuration | question)`, where the configuration is a hash of the pipeline settings, embedder, index and generator, so a change of the corpus or the settings makes every old key unreachable. Query embeddings are cached per embedder. `/v1/ask` is rate limited per client with a fixed one minute window. Redis calls have a 250 ms timeout and fail open: with Redis down the API answers uncached and unlimited, and `/readyz` reports Redis as `degraded` instead of failing.
* **Audit and events agree.** With Postgres, the audit row and the outbox row are inserted in the same transaction, and the relay publishes later. There is no window where the API answered, the audit says so, and the event is lost (or the reverse). Details in [Kafka design](#kafka-design).
* **One process, virtual threads.** The API, the outbox relay and the stats consumer run in the same Spring Boot process (each can be switched off with `REGRAG_RELAY_ENABLED` and `REGRAG_CONSUMER_ENABLED`), and request handling runs on virtual threads.

## Quick start

JDK 21 and Maven 3.9. No API key, database or broker needed.

```bash
make test        # unit and regression tests, offline (mvn -B verify)
make eval        # the evaluation of the default configuration, report in reports/eval_default.json
make run         # API on http://localhost:8080 (in memory)
make ui-install
make ui          # React UI on http://localhost:5173, /api proxied to :8080 (in a second terminal)
```

### HTTP API walkthrough

Output of these requests against `make run` in this repository (the bodies are cut for width; request ids and timings vary per run):

```bash
curl -s localhost:8080/readyz
# {"index_ready":true,"documents":9,"chunks":71,"corpus_version":"efd1862e9126a8de","index":"in-memory",
#  "embedder":"hashing-stand-in-384","generator":"extractive-stand-in","generator_stand_in":true,
#  "audit_store":"in-memory","answer_cache":"in-memory","status":"ready"}

curl -s -X POST localhost:8080/v1/ask -H 'content-type: application/json' \
  -d '{"question":"How soon must a personal data breach be reported to the regulator?"}'
# {"request_id":"b8edd83e-...","answer":"A personal data breach that is likely to result in a risk to
#  individuals is reported to the data protection supervisory authority within 72 hours of the firm
#  becoming aware of it. [incident-breach-notification §4.2]","citations":[{"doc_id":
#  "incident-breach-notification","version":"1.2","section":"4.2","chunk_id":
#  "incident-breach-notification:1.2:4.2:1","quote":"A personal data breach that is likely ..."}],
#  "refused":false,"refusal_reason":null,"detail":null,"retrieval":[...],"sentences":[...],
#  "removed_sentences":0,"citation_check":true,"ranking_note":null,"as_of":"2026-12-17","mode":"hybrid","generator":"extractive-stand-in","cached":false,"latency_ms":...}
```

Other questions, showing `answer`, `refusal_reason` and `detail`:

| Question (body) | Result |
|-----------------|--------|
| `How long are customer records kept after the relationship ends?` with `"as_of":"2024-06-01"` | "... are kept for five years after the end of the customer relationship. [data-retention-policy §2.1]", citing `data-retention-policy:1.0:2.1:1` |
| the same question with no `as_of` (2026-12-17) | "... are kept for seven years after the end of the customer relationship. [data-retention-policy §2.1]", citing `data-retention-policy:2.0:2.1:1` |
| `Should we close the account of customer 4111 1111 1111 1111?` | `PII_DETECTED`, `found CARD_NUMBER`; the audit record stores `... customer [REDACTED:CARD_NUMBER]?` |
| `Should we exit our relationship with this merchant given its chargeback ratio?` | `REQUIRES_PROFESSIONAL_ADVICE` |
| `What is the office dress code on Fridays?` | `OUT_OF_SCOPE` |
| `How many days does the firm have to report a breach to the payments regulator under the outsourcing policy for cloud vendors in Antarctica?` | `NO_EVIDENCE`, `best support 0.435 is below 0.5` |

```bash
curl -s -X POST localhost:8080/v1/search -H 'content-type: application/json' \
  -d '{"query":"chargeback time limit for cardholder disputes","k":3}'
#  rank 1  card-dispute-handling:1.5:4.1:1  score 0.032522  lexical #1 (14.473304)  dense #2 (0.505336)
#  rank 2  card-dispute-handling:1.5:5:1    score 0.032522  lexical #2 (7.543732)   dense #1 (0.52866)
#  rank 3  card-dispute-handling:1.5:2:1    score 0.031746  lexical #3 (6.961585)   dense #3 (0.452534)
#  (hits reformatted; the body also carries heading, title, text, index "in-memory" and the embedder)

curl -s "localhost:8080/v1/documents?as_of=2024-06-01"     # retention v1.0 in_force true, v2.0 in_force false
curl -s localhost:8080/v1/audit/<request_id>               # the stored record of one request
curl -s localhost:8080/metrics | grep regrag_answers_total # answers and refusals by reason (Prometheus)
```

These are the same scores and ranks as the Python build prints for the same query.

## Evaluation

```bash
make eval            # default configuration: hybrid, extractive stand-in, citation check on
make eval-degraded   # BM25 only, misattributing stand-in, citation check off
make gate            # passes (exit 0)
make gate-degraded   # fails (exit 1)
```

`eval run` prints a table and writes the full report (with every question's outcome) to `--out`. All numbers below are from runs of these commands in this repository on the 79 item golden set, with the offline stand-ins. They measure this corpus and these stand-ins, not a real model.

**Retrieval, in memory (answerable items, k as labelled):**

| Mode | recall@1 | recall@3 | recall@5 | recall@10 | precision@5 | MRR | nDCG@10 |
|------|---------:|---------:|---------:|----------:|------------:|----:|--------:|
| hybrid | 0.8306 | 0.9435 | 0.9435 | 0.9919 | 0.1903 | 0.8937 | 0.9132 |
| bm25 | 0.8468 | 0.9435 | 0.9597 | 0.9919 | 0.1935 | 0.9031 | 0.9204 |
| dense | 0.8468 | 0.8952 | 0.9113 | 0.9677 | 0.1839 | 0.8897 | 0.9052 |

**Hybrid does not beat BM25 here.** BM25 alone is equal or better on every retrieval metric: recall@1 0.8468 vs 0.8306, recall@5 0.9597 vs 0.9435, MRR 0.9031 vs 0.8937, nDCG@10 0.9204 vs 0.9132. Hybrid beats dense on recall@3, @5 and @10, precision@5, MRR and nDCG@10, but is lower on recall@1 (0.8306 vs 0.8468). The reason is the stand-in embedder: hashed words and trigrams carry almost the same signal as BM25 with less discrimination, so fusing them mostly reorders BM25's hits. A trained embedding model would be needed to show whether hybrid helps on paraphrased questions; the three paraphrase questions in the golden set (q57, q58, q59) are missed. Precision@5 is low by construction: most questions have one relevant chunk, so its ceiling is about 0.2.

**Answers, in memory:**

| Metric | default | degraded |
|--------|--------:|---------:|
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
| answer sentences (unsupported) | 68 (0) | 72 (11) |

Refusals in the default run: `NO_EVIDENCE` 11, `OUT_OF_SCOPE` 4, `REQUIRES_PROFESSIONAL_ADVICE` 4, `PII_DETECTED` 3. Latency of the whole ask path in process, measured by the eval runs on this machine: default p50 1.085 ms and p95 7.798 ms in the first run, 0.657 ms and 7.310 ms in the second (the p95 includes JIT warm-up of a fresh JVM); degraded p50 0.446 and 0.817 ms, p95 1.289 and 1.834 ms.

How to read this honestly:

* The default configuration's hallucination rate is 0 because the extractive stand-in copies sentences verbatim; it says nothing about a real model. The degraded run shows what the metric and the gate catch: 11 of its 72 sentences (15.28 percent) cite a chunk that does not support them, and with the check off they all reach the user.
* The degraded run's citation precision is higher (0.9107), because it always cites the top ranked chunk, which is usually relevant, even for sentences taken from another chunk. Citation precision alone would have rated the broken generator better; the hallucination rate is what exposes it.
* The gate fails the degraded configuration only on the two hallucination rates (0.0000 to 0.1528). Its recall@5 check passes, because BM25 alone has a higher recall@5 (0.9597) than the hybrid baseline (0.9435). With the citation check on, the residual rate is 0 by construction, so it is the rate before the check that shows a generator that invents text.
* 6 of 62 answerable questions are refused: three paraphrases whose relevant chunk is not retrieved (q57, q58, q59) and three whose chunk is retrieved but scores under the 0.5 evidence threshold (q02, q27, q41). One unanswerable question is answered: "Which cloud provider hosts the core ledger?" (u05) matches the outsourcing policy well enough to pass the evidence gate.
* Every metric above is identical to the Python build's report on the same data.

**On Postgres** (SQL ranking, same questions, measured with `ReplicasIntegrationTest`, which checks these numbers):

| Mode | recall@1 | recall@3 | recall@5 | recall@10 | MRR | nDCG@10 |
|------|---------:|---------:|---------:|----------:|----:|--------:|
| hybrid | 0.7823 | 0.9113 | 0.9435 | 0.9839 | 0.8675 | 0.8931 |
| keywords (`ts_rank_cd`) | 0.7500 | 0.9113 | 0.9597 | 0.9758 | 0.8384 | 0.8682 |
| dense | 0.8468 | 0.8952 | 0.9113 | 0.9677 | 0.8897 | 0.9052 |

False refusal rate 0.1129 (one answerable question more than in memory, q17) and key fact recall 0.7385; refusal recall is the same. `ts_rank_cd` knows neither idf nor section length, so it puts the best section first less often than BM25. The gate and `POST /v1/eval/run` measure the in-memory index.

**The gate:**

```bash
make gate
# PASS recall@5 (hybrid)                  0.9435 (baseline 0.9435, may drop by 0.02)
# PASS hallucination_rate_residual        0.0000 (baseline 0.0000, may rise by 0.02)
# PASS hallucination_rate_pre             0.0000 (baseline 0.0000, may rise by 0.02)
# PASS refusal_recall                     0.9412 (baseline 0.9412, may not drop)
# PASS false_refusal_rate                 0.0968 (baseline 0.0968, may rise by 0.02)
# PASS key_fact_recall                    0.7538 (baseline 0.7538, may drop by 0.02)
# GATE PASSED                                                         (exit 0)
make gate-degraded
# PASS recall@5 (bm25)                    0.9597 (baseline 0.9435, may drop by 0.02)
# FAIL hallucination_rate_residual        0.1528 (baseline 0.0000, may rise by 0.02)
# FAIL hallucination_rate_pre             0.1528 (baseline 0.0000, may rise by 0.02)
# PASS refusal_recall                     0.9412 (baseline 0.9412, may not drop)
# PASS false_refusal_rate                 0.0968 (baseline 0.0968, may rise by 0.02)
# PASS key_fact_recall                    0.7538 (baseline 0.7538, may drop by 0.02)
# GATE FAILED                                                         (exit 1)
```

The false refusal and key fact checks are what stop an assistant that refuses everything: with a model that cannot be reached, refusal recall is 1.0 and nothing is hallucinated. The gate measures the settings in `EngineSettings.defaults()`; a test keeps them equal to `regrag.pipeline` in `application.yml`. Each report compares the recall@5 of its own answer mode with the baseline's. `eval gate --report report.json` gates a report written earlier instead of running one. `make baseline` rewrites `baselines/baseline.json` and `make goldens` rewrites the regression fixtures after an intended change; review the diff before committing it.

### Use a real model

```bash
export ANTHROPIC_API_KEY=...        # or OPENAI_API_KEY=...
export REGRAG_GENERATOR=anthropic   # auto (default): Anthropic if its key is set, then OpenAI, else the stand-in
java -jar target/regulated-docs-rag-assistant-0.1.0.jar eval run --generator anthropic
```

`ANTHROPIC_MODEL`, `OPENAI_MODEL` and the matching `*_BASE_URL` variables override the defaults. Not run here: this repository never calls a real model, so no numbers for one are reported.

## Postgres, Redis and Kafka together

```bash
make run-services    # DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS for the local services
```

Measured here against the local PostgreSQL 16 (pgvector), Redis 7 and Kafka 3.9 broker (log lines shortened):

```
The following 3 profiles are active: "postgres", "redis", "kafka"
regrag-java-doc-stats: partitions assigned: [regrag-java.answers.v1-0, regrag-java.answers.v1-1, regrag-java.answers.v1-2]
index built from document store: store=postgres documents=9 chunks=71

GET /readyz  -> {..., "index":"postgres", "audit_store":"postgres", "answer_cache":"redis", "postgres":"ok", "redis":"ok", "status":"ready"}
POST /v1/ask (breach question)       -> answered; asked twice, the second time "cached": true (Redis)
POST /v1/ask (Antarctica question)   -> NO_EVIDENCE, "best support 0.435 is below 0.5"
POST /v1/ask (question with an email) -> PII_DETECTED, "found EMAIL"
four asks -> 4 new audit_log rows, 4 new outbox rows, all published within 4 s (0 pending),
             4 new processed_events, consumer group lag 0 on all 3 partitions
restart of the app -> processed_events unchanged (nothing consumed twice)

POST /v1/search (chargeback query, k 3), ranked in SQL:
  1 card-dispute-handling:1.5:2:1    lexical #1 (ts_rank_cd 0.8)  dense #3 (0.452534)
  2 card-dispute-handling:1.5:5:1    lexical #3 (0.6)             dense #1 (0.52866)
  3 card-dispute-handling:1.5:4.1:1  lexical #2 (0.7)             dense #2 (0.505336)
```

The dense side gives the same cosine scores in SQL as in memory; the keyword side ranks differently because `ts_rank_cd` is not BM25. `GET /v1/stats` then shows the per-document counters (retrieved, cited, answered, refused) and the refusals by reason that the consumer built from the events.

## Web UI

`frontend/` is a React 19 + TypeScript app built with Vite, data fetching with TanStack Query and styling with Tailwind CSS. It talks to the API over `/api` (the Vite dev proxy locally, nginx in its image) and has three screens:

* **Ask**: question and an optional past date to answer as of. The answer shows each kept sentence with citation chips, and below it how many sentences the check removed; a chip opens the cited section's full text (`GET /v1/chunks/{chunk_id}`). A refusal shows its reason code and detail. The retrieval list and the request id are underneath.
* **Search debug**: one query, the fused (RRF) order next to each chunk's BM25 and dense ranks and scores, so it is visible which ranker put a section where, or that a ranker did not run.
* **Evaluation**: runs `POST /v1/eval/run` for the default or degraded configuration and shows the retrieval table, the answer metrics and every question's outcome.

```bash
make ui-install ui   # http://localhost:5173, with the API from `make run`
make ui-check        # lint, format check, typecheck, 27 Vitest tests, production build
```

The tests render each screen with Testing Library in jsdom against an API mocked with MSW.

## Data stores

### PostgreSQL (with pgvector): the system of record

Flyway migrations in `src/main/resources/db/migration/` (`V1__documents_chunks_pgvector.sql`, `V2__audit_outbox_stats.sql`) run at start.

| Table | What it holds |
|-------|---------------|
| `documents` | one row per version: front matter and the Markdown body; every replica rebuilds its in-memory corpus from it at start and after a change |
| `chunks` | chunk id, version, section, text, a generated `tsvector` (GIN) and `embedding vector(384)` (HNSW, cosine) |
| `audit_log` | request id (made by the server), question (redacted when it held personal data), as_of, mode, retrieved chunks, answer, citations, refusal reason and detail, generator, corpus version, latency, cached |
| `outbox` | events waiting for the relay, with `published_at` once delivered |
| `processed_events` | event ids the stats consumer has applied (idempotency) |
| `doc_answer_stats`, `refusal_stats` | the read model behind `GET /v1/stats` |

### Redis: caches and rate limit

| Key (under `REDIS_KEY_PREFIX`, default `regrag-java:`) | Purpose | TTL |
|------|---------|-----|
| `ans:<sha256>` | answer body | `regrag.cache.answer-ttl` (5 minutes) |
| `emb:<embedder>:<sha256>` | query vector | `regrag.cache.embedding-ttl` (24 hours) |
| `rl:<client>:<minute>` | fixed window counter for `/v1/ask` | 2 minutes |

`REGRAG_ASK_RATE_LIMIT` (120) requests per minute per client; over the limit the API returns 429 with `rate_limited`. Without `REDIS_URL` the same caches and limiter run in process. `rediss://` turns TLS on and `REDIS_CA_CERT` adds a private CA for managed Redis.

## Kafka design

Kafka carries facts that Postgres already committed; it is never the only copy.

**Topics** (names set by `KAFKA_ANSWERS_TOPIC` and `KAFKA_ANSWERS_DLT`):

| Topic | Partitions | Key | Written by | Read by |
|-------|-----------:|-----|------------|---------|
| `regrag-java.answers.v1` | 3 | `request_id` | outbox relay (one per answer or refusal) | stats consumer, group `regrag-java-doc-stats`; any review tooling |
| `regrag-java.answers.v1.dlt` | 3 | original key | stats consumer | people, replay tooling |

**Transactional outbox.** `AskService` inserts the audit row and the outbox row in one transaction. `OutboxRelay` polls every 500 ms, locks up to 100 unpublished rows with `FOR UPDATE SKIP LOCKED` (so several replicas share the work without sending a row twice concurrently), sends them, waits for the broker acknowledgements and marks them published in the same transaction. A crash between the send and the commit sends the batch again: delivery is at least once. Without Postgres but with Kafka, `KafkaDirectSink` sends right after the in-memory audit; there is no outbox to retry from, so a failed send is only logged.

**Producer.** `acks=all` and `enable.idempotence=true`, so a record counts as written only when all in-sync replicas have it and the producer's own retries cannot duplicate or reorder within a partition. The key keeps everything about one request in one partition.

**Consumer.** `AnswerStatsConsumer` runs with auto commit off, `read_committed` and manual acknowledgement after its database transaction, which applies the counters and inserts the `event_id` into `processed_events`. A redelivered record finds its id and changes nothing, so the statistics are exactly once in effect although delivery is at least once. A record that is not valid JSON for the schema is poison and goes to the dead-letter topic at once; a record the database refuses is retried with exponential backoff (200 ms doubling up to 2 s, 3 retries) and then dead-lettered. Its offset is committed once the dead letter is written, so one bad record never blocks the partition; a value too large for the dead-letter topic is left out, and the headers name its original topic, partition and offset. A database that cannot be reached is not the record's fault: the consumer waits for it (up to 10 s between tries, no attempt used up) and sends nothing to the dead letters. Tried here with a 25 second outage: the waiting event was applied 2 seconds after the database came back.

**Schema.** `schemas/regrag.answers.v1.json` (JSON Schema) describes the event: `event_id`, `schema_version`, `request_id`, `occurred_at`, `refused`, `refusal_reason`, `as_of`, `mode`, `corpus_version`, `generator`, `latency_ms`, `retrieved` and `cited` (chunk references), never the question's text. The version is in the topic name; a breaking change would ship as `answers.v2` next to `v1`.

**Security.** `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` and `KAFKA_SSL_CA_LOCATION` are applied to every client (`KafkaSecurity`); PLAINTEXT when unset. **Without Kafka** the statistics are updated in process from the ask path, so `GET /v1/stats` works offline.

## Run on Docker and Kubernetes

CI builds both images, smoke tests them, checks the compose file and renders every kustomize overlay. Locally the API image and the UI's nginx stage (with the React build made outside the container) were built and passed the same smoke test, `docker compose config` accepted the compose file, and the base and the four overlays were rendered. The compose stack as a whole and the manifests on a cluster were not run.

### Docker

```bash
make docker-build docker-build-ui
docker run --rm -p 8080:8080 regulated-docs-rag-assistant:local        # offline, in memory
```

The API image is multi-stage (Maven with Temurin 21 to build, the Temurin 21 JRE to run), runs as uid 10001, ships `data/` and `baselines/` and has a `HEALTHCHECK` on `/healthz` (liveness only, so an outage of a store does not restart the container). The UI image builds the React app with Node 22 and serves it from unprivileged nginx with `/api/` proxied to the API.

### docker compose: the whole stack

```bash
docker compose up --build    # API :8080, UI :5173
```

Services: `postgres` (pgvector/pgvector:pg16), `redis`, `kafka` (apache/kafka:3.9.0, KRaft), `kafka-init` (creates the two topics), `app` (API, outbox relay and stats consumer) and `ui`.

### Kubernetes (kustomize)

`k8s/base` holds the application: ConfigMap, the API Deployment (startup and liveness probes on `/healthz`, readiness on `/readyz`, resource requests and limits, non-root, read-only root filesystem), Service, HPA (2 to 6 replicas on CPU), PDB, and the UI Deployment and Service. Secrets (database URL and password, model keys) are referenced, not contained.

```bash
docker build -t regulated-docs-rag-assistant:local . && docker build -t regulated-docs-rag-assistant-ui:local frontend
kind load docker-image regulated-docs-rag-assistant:local regulated-docs-rag-assistant-ui:local
kubectl apply -k k8s/overlays/local       # adds Postgres (pgvector), Redis, Kafka and a topic Job
```

### Run on AWS, Azure or Google Cloud

`k8s/overlays/aws` (EKS, RDS for PostgreSQL, ElastiCache with TLS, MSK with SASL/SCRAM), `azure` (AKS, Azure Database for PostgreSQL, Azure Cache for Redis, Event Hubs through its Kafka endpoint) and `gcp` (GKE, Cloud SQL with an Auth Proxy sidecar, Memorystore, Managed Service for Apache Kafka with SASL/PLAIN) add a namespace, a ServiceAccount for workload identity, a SecretStore and ExternalSecret that write the app's Secret from the cloud secret manager, Kafka and TLS settings and the cloud's ingress. Replace every placeholder first.

The API has no login of its own: whoever reaches it can upload policies, read every stored question in the audit log and spend the model budget. The cloud ingresses therefore admit only the address ranges you fill in (`inbound-cidrs` on AWS, `whitelist-source-range` on Azure, a Cloud Armor policy on Google Cloud). Put your own access control in front before you widen them.

## API

| Method and path | Purpose |
|-----------------|---------|
| `GET /healthz` | liveness |
| `GET /readyz` | 200 when the index is loaded and Postgres (if configured) answers, else 503; reports the index, embedder, generator, stores and Redis (`ok` or `degraded`) |
| `GET /metrics` | Prometheus text: answers by outcome and reason, ask latency, cache hits and misses, JVM and HTTP metrics |
| `POST /v1/ingest` | no body (or `{}`) adds or replaces the versions of the corpus folder; `{"markdown": "...", "file_name": "x.md"}` adds or replaces one version; neither removes another version |
| `GET /v1/documents?as_of=` | versions with `in_force` on that date, and `superseded_by` once the newer version has taken effect |
| `GET /v1/chunks/{chunk_id}` | one chunk's full text, for citation chips |
| `POST /v1/search` | `{query, k (1-50), mode: hybrid, bm25 or dense, as_of?}`; 400 when the query holds personal data |
| `POST /v1/ask` | `{question, as_of?}` returns `{request_id, answer, citations: [{doc_id, version, section, chunk_id, quote}], refused, refusal_reason, detail, retrieval, sentences, removed_sentences, citation_check, ranking_note, as_of, mode, generator, generator_stand_in, corpus_version, cached, latency_ms}`; 429 over the rate limit |
| `GET /v1/audit`, `GET /v1/audit/{request_id}` | recent audit records, one record |
| `GET /v1/stats` | per-document and per-reason statistics |
| `POST /v1/eval/run` | `{config: default (alias good) or degraded, k}` returns the evaluation report |
| `GET /v1/eval/last` | the last report run through the API |

Every error has the body `{"error", "message", "request_id"}` and never repeats the input: 400 `invalid_request` (also for an unknown field), 404 `not_found`, 405, 413 `payload_too_large` (a body over 1 MB), 415, 429 `rate_limited`, 503 `store_unavailable`, `embedding_unavailable` or `not_ready`, 500 `internal_error`. Only a URL that the web server itself refuses (such as one with `%00`) gets the server's own 400 page. JSON field names are snake case.

The request id is always made by the server, returned in the body and in the `X-Request-Id` header, and is the key of the audit record. A caller's own `X-Request-Id` (8 to 64 letters, digits, `.`, `_`, `-`) is only written to the log lines as `correlation_id`.

The Python build answers the same questions the same way, but its API is not identical: some paths and field names differ, and it can ask for an API key.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `PORT` | 8080 | HTTP port |
| `DATABASE_URL` | unset | `postgresql://user:pass@host:5432/db`; switches on the `postgres` profile |
| `REDIS_URL` | unset | `redis://host:6379/12` or `rediss://...`; switches on the `redis` profile. In both URLs a `/` in the password must be written as `%2F` |
| `KAFKA_BOOTSTRAP_SERVERS` | unset | switches on the `kafka` profile (relay and consumer) |
| `REGRAG_CORPUS_DIR`, `REGRAG_GOLDEN_PATH` | `data/corpus`, `data/eval/golden.jsonl` | corpus folder and golden set |
| `REGRAG_ASK_MODE` | hybrid | retrieval mode of the ask path |
| `REGRAG_GENERATOR` | auto | `auto`, `extractive`, `misattributing`, `openai` or `anthropic` |
| `REGRAG_EMBEDDER` | hashing | `hashing`, `openai` or `voyage` (the last two with `OPENAI_API_KEY` or `VOYAGE_API_KEY`) |
| `REGRAG_EMBEDDING_DIMENSIONS` | 384 | vector size; must be 384 with `DATABASE_URL`, and 256, 512, 1024 or 2048 with `voyage` |
| `REGRAG_ASK_RATE_LIMIT` | 120 | asks per minute per client address; behind the UI's nginx or another proxy all users share one address |
| `REDIS_KEY_PREFIX` | `regrag-java:` | Redis key prefix |
| `KAFKA_ANSWERS_TOPIC`, `KAFKA_ANSWERS_DLT` | `regrag-java.answers.v1`, `...v1.dlt` | topic names |
| `KAFKA_STATS_GROUP` | `regrag-java-doc-stats` | consumer group |
| `REGRAG_RELAY_ENABLED`, `REGRAG_CONSUMER_ENABLED` | true | run the outbox relay and the stats consumer in this process |

Pipeline constants (`min-support` 0.5, `citation-support` 0.6, `candidates` 50, `rrf-k` 60, `answer-top-n` 3, chunk size 160 words) are under `regrag.pipeline` in `application.yml`.

## CLI

`java -jar target/regulated-docs-rag-assistant-0.1.0.jar eval run [--k 5] [--config default|degraded] [--generator ...] [--out report.json] [--corpus data/corpus] [--golden data/eval/golden.jsonl]` and `eval gate --baseline baselines/baseline.json [--report report.json | --config default|degraded]`. The eval commands run without starting Spring; any other arguments start the API.

## Tests

| Kind | Tests | Command (local result) |
|------|------:|------------------------|
| unit | 124 | `mvn -B verify` (with the regression tests: 129 tests) |
| regression | 5 | part of `mvn -B verify` |
| integration | 14 | `DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/regrag_java REDIS_URL=redis://localhost:6379/12 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 mvn -B verify -Pintegration` (14 run, 0 failures) |
| web UI | 27 | `cd frontend && npm test` (27 tests in 6 files) |

* **Unit** (offline): front matter, sections, chunk ids, chunk overlap and versions in force; the tokenizer, question words, BM25, the hashing embedder and RRF; the guard (Luhn and IBAN checks, emails, phones, National Insurance numbers, advice, scope); the evidence gate; citation parsing and the support check; both stand-in generators and the OpenAI and Anthropic clients over a fake transport (request shape, JSON parsing, malformed output becoming a refusal); the engine's ask and search paths and as_of; the metric functions, the evaluator and the gate; the in-memory stores, event building and the stats update; the store profiles, Kafka security and Redis TLS settings; every API endpoint with errors, bad input and the body limit; a hosted model and embedding service that invent, fail or are cut off; the consumer's error handling in a database outage; the corpus service before its first ingest and with the embedding service down; the equality of the shipped settings with those the gate measures; and the rate limit.
* **Regression** (`src/test/java/dev/akdubey/regrag/regression/`, 5 tests): the evaluation reports of the default and the degraded configuration must match `src/test/resources/golden/eval_default.json` and `eval_degraded.json` (latency aside), the default run must pass and the degraded run fail the gate against `baselines/baseline.json`, and the top 10 rankings of all three modes for all 79 golden questions must equal `python_rankings.json`, dumped from the Python build with `scripts/python_parity_dump.py`. `make goldens` rewrites the report fixtures.
* **Integration** (JUnit tag `integration`, excluded by default), run against PostgreSQL 16 with pgvector, Redis 7 and Apache Kafka 3.9 with its own Redis key prefix and topic names per run: readiness reporting every store; SQL ranking finding the right sections and respecting as_of; an ask audited, published through the outbox and counted once; refusals counted by reason with personal data never reaching the tables; a poison record going to the dead-letter topic, also one too large for it; the Redis embedding cache and rate limiter; and Redis being down failing open. In a database of its own, two replicas: uploads through either are kept and seen by both, also at the same time; an ingest that fails half way leaves nothing; search rows dropped by an older release are written again; a large corpus and a wait for the other replica stay inside the query time limit; and the golden set on Postgres.

## Project structure

```
src/main/java/dev/akdubey/regrag/
  text/            tokenizer, stopwords, question words, sentences
  corpus/          front matter, sections, chunker, corpus and versions in force
  retrieval/       BM25, hashing and HTTP embedders, in-memory index, RRF, hybrid retriever
  policy/          PII, advice and scope checks, refusal reasons
  answer/          extractive and misattributing stand-ins, LLM generator, OpenAI and Anthropic chat clients
  citation/        citation checker
  pipeline/        RagEngine (the ask and search paths), settings, generator factory
  eval/            metrics, evaluator, gate, CLI
  store/           in-memory and JDBC stores, PgChunkIndex (SQL retrieval)
  cache/           answer and embedding caches, rate limiters (local and Redis)
  events/          answer events, outbox relay, direct sink, stats consumer
  service/         ask, corpus and eval services
  web/             REST controllers, request id and body limit filters, error handling
  config/          properties, store profiles, Kafka security, Redis TLS, bean wiring
src/main/resources/  application*.yml, db/migration (Flyway)
src/test/            unit, regression and integration tests; resources/golden fixtures
data/                corpus, golden set, SPEC.md and CHANGES.txt (shared with the Python build)
schemas/             JSON Schema of the Kafka event
baselines/           baseline.json for the gate
scripts/             python_parity_dump.py (regenerates the parity fixture from the Python build)
frontend/            React UI with its own tests, Dockerfile and nginx config
k8s/                 base and overlays local, aws, azure, gcp
docs/architecture.png
Dockerfile, docker-compose.yml, Makefile, pom.xml
```

## Limitations

* The stand-in embedder is not a language model, so the dense and hybrid numbers say little about semantic retrieval; paraphrased questions are missed.
* The extractive stand-in cannot combine facts from two sentences or answer "which of these" questions; key fact recall (0.7538) is limited by it.
* The evidence gate is lexical. It refuses three answerable questions whose chunk was retrieved and lets one unanswerable question through.
* The scope check is a domain vocabulary list, and the advice check is a list of patterns. Both are easy to get around on purpose; they are a first line, not a policy engine.
* PII detection covers card numbers, IBANs, email addresses, phone numbers and UK National Insurance numbers, not names or addresses.
* Hallucination is measured as lexical support, not entailment; a sentence that copies words but reverses their meaning would count as supported.
* The gate measures the in-memory index. On Postgres the keyword side is `ts_rank_cd`, which ranks a little worse (see the table above), and a change there is caught by an integration test, not by the gate.
* No endpoint has authentication, the ingest, the evaluation and the audit log included. Compose and `make run` open the API to everyone who can reach the port; the cloud overlays limit the address ranges.
* Uploading a `doc_id:version` that exists replaces its text. The log names the version and both hashes, but older audit records then point to a section whose text has changed; give a changed policy a new version.
* During a rolling update from a release before this one, an upload through an old replica still drops search rows of other uploads; the new replicas write them again before the next question (or, while the embedding service is down, try again once a minute). An ingest without a document through an old replica still deletes uploads: do not send one until the update is done.
* The compose stack as a whole and the Kubernetes manifests were not run (no cluster), and no real model or embedding API was called.

## Built with AI assistance

Every command and number in this README (test counts aside) was produced by running the code in this repository locally: the offline tests and evaluations, the HTTP walkthroughs in memory and with PostgreSQL and Redis, the web UI tests, and the integration tests against a local PostgreSQL 16 with pgvector, Redis 7 and Apache Kafka 3.9. Not run here: the whole docker compose stack, Kubernetes and any real OpenAI, Voyage or Anthropic call.

## License

MIT, see [LICENSE](LICENSE).
