# Document QA with Citations: Hybrid Retrieval, Page Level Citations and Refusals

[![python / doc-qa-citations](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-doc-qa-citations.yml/badge.svg?branch=main)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-doc-qa-citations.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/python-doc-qa-citations.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-doc-qa-citations.yml)
![Python](https://img.shields.io/badge/Python-3.12%20%7C%203.13-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-API-009688?logo=fastapi&logoColor=white)
![React](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Event%20Streaming-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-pgvector-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Cache-DC382D?logo=redis&logoColor=white)
![Pytest](https://img.shields.io/badge/Pytest-Automated%20Testing-0A9EDC?logo=pytest&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Manifests-326CE5?logo=kubernetes&logoColor=white)

A reference implementation of question answering over a document collection that cites its sources. It ingests PDFs, Markdown and plain text, splits each page into sentence based chunks that remember their document, page and character offsets, and retrieves with a hand written BM25 index and a vector index fused by Reciprocal Rank Fusion. Answers cite a numbered source after every sentence; a post-processing step checks every citation, drops sentences that cite nothing or cite a source that was not retrieved, and maps each `[n]` to a document title and page. When the documents do not support an answer the service replies "Not found in the documents." instead of guessing. An `eval` command measures retrieval quality (recall@k, MRR, nDCG) for each retriever and checks citations and refusals on a labelled query set. Everything runs offline with deterministic stand-ins for the embedding model and the answer generator; OpenAI or Anthropic models switch on when an API key is set. With no services configured it uses SQLite and numpy, small enough to read in one sitting.

With `DATABASE_URL` set, PostgreSQL with pgvector is the system of record: documents, pages and chunks with a `vector` column behind an HNSW index (cosine) and a generated `tsvector` column behind a GIN index, ingest jobs, the uploaded bytes waiting for the worker, and question analytics. A `pg` retrieval mode then runs the keyword side as Postgres full-text search (`ts_rank_cd`) and the vector side as a pgvector nearest neighbour query, both in SQL, and fuses them with the same RRF in Python; the in-process BM25 and numpy path stays available next to it, and the evaluation reports both. Schema changes are plain numbered SQL migrations with a small runner (`python -m docqa migrate`). With `REDIS_URL` set, Redis caches query embeddings and `/ask` answers (keyed by question, k, mode and a corpus revision counter that every write bumps), and rate limits uploads per API key.

Ingestion can also run event driven through Kafka. In Kafka mode `POST /documents` stores the file under its SHA-256, publishes a `document.uploaded` event and answers 202; a separate worker process (`python -m docqa worker`, consumer group `docqa-ingest`) parses, chunks, embeds and stores it, commits the offset only after the store write, retries failures with backoff, waits out a database outage, and sends what cannot be ingested to a dead-letter topic with the error in its headers. With Postgres the API and the worker share the database (including the uploaded bytes) instead of a SQLite file and a folder. Every answered `/ask` publishes a `question.answered` analytics event through a non-blocking producer, and `python -m docqa analytics` aggregates them (and stores them in Postgres). Kafka, Postgres and Redis are all off by default: without their environment variables ingestion is synchronous, the store is a SQLite file and nothing needs a server. A multi-stage Dockerfile, a docker compose file for the whole stack and kustomize manifests for Kubernetes (`k8s/base`, `k8s/overlays/local` for kind, and `k8s/overlays/aws`, `azure` and `gcp` for managed PostgreSQL, Redis and Kafka over TLS) are included.

A React web UI, **Document Q&A** (`frontend/`, a separate image), uploads documents and follows queued uploads in Kafka mode, asks questions and shows the answer with clickable numbered citations (title, page, snippet) or the refusal and its reason, lets you pick the retrieval mode, searches passages with each retriever's scores and lists the stored documents. It talks to the API over HTTP only; see [Web UI](#web-ui-document-qa).

## Architecture

![Architecture: ingestion, hybrid retrieval in process or in Postgres, cited answers, Redis cache, Kafka and evaluation](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph ING["Ingestion: POST /documents (sync), python -m docqa ingest or the worker"]
        UP["PDF, Markdown, text"] --> PARSE["parse pages<br/>pypdf, page limits,<br/>running footers removed"]
        PARSE --> CHUNK["sentence chunks<br/>page + char offsets"]
        CHUNK --> EMB["embed<br/>stand-in or OpenAI"]
    end
    EMB --> STORE{"store"}
    STORE -->|"DATABASE_URL unset"| DB[("SQLite<br/>documents, pages,<br/>chunks, float32 vectors")]
    STORE -->|"DATABASE_URL set"| PG[("PostgreSQL + pgvector<br/>chunks: vector(1024) HNSW,<br/>tsvector GIN, terms GIN;<br/>ingest_jobs, upload_blobs,<br/>question_events")]
    EMB -.->|"INCR corpus:rev"| RD[("Redis<br/>answers, query vectors,<br/>corpus revision,<br/>upload rate limit")]

    subgraph KAF["Kafka mode: INGEST_MODE=kafka"]
        UP202["POST /documents<br/>bytes in upload_blobs or a folder, 202"] -->|"document.uploaded<br/>key = document id"| TUP[["docqa.document.uploaded<br/>3 partitions"]]
        TUP --> WRK["worker, group docqa-ingest<br/>retry with backoff, wait out<br/>a database outage,<br/>commit after the store write"]
        WRK -->|"ack, then commit"| TING[["docqa.document.ingested"]]
        WRK -->|"poison, corrupt or<br/>max attempts"| TDLT[["docqa.document.uploaded.dlt<br/>error in headers"]]
    end
    WRK -->|"same parse, chunk, embed"| PARSE

    Q["Question"] --> CACHE{"Redis answer cache<br/>key: question, k, mode,<br/>corpus revision"}
    CACHE -->|"hit"| ANS
    CACHE -->|"miss"| MODE{"mode"}
    MODE -->|"bm25, vector, hybrid"| BM["BM25 (own Okapi)<br/>+ numpy cosine,<br/>in process"]
    MODE -->|"pg, pg-fts, pg-vector"| SQL["Postgres in SQL:<br/>ts_rank_cd full-text<br/>+ pgvector HNSW"]
    DB -->|"load index"| BM
    PG -->|"load index"| BM
    PG --> SQL
    BM --> RRF["Reciprocal Rank Fusion<br/>w / (60 + rank), in Python"]
    SQL --> RRF
    RRF --> TOP["top k passages<br/>with each retriever's scores"]

    TOP --> GATE{"support gate<br/>idf weighted term coverage<br/>(idf counted in SQL in pg mode)"}
    GATE -->|"below MIN_SUPPORT"| NF["Not found in the documents."]
    GATE -->|"pass"| GEN["generate<br/>extractive stand-in,<br/>OpenAI or Anthropic"]
    GEN --> CHECK["citation check<br/>parse [n], drop invalid sentences"]
    CHECK -->|"no valid sentence"| NF
    CHECK --> ANS["answer + citations<br/>title, page, snippet"]
    ANS -.->|"SET EX 300 s"| RD
    ANS -.->|"question.answered<br/>non-blocking"| TQ[["docqa.question.answered"]]
    TQ -.-> AGG["python -m docqa analytics<br/>refusal rate, mean support"]
    AGG -.->|"idempotent on event_id"| PG

    EVQ["queries.jsonl<br/>labelled pages"] --> EV["eval: recall@k, MRR, nDCG<br/>per mode, citations, refusals"]
    EV -.-> TOP
    EV -.-> ANS

    subgraph WEB["Web UI: frontend/, separate image"]
        USER["Browser"] --> UI["Document Q&A<br/>React, nginx"]
    end
    UI -->|"/api/ proxied: /health, /documents,<br/>/search, /ask"| API["FastAPI<br/>docqa.api"]
    API --> Q
    API --> UP
    API --> UP202
```

</details>

## Design decisions

* **Chunks never cross a page.** Each page is normalised on its own (wrapped lines joined, hyphenated line breaks repaired, running headers and footers removed: lines at the very top or bottom of a page that repeat word for word on most pages, or differ only by the page number), split into sentences and grouped into chunks of at most 120 words with a one sentence overlap. A chunk stores its page number and character offsets into the stored page text, so a citation always names exactly one page and `page_text[start:end]` gives back the chunk.
* **Idempotent ingestion by content hash.** A document's id is the first 16 hex characters of the SHA-256 of the file bytes. Ingesting the same bytes again, under any file name, returns the existing document without re-chunking or re-embedding. A changed file with the same name replaces the old version in one transaction. If its new content is already stored under another name, the old version of this name is deleted (`created` false, `replaced` set) and the content stays listed under the other name; if that other file changes later, upload this one again. There is no endpoint that only deletes.
* **BM25 written by hand.** Okapi BM25 with the Lucene style idf `ln(1 + (N - df + 0.5) / (df + 0.5))`, configurable `k1` and `b`, a small English stopword list and a light suffix stripper (plural, -ing, -ed, final -e), not a full stemmer. Words of other scripts and accented words are whole tokens ("Größe", "दिन"); languages that write no spaces between words (Chinese, Japanese, Thai) are not segmented, so keyword search and the support gate do not work well for them. The document title is indexed with every chunk.
* **Embedder behind a protocol, with an honest stand-in.** The offline default is `HashingEmbedder`, a stand-in and not a trained model: stemmed word unigrams, word bigrams and character trigrams are hashed (BLAKE2b) into 1024 signed dimensions, log scaled and L2 normalised. It only captures surface overlap. `OpenAIEmbedder` calls the embeddings endpoint over plain HTTP when `OPENAI_API_KEY` is set. The store records which embedder built its vectors, and a process that starts with a different one re-embeds every chunk. Processes that still run with the old embedder then answer 503 (the worker stops) until they are restarted, because vectors of two models cannot be compared; they never mix them.
* **Fusion by rank, not by score.** BM25 scores and cosine similarities live on different scales, so hybrid mode uses weighted Reciprocal Rank Fusion, `sum of w / (k + rank)` with `k = 60`. Every hit returns its fused score plus each retriever's rank and raw score, so the ranking can be explained.
* **Refuse before generating.** The support gate takes the idf weighted share of the question's terms that appear in each of the top three passages and refuses below `MIN_SUPPORT` (0.45). Terms that never occur in the corpus carry the largest idf, so a question about a "Denver office" scores low even when "office" matches. The gate runs before any model call, which also saves the call.
* **Citations are checked, not trusted.** The prompt numbers the sources and asks for `[n]` after every sentence or exactly "Not found in the documents.". The reply is split into sentences (`Sentence. [1]` and `Sentence [1].` are both accepted, as are `[1, 2]` and `[1][2]`); every item of a list counts as a sentence of its own; a sentence with no citation or with a number outside the retrieved sources is dropped (`CITATION_POLICY=drop`) or kept with its issue (`flag`). If no valid sentence remains, the answer becomes a refusal. The same check runs on the stand-in's output.
* **An outage is not a refusal.** When the model times out, answers with an error, or its reply is cut off or declined, `/ask` answers 503, not "Not found in the documents.": the documents may well hold the answer. The provider's own text goes to the log only, because it can hold account details. The same goes for the embeddings API and the database.
* **Text is quoted as it was printed.** Ligatures, wide letters and special spaces are normalised, but superscripts and fractions are kept, so "10⁵ N" is never stored or cited as "105 N".
* **What one file may cost is limited.** The size of a file says little about the work in it (a 3 MB PDF can hold 20,000 pages that share one content stream), so parsing also stops at `MAX_PDF_PAGES`, `MAX_DOCUMENT_CHARS` and `PARSE_TIMEOUT_S`. PDFs encrypted with AES are refused with a clear message; they need the package `cryptography`, which is not installed here.
* **Extractive stand-in answerer.** Without a model key, `ExtractiveAnswerer` returns the one or two sentences from the top three passages that best cover the question's terms, verbatim, each with its source number. It is a stand-in for an LLM, not a language model: it never paraphrases or combines facts. For a list item it keeps the list's lead-in, so "The warranty does not cover:" is not lost.
* **Evaluation at page level.** Labels are (document, page) pairs, which survive changes to chunk size. Chunk rankings are collapsed to page rankings (first occurrence wins) before computing recall@k, MRR@10 and nDCG@5 with binary relevance.
* **Sample PDFs are generated and reproducible.** `scripts/pdfwriter.py` is a dependency free PDF 1.4 writer (Helvetica and Helvetica-Bold, standard glyph widths for wrapping, running footers). Its output is byte for byte deterministic, and a test checks that the committed PDFs match their source text.
* **Postgres is the system of record when it is configured, SQLite stays the offline default.** `open_store` returns a `PgStore` when `DATABASE_URL` is set and the SQLite `Store` otherwise; both have the same methods, so the service, the API, the worker and the evaluation do not care which one they hold. `PgStore` uses a `psycopg_pool` connection pool, parameterised SQL only, and one transaction per write (a document with its pages, chunks, vectors and the revision bump). A unique constraint on `source` plus `SELECT ... FOR UPDATE` on the previous version makes "a changed file with the same name replaces the old one" safe with several workers, and a unique violation on `sha256` from two workers storing the same bytes at once turns into `created: false` (a test runs exactly that race).
* **Retrieval in SQL, fusion in Python.** The `pg` mode runs two queries: full-text search (`to_tsquery('english', ...)` with the question's words joined by `|`, because `plainto_tsquery` would AND every word, ranked by `ts_rank_cd` with length normalisation 1) and a pgvector nearest neighbour query (`ORDER BY embedding <=> $q LIMIT n`, served by the HNSW index, with `hnsw.ef_search` raised to at least n so the index returns enough rows). The two rankings go through the same `rrf_fuse` as the in-process hybrid mode. `pg-fts` and `pg-vector` run one side alone. With `DATABASE_URL`, `POST /ask` uses `pg` by default (`ASK_MODE`), so answering never loads the corpus into process memory; the in-process modes still work on the same data, loaded from Postgres and cached per revision.
* **The support gate counts its idf in SQL with the BM25 tokenizer.** Each chunk row keeps `terms`, the distinct terms of the project's own tokenizer, behind a GIN index. In pg mode the gate asks Postgres for the document frequency of the question's terms only (`terms @> ARRAY[t]`), so the idf values are exactly the in-process BM25 ones (a test checks equality) and a question gets the same support score in either mode when the same passages come back.
* **The vector column follows the embedder.** Migration 001 creates `vector(1024)`, the stand-in's size. When every chunk is re-embedded by a model with another dimension (for example 1536 for `text-embedding-3-small`), the store changes the column type and Postgres rebuilds the HNSW index, in the same transaction as the new vectors; storing a vector of another dimension next to old ones is refused.
* **Plain SQL migrations with a tiny runner.** `docqa/migrations/NNN_name.sql` files are applied in order, each in its own transaction, recorded in `schema_migrations` with their SHA-256 (an edited, already applied file is an error), under a Postgres advisory lock so the API, the worker and an init container can start together. `DB_SCHEMA` selects the schema, which is how the tests and `make eval-pg` isolate themselves.
* **Redis for what it is good at, never required.** Answers and query embeddings are cached with TTLs, the corpus revision is an `INCR` counter that is part of every answer key, and the upload rate limit is a fixed window counter updated by one Lua script (INCR and PEXPIRE together). Every Redis call has a 0.5 second timeout and fails open: with Redis down `/ask` answers uncached and uploads are not limited, and the errors are counted under `cache` in `/health`. Details in [Data stores](#data-stores).
* **In Kafka mode, Kafka is the ingestion transport.** The API only stores the bytes (content addressed, so a second write is a no-op) and publishes `document.uploaded`; it answers 202 only after the broker acknowledged the event (acks=all), and 503 if it did not. The worker owns parsing, chunking and embedding, so a slow PDF or a slow embedding API never holds an HTTP request, and workers scale by adding members to the consumer group. With Postgres the API and the worker share the database, bytes included (`upload_blobs`), so they need no shared volume; without it they share the SQLite file and a blob folder. `GET /documents` reads its `queued`, `ingested` or `failed` status from the same store.
* **At-least-once plus an idempotent consumer.** The worker commits a record's offset only after the store write and the broker's acknowledgement of `document.ingested`; the content hash that already made re-ingestion a no-op makes a redelivered record harmless. Details, failure classes and what happens when the broker is down are in [Kafka design](#kafka-design).
* **Analytics never touch the answer.** `question.answered` goes through a separate producer with a bounded buffer and a background delivery thread; a full buffer or a broker outage drops the event and counts it, and `/ask` neither waits nor fails. The event carries a SHA-256 of the normalised question, not its text, unless `ANALYTICS_INCLUDE_QUESTION=true`. A cached answer still produces an event, marked `cache_hit: true`.
* **Uploads are opt in.** `POST /documents` requires `X-API-Key`, compared in constant time against every configured key (`DOCQA_API_KEY` takes a comma separated list, one key per client). If no key is set it returns 503 instead of accepting unauthenticated writes. **Reading is open:** `/ask`, `/search`, `/documents` and `/health` have no login, so anyone who can reach the API can read the documents and spend the model budget. Restrict who can reach it; the cloud overlays admit only the address ranges you name.
* **Requests are checked before their body is read.** FastAPI would store a whole upload on disk, or read a whole JSON body into memory, before any check of its own. A small ASGI middleware refuses an upload without a valid key unread, stops at `MAX_UPLOAD_MB` plus 1 MB for the form, and stops JSON bodies at 64 KB.

## Quick start

Requires Python 3.12 or 3.13. No API key is needed.

```bash
make install          # pip install -r requirements-dev.txt
make ingest-sample    # parse, chunk, embed and store the sample corpus in var/docqa.db
make ask              # asks the default question below
```

For the web UI, start the API with `make run` and then `make ui-install && make ui` (Node 22), and open http://localhost:5173; details in [Web UI](#web-ui-document-qa).

Output of `make ingest-sample`, local run:

```
added    data/sample/employee-handbook.pdf  id=783d81be6441fbb4 pages=4 chunks=11 title='Employee Handbook'
added    data/sample/it-security-policy.pdf  id=91058b2ae0314219 pages=4 chunks=8 title='IT Security Policy'
added    data/sample/office-guide.md  id=e189a07b1b1a7099 pages=1 chunks=2 title='Alder Falls Office Guide'
added    data/sample/product-warranty-guide.pdf  id=c3153854755f37c8 pages=4 chunks=8 title='Product Warranty Guide'
added    data/sample/travel-expense-policy.pdf  id=e4205707296ea8de pages=4 chunks=9 title='Travel and Expense Policy'
store: 5 documents, 38 chunks (hashing-stand-in-1024, sqlite)
```

Running it again prints `skipped` for every file and the store keeps 5 documents and 38 chunks.

The sample corpus is synthetic: four policy and product documents and one office guide for Larkspur Field Instruments, a fictional maker of weather stations. The four PDFs (4 pages each) are generated from `data/sample/source/*.txt` with `make sample`; the office guide is Markdown.

### Ask from the command line

All outputs below are from a local run on the sample data with the stand-in embedder and the stand-in answerer.

```bash
make ask
# Full-time employees receive 27 days of paid annual leave per calendar year, in addition to public
# holidays [1].
# [1] Employee Handbook, page 3: Full-time employees receive 27 days of paid annual leave per calendar year, in addition to public holidays.
#
# support 1.000 (MIN_SUPPORT 0.45), generator extractive-stand-in, mode hybrid

make ask Q="Can employees bring their dogs to the office?"
# Not found in the documents.
#
# refused: support 0.209 is below MIN_SUPPORT 0.45
```

`python -m docqa ask "..." --json` prints the full response, including per sentence citation checks and the scores of every retrieved passage.

Two limits of the stand-ins are visible on the sample set, and both are the reason a real embedding model and LLM are supported:

```bash
make ask Q="How many vacation days do full-time staff get per year?"
# Not found in the documents.
#
# refused: support 0.447 is below MIN_SUPPORT 0.45

make ask Q="How much does the Care Plus extended warranty cost?"
# Care Plus extends the warranty of an LF-200, LF-450 or LF-610 to a total of five years from the date
# of delivery [1]. After the first 12 months, recalibration is a paid service unless the customer has
# the Care Plus extended warranty [2].
```

The first is a false refusal: retrieval ranks the right page first (see the next section), but "vacation" never occurs in the documents, which say "annual leave", so the lexical support gate refuses. The second is a weak answer: the extractive stand-in picks the sentences with the most question terms and misses the sentence that states the price (15 percent of the list price). Both answers are still correctly cited.

### Search modes and per-retriever scores

```bash
make search Q="How many vacation days do full-time staff get per year?"
# 1. Employee Handbook, page 3  score 0.0328  bm25 #1 (7.021)  vector #1 (0.268)
#    Annual leave Full-time employees receive 27 days of paid annual leave per calendar year, ...
# 2. Employee Handbook, page 3  score 0.0323  bm25 #2 (5.930)  vector #2 (0.182)
#    A doctor's note is required from the fourth calendar day of sickness. Sick days do not ...
# 3. Employee Handbook, page 1  score 0.0313  bm25 #5 (3.449)  vector #3 (0.178)
#    The standard working week is 38 hours, spread over Monday to Friday. Larkspur uses ...
# (5 results, shortened here)
```

The fused score of the top hit is `1/61 + 1/61 = 0.0328`, because both retrievers ranked it first. `--mode bm25` and `--mode vector` show one retriever alone; there `score` is the BM25 score or the cosine similarity.

### HTTP API

```bash
make run              # serves on http://localhost:8000 with DOCQA_API_KEY=dev-api-key
```

In a second terminal:

```bash
export DOCQA_API_KEY=dev-api-key

curl -s localhost:8000/health
# {"status":"ok","documents":5,"chunks":38,"store":"sqlite","ask_mode":"hybrid","embedder":"hashing-stand-in-1024",
#  "generator":"extractive-stand-in","modes":["bm25","vector","hybrid"],"cache":null,"ingest_mode":"sync","events":{"kafka":false,"uploads":null,"analytics":null}}

# uploads need the key
curl -s -o /dev/null -w '%{http_code}\n' -X POST localhost:8000/documents \
  -F file=@examples/calibration-lab-rules.md                                  # 401
curl -s -X POST localhost:8000/documents -H "X-API-Key: $DOCQA_API_KEY" \
  -F file=@examples/calibration-lab-rules.md
# {"created":true,"replaced":null,"id":"331bde37121e7ce9","slug":"calibration-lab-rules",
#  "title":"Calibration Laboratory Rules","source":"calibration-lab-rules.md",
#  "content_type":"text/markdown",...,"pages":1,"chunks":1,...}
# the same upload again returns "created":false and the same id
curl -s localhost:8000/documents        # every stored document, each with "status":"ingested"
curl -s -o /dev/null -w '%{http_code}\n' -X POST localhost:8000/documents \
  -H "X-API-Key: $DOCQA_API_KEY" -F file=@Makefile                            # 415

curl -s -X POST localhost:8000/ask -H 'Content-Type: application/json' \
  -d @examples/ask_request.json
```

Excerpt of the `/ask` response (the full response also lists `mode`, `sentences`, `dropped_sentences` and all five `sources`):

```json
{
  "question": "How often are reference thermometers recalibrated?",
  "answer": "Reference thermometers and pressure gauges are recalibrated by an accredited external laboratory every 12 months [1].",
  "refused": false,
  "reason": null,
  "support": 0.6806,
  "generator": "extractive-stand-in",
  "citations": [
    {"n": 1, "doc_id": "331bde37121e7ce9", "title": "Calibration Laboratory Rules", "page": 1,
     "chunk_id": 39,
     "snippet": "Reference thermometers and pressure gauges are recalibrated by an accredited external laboratory every 12 months."}
  ],
  "sources": [
    {"n": 1, "title": "Calibration Laboratory Rules", "page": 1, "score": 0.032787,
     "bm25": {"rank": 1, "score": 11.7388}, "vector": {"rank": 1, "score": 0.3382}},
    {"n": 2, "title": "Product Warranty Guide", "page": 2, "score": 0.032258,
     "bm25": {"rank": 2, "score": 2.6729}, "vector": {"rank": 2, "score": 0.2164}}
  ]
}
```

A question the documents do not cover:

```bash
curl -s -X POST localhost:8000/ask -H 'Content-Type: application/json' \
  -d '{"question": "Which airline gives the company a corporate discount?"}'
# "answer": "Not found in the documents.", "refused": true,
# "reason": "support 0.173 is below MIN_SUPPORT 0.45", "citations": []
```

### Retrieval and answer evaluation

`data/eval/queries.jsonl` holds 40 labelled queries: 32 answerable ones, each with the (document, page) pairs that answer it, several phrased with words the documents never use ("vacation days" for annual leave, "SMS codes" for text message codes), and 8 that the documents cannot answer. `make eval` ingests the sample into a separate store (`var/eval.db`, so API uploads do not change the numbers), runs every query and writes per query details to `var/eval_report.json`.

```bash
make eval
```

Local run on the sample data with the stand-in embedder (`hashing-stand-in-1024`) and the stand-in answerer:

| Mode | Recall@1 | Recall@3 | Recall@5 | MRR@10 | nDCG@5 |
|------|----------|----------|----------|--------|--------|
| bm25 | 0.984 | 1.000 | 1.000 | 1.000 | 0.998 |
| vector (stand-in) | 0.938 | 0.984 | 1.000 | 0.964 | 0.974 |
| hybrid (RRF) | 0.984 | 1.000 | 1.000 | 1.000 | 0.998 |

| Answer metric | Value |
|---------------|-------|
| Answerable queries answered | 26 of 32 |
| Answer sentences with a valid citation | 1.000 |
| Citations pointing to a labelled relevant page | 0.964 |
| Answerable queries with at least one relevant citation | 0.812 |
| Unanswerable queries refused | 8 of 8 |

How to read these numbers:

* The corpus is small (5 documents, 17 pages, 38 chunks), so retrieval is close to its ceiling and the numbers say little about large collections; the value is the harness. One query has two relevant pages, so the best possible recall@1 is 0.984. On this corpus hybrid search matches BM25 and does not beat it, because the stand-in embedder only sees surface overlap. With a real embedding model the vector side would add matches on meaning that BM25 cannot make.
* Valid citations are 1.000 by construction for the extractive stand-in; the metric matters for LLM answers, where the post-processing drops invalid sentences.
* The 6 unanswered answerable queries are false refusals: 4 by the support gate (paraphrases such as "vacation days" for "annual leave") and 2 by the stand-in answerer, which found no sentence that covers enough of the question.

The report also sweeps the support threshold, using the support score recorded for every query:

| MIN_SUPPORT | Answerable passing the gate | Unanswerable refused by the gate |
|-------------|-----------------------------|----------------------------------|
| 0.30 | 32 of 32 | 6 of 8 |
| 0.35 | 31 of 32 | 6 of 8 |
| 0.40 | 31 of 32 | 8 of 8 |
| 0.45 | 28 of 32 | 8 of 8 |
| 0.50 | 26 of 32 | 8 of 8 |
| 0.55 | 26 of 32 | 8 of 8 |
| 0.60 | 23 of 32 | 8 of 8 |

The default of 0.45 was chosen by looking at this same query set, so the refusal results above are optimistic; a held out set would be needed for an unbiased estimate.

#### The same evaluation on PostgreSQL

`make eval-pg` ingests the sample into the schema `eval` of the database at `PG` and runs the same queries in all six modes: the three in-process modes on chunks loaded from Postgres, and the three SQL modes. Local run against PostgreSQL 16 with pgvector 0.6.0, same stand-in embedder and answerer:

| Mode | Recall@1 | Recall@3 | Recall@5 | MRR@10 | nDCG@5 |
|------|----------|----------|----------|--------|--------|
| bm25 (in process) | 0.984 | 1.000 | 1.000 | 1.000 | 0.998 |
| vector (numpy) | 0.938 | 0.984 | 1.000 | 0.964 | 0.974 |
| hybrid (RRF) | 0.984 | 1.000 | 1.000 | 1.000 | 0.998 |
| pg-fts (`ts_rank_cd`) | 0.875 | 0.984 | 1.000 | 0.927 | 0.947 |
| pg-vector (pgvector, HNSW) | 0.938 | 0.984 | 1.000 | 0.964 | 0.974 |
| pg (RRF of the two) | 0.938 | 0.984 | 1.000 | 0.969 | 0.977 |

Answers from the `pg` mode (the default `ASK_MODE` with Postgres): 25 of 32 answerable queries answered, citation validity 1.000, cited page precision 0.929, 0.781 of answerable queries with a relevant citation, 8 of 8 unanswerable refused. With `--ask-mode hybrid` on the same database the answer metrics are the SQLite ones above (26 of 32, 0.964, 0.812, 8 of 8).

Why the numbers differ:

* The in-process modes give exactly the SQLite numbers: same chunks, same vectors, same code. `pg-vector` equals `vector` too: the cosine similarities agree to 1e-5 and the order is the same (a test checks ten questions); on 38 rows the HNSW search finds the true nearest neighbours. On a large corpus HNSW is approximate and `hnsw.ef_search` trades recall for speed.
* The difference is the keyword side. `ts_rank_cd` has no inverse document frequency: a match on "work" or "employee", which occur everywhere, counts as much as a match on "laptop" or "USB", while BM25 weights rare terms up. It also uses Postgres' English Snowball stemmer and stopword list instead of the project's tokenizer ("use" is a stopword here, not there). Four queries lose their first place page to it (q11 laptop return, q15 USB stick, q16 lost phone, q18 firmware signing keys), and fusing with the vector side recovers part of that (recall@1 0.938, not 0.875).
* One more answer is refused in pg mode (q15 "Can I use a USB stick on my work laptop?", support 0.312 against 0.475 in hybrid): the passage that answers it is no longer in the top three the support gate looks at. q18 cites an extra, irrelevant page next to the right one, which lowers the cited page precision.
* Normalisation 1 (divide by 1 + log of the chunk length) was chosen before looking at results, to mirror BM25's length normalisation. Tried afterwards on the same set: normalisation 0 or 32 gives pg-fts recall@1 0.906 and normalisation 2 gives 0.859. Picking one of those because of this set would be tuning on the test data, and none closes the gap to BM25. A production system on Postgres would add idf (for example a `ts_rank` variant over a term statistics table, or the `terms` column this schema already keeps) or use BM25 in an extension; the point here is to show both paths on the same data and measure the difference.

### Use a real model

```bash
export OPENAI_API_KEY=...        # OpenAI embeddings and, unless Anthropic is also set, OpenAI answers
export ANTHROPIC_API_KEY=...     # Anthropic answers (preferred when both keys are set)
make ingest-sample               # the store re-embeds every chunk when the embedder changes
make ask
```

`LLM_PROVIDER=stub|openai|anthropic` and `EMBEDDINGS_PROVIDER=hashing|openai` override the automatic choice. The adapters are plain `httpx` calls (OpenAI Chat Completions and embeddings, Anthropic Messages) and are tested against a mocked transport only; no real API was called while building this project, so no numbers are shown for them.

### PostgreSQL and Redis

Everything above runs on SQLite. Against a local PostgreSQL 16 with pgvector 0.6.0 and Redis 7 (here at `PG=postgresql://portfolio:portfolio@localhost:5432/docqa` and `REDIS=redis://localhost:6379/5`, the Makefile defaults; with the containers of `docker compose up -d postgres redis` add `PG=postgresql://docqa:docqa-local@localhost:5432/docqa` to each make command, because compose creates its own user):

```bash
make migrate
# applied  001_documents_and_chunks
# applied  002_question_events
# applied  003_text_version
# schema public: 3 migrations applied, 3 new
make ingest-pg
# added    data/sample/employee-handbook.pdf  id=783d81be6441fbb4 pages=4 chunks=11 title='Employee Handbook'
# ...    (the same five documents as with SQLite)
# store: 5 documents, 38 chunks (hashing-stand-in-1024, postgres)
make ingest-pg                     # again: every file "skipped", nothing written
make migrate                       # again: "3 migrations applied, 0 new"
```

The `pg` mode with both retrievers' ranks and raw scores (`fts` is `ts_rank_cd`, `vector` is cosine similarity from pgvector):

```bash
DATABASE_URL=$PG python -m docqa search "How many vacation days do full-time staff get per year?" --mode pg
# 1. Employee Handbook, page 3  score 0.0328  fts #1 (0.275)  vector #1 (0.268)
# 2. Employee Handbook, page 3  score 0.0320  fts #3 (0.207)  vector #2 (0.182)
# 3. Employee Handbook, page 1  score 0.0313  fts #5 (0.139)  vector #3 (0.178)
# (5 results, shortened here)
DATABASE_URL=$PG python -m docqa ask "How many days of annual leave do full-time employees get?"
# Full-time employees receive 27 days of paid annual leave per calendar year, in addition to public
# holidays [1].
# [1] Employee Handbook, page 3: Full-time employees receive 27 days of paid annual leave per calendar year, in addition to public holidays.
#
# support 1.000 (MIN_SUPPORT 0.45), generator extractive-stand-in, mode pg
```

The vector scores are the ones numpy computes in the in-process mode (0.268, 0.182, 0.178 in the SQLite walkthrough above).

The API on Postgres and Redis, started with a small upload limit so the 429 shows quickly (all output from one local run):

```bash
UPLOAD_RATE_LIMIT=3 make run-pg
curl -s localhost:8000/health
# {"status":"ok","documents":5,"chunks":38,"store":"postgres","ask_mode":"pg","embedder":"hashing-stand-in-1024",
#  "generator":"extractive-stand-in","cache":{"redis":true,"prefix":"docqa:","answer_ttl_s":300,"embedding_ttl_s":86400,
#  "answer_hits":0,"answer_misses":0,"embedding_hits":0,"embedding_misses":0,"revision_bumps":0,"rate_limited":0,
#  "errors":0,"upload_rate_limit":"3/60s"},"ingest_mode":"sync","events":{"kafka":false,"uploads":null,"analytics":null}}

curl -s -D - -X POST localhost:8000/documents -H "X-API-Key: $DOCQA_API_KEY" -F file=@examples/calibration-lab-rules.md
# x-ratelimit-limit: 3
# x-ratelimit-remaining: 2
# {"created":true,"replaced":null,"id":"331bde37121e7ce9",...}      the corpus revision in Redis is now 1

curl -s -D - -X POST localhost:8000/ask -H 'Content-Type: application/json' -d @examples/ask_request.json
# x-cache: miss       "mode":"pg", the same answer and citation as in the SQLite walkthrough, support 0.6806
curl -s -D - -X POST localhost:8000/ask -H 'Content-Type: application/json' -d @examples/ask_request.json
# x-cache: hit        byte for byte the same body

# two more uploads of the same file (201, "created": false; they still count), then:
curl -s -D - -X POST localhost:8000/documents -H "X-API-Key: $DOCQA_API_KEY" -F file=@examples/calibration-lab-rules.md
# HTTP/1.1 429, x-ratelimit-remaining: 0, retry-after: 2      (seconds until the current minute ends)
# {"detail":"upload rate limit exceeded for this API key"}
```

The first sources of that answer, now with `fts` next to `vector` (`bm25` is null in pg mode):

```json
{"n": 1, "chunk_id": 39, "doc_id": "331bde37121e7ce9", "title": "Calibration Laboratory Rules", "page": 1, "score": 0.032787,
 "bm25": null, "vector": {"rank": 1, "score": 0.3382}, "fts": {"rank": 1, "score": 0.1216}}
{"n": 2, "chunk_id": 24, "doc_id": "c3153854755f37c8", "title": "Product Warranty Guide", "page": 2, "score": 0.032258,
 "bm25": null, "vector": {"rank": 2, "score": 0.2164}, "fts": {"rank": 2, "score": 0.0474}}
```

Then each of the 40 evaluation questions twice through HTTP on localhost (first a miss, then a hit, each checked by its `X-Cache` header): median latency 7.3 ms on a miss (p90 10.1 ms) and 2.3 ms on a hit (p90 2.7 ms), measured with `httpx` in one local run. With the stand-ins a miss is cheap; with an LLM a miss costs a model call and the hit saves all of it. The Redis keys after that run: `docqa:corpus:rev`, one `docqa:answer:<sha256>` per question and k and mode, one `docqa:emb:hashing-stand-in-1024:<sha256>` per distinct question, and `docqa:ratelimit:upload:<key id>:<window>`.

### The Kafka flow without a broker

`make kafka-demo` (`python -m scripts.kafka_demo`) wires the API and the worker exactly as in Kafka mode, but to the in-memory broker in `docqa/events/memory.py`, and prints every record that crosses it. The records below are from a local run of that script; they are what the code produces, but they did not pass through a real broker.

```
== POST /documents (Kafka mode)
202 {"id": "783d81be6441fbb4", "sha256": "783d81be...611856c", "source": "employee-handbook.pdf", "status": "queued",
     "attempts": 0, "error": null, "correlation_id": "req-7f3a", ...,
     "event": {"topic": "docqa.document.uploaded", "partition": 2, "offset": 0}}
== GET /documents/{id} before the worker: queued
== worker
worker stats: {"consumed": 1, "ingested": 1, "already_stored": 0, "superseded": 0, "retries": 0, "waits": 0,
               "dead_lettered": 0, "poison": 0, "committed": 1, "commit_failures": 0, "consumer_errors": 0,
               "lag": {"docqa.document.uploaded[0]": 0, "docqa.document.uploaded[1]": 0, "docqa.document.uploaded[2]": 0}}
== GET /documents/{id} after the worker: ingested 11 chunks
```

The `document.uploaded` record (key, headers and value as published):

```json
{
  "topic": "docqa.document.uploaded", "partition": 2, "offset": 0, "key": "783d81be6441fbb4",
  "headers": {"event-type": "document.uploaded", "schema-version": "1", "content-type": "application/json",
              "producer": "docqa-api", "correlation-id": "req-7f3a"},
  "value": {"content_type": "application/pdf", "document_id": "783d81be6441fbb4",
            "event_id": "6fd226291bc448ac97067b2869f2c152", "filename": "employee-handbook.pdf",
            "occurred_at": "2026-12-16T04:00:17.260Z",
            "sha256": "783d81be6441fbb481f4438286d8d9a6c7e854254ffa04c636f5891ed611856c", "size_bytes": 10205}
}
```

The worker's `document.ingested` record has the same key, so it lands in the same partition number, and carries the upload's correlation id:

```json
{"already_stored": false, "attempts": 1, "chunks": 11, "document_id": "783d81be6441fbb4", "duration_ms": 21.69,
 "embedder": "hashing-stand-in-1024", "event_id": "2fe23534687841b59d3b14812bba1ccf",
 "occurred_at": "2026-12-16T04:00:17.310Z", "pages": 4, "replaced": null,
 "sha256": "783d81be6441fbb481f4438286d8d9a6c7e854254ffa04c636f5891ed611856c",
 "source": "employee-handbook.pdf", "title": "Employee Handbook"}
```

`POST /ask` with "How many days of annual leave do full-time employees get?" publishes, keyed by the question's hash:

```json
{"citation_count": 1, "event_id": "577bc30bfdfd44a39891bcd5af60be7e", "generator": "extractive-stand-in",
 "latency_ms": 5.61, "mode": "hybrid", "occurred_at": "2026-12-16T04:00:17.408Z",
 "question_sha256": "c96ca9dc596700b5e128051a56ad41f7a47b783f521f36eb9cff98eeff1d8b3d",
 "reason": null, "refused": false, "source_count": 5, "support": 1.0,
 "top_source": {"bm25": {"rank": 1, "score": 7.2469}, "chunk_id": 7, "doc_id": "783d81be6441fbb4",
                "fused_score": 0.032787, "page": 3, "vector": {"rank": 1, "score": 0.4334}}}
```

A corrupt PDF is accepted (202; the API does not parse in Kafka mode), fails in the worker, and its original record goes to the dead-letter topic with these headers added to the original ones:

```
"dlt-reason": "non-retriable", "dlt-error-type": "IngestError",
"dlt-error-message": "cannot read PDF: Stream has ended unexpectedly", "dlt-attempts": "1",
"dlt-original-topic": "docqa.document.uploaded", "dlt-original-partition": "0", "dlt-original-offset": "0",
"dlt-original-timestamp": "1797393617417", "dlt-consumer-group": "docqa-ingest", "dlt-failed-at": "2026-12-16T04:00:17.421Z"

== GET /documents/{id}: failed | IngestError: cannot read PDF: Stream has ended unexpectedly
```

The analytics consumer over the two questions of the demo (one answered, one refused):

```
{"questions": 2, "refused": 1, "refusal_rate": 0.5, "mean_support": 0.5835, "mean_latency_ms": 3.29, "mean_citations": 0.5,
 "documents_ingested": 1, "chunks_ingested": 11, "duplicates_skipped": 0, "invalid_events": 0}
```

### Kafka, Postgres and Redis together

A local run of the processes against the local Kafka 3.9.0 broker, Postgres and Redis, with `INGEST_MODE=kafka`, `DB_SCHEMA=demo`, `REDIS_PREFIX=docqa:demo:` and topic names with a `demo7.` prefix (the broker is shared, so the run used its own topics and deleted them afterwards). The API (`uvicorn`) and the worker (`python -m docqa worker`) were two processes sharing only Postgres and Redis:

```bash
curl -s -X POST localhost:8000/documents -H "X-API-Key: $DOCQA_API_KEY" -F file=@examples/calibration-lab-rules.md
# {"id":"331bde37121e7ce9",...,"status":"queued","attempts":0,...,"event":{"topic":"demo7.document.uploaded","partition":2,"offset":0}}
curl -s localhost:8000/documents/331bde37121e7ce9     # "queued", one second later "ingested" with 1 chunk
# worker stats at shutdown: {"consumed": 1, "ingested": 1, ..., "committed": 1, ..., "lag": {... all 0}}
# Postgres: 1 row in upload_blobs (619 bytes); no blob folder was created

curl -s -D - -X POST localhost:8000/ask ... -d @examples/ask_request.json            # x-cache: miss
curl -s -D - -X POST localhost:8000/ask ... -d @examples/ask_request.json            # x-cache: hit
curl -s -D - -X POST localhost:8000/ask ... -d '{"question": "Can employees bring their dogs to the office?"}'   # x-cache: miss, refused

python -m docqa analytics --idle-timeout 8
# {"questions": 3, "refused": 1, "refusal_rate": 0.3333, "mean_support": 0.5242, "mean_latency_ms": 5.7, "mean_citations": 0.667,
#  "documents_ingested": 1, "chunks_ingested": 1, "duplicates_skipped": 0, "invalid_events": 0, "stored_in_postgres": 3}
python -m docqa analytics-report
# [{"day": "2026-12-16", "questions": 3, "refused": 1, "refusal_rate": 0.3333, "mean_support": 0.5242,
#   "mean_latency_ms": 5.7, "cache_hits": 1, "distinct_questions": 2}]
```

The cache hit is in the daily numbers because every answer, cached or not, publishes `question.answered` with `cache_hit` and `mode`.

## Web UI: Document Q&A

`frontend/` is a single page app (Vite, React 19, TypeScript in strict mode, React Router, TanStack Query, Tailwind CSS v4) served in production by unprivileged nginx, which also proxies `/api/` to the FastAPI service, so the browser talks to one origin and the API needs no CORS. It only calls the HTTP API; it has no data of its own and shows an error panel ("The API is offline") when the API cannot be reached.

| Page | What it does |
|------|--------------|
| Ask (`/`) | question box, retrieval mode (the modes `/health` reports, so the pg modes appear only with Postgres, plus "Server default", which is `ASK_MODE`) and k; the answer with each `[n]` as a button that highlights its citation, the citation list (title, page, snippet), support score, mode and generator badges, dropped sentences, and the retrieved passages with their scores; a refusal is shown as "Not found in the documents." with the reason, a model outage as an error; the request id and `X-Cache` value |
| Documents (`/documents`) | the stored documents (pages, chunks, status, attempts, error); upload of a .pdf, .md or .txt file with the API key; a synchronous upload reports pages and chunks, a duplicate says under which name the content is already stored, a Kafka mode upload shows the event's topic, partition and offset and is polled every 1.5 seconds until it is ingested, failed or replaced by a newer version |
| Search (`/search`) | passages for a query in any mode, with the fused score and each retriever's rank and raw score |
| System (`/system`) | `/health`: store, embedder, generator, accepted modes, ingest mode, ingest job counts, cache and event counters |

Offline stand-ins are labelled: when the embedder or generator is a stand-in, every page carries a notice and the System page marks them. The API key for uploads is typed into the Documents page and kept in `sessionStorage` for that tab only ("Forget key" clears it); nothing is hard coded. There is no evaluation page, because the API has no evaluation endpoint (the evaluation is the `eval` command), and the System page says so.

```bash
make run                       # the API on :8000 (or run-pg, run-kafka)
make ui-install                # npm ci in frontend/ (Node 22)
make ui                        # Vite dev server on http://localhost:5173, /api proxied to :8000
make ui-check                  # lint, format check, type check, unit tests
make ui-build                  # production build in frontend/dist
make docker-build-ui           # image doc-qa-citations-ui:local (nginx on 8080, uid 101)
```

`API_PROXY_TARGET` points the dev server (and `npm run preview`) at another API; in the image, `API_UPSTREAM` (host:port, default `api:8000`) is substituted into `nginx/default.conf.template` at start. nginx serves the build with security headers (CSP, `X-Frame-Options: DENY`, `nosniff`, referrer and permissions policies), gzip, long caching for hashed assets, the SPA fallback to `index.html`, `/healthz` for probes, and allows request bodies up to 21 MB on `/api/` so the API's own limit answers with its 413.

Tests: 37 Vitest tests (Testing Library, jsdom, the API mocked with MSW) run with `npm test` in `frontend/`. The mocked responses in `src/test/fixtures.ts` were recorded from the running API, including a Kafka mode upload (queued, then ingested). They cover the API client (error details, offline detection, the 201 and 202 upload shapes), the Ask page (answer, citation highlighting, refusal, model outage, mode list from `/health`, offline API), the Documents page (upload with and without a valid key, wrong file type, duplicate, a duplicate that retired an old version, Kafka upload polled from queued to ingested, a failed and a replaced job), Search and System.

Verified here, local run: the production build (`npm run build`, 153 modules, 378 kB of JavaScript, 117 kB gzipped) was served with `npm run preview` and its `/api` proxy pointed at `make run`-style API on SQLite with the sample corpus. Through the UI's origin: `/` and the deep link `/documents` returned 200; `/api/health` reported 5 documents, 38 chunks and modes `bm25, vector, hybrid`; asking "How many days of annual leave do full-time employees get?" answered "Full-time employees receive 27 days of paid annual leave per calendar year, in addition to public holidays [1]." with support 1.0 in hybrid mode, five sources and citation 1 on Employee Handbook, page 3, plus an `X-Request-ID` header; "What is the capital of Mars?" was refused with "support 0.000 is below MIN_SUPPORT 0.45"; a bm25 search for "warranty claim" with k 3 returned 3 passages led by Product Warranty Guide; an upload without the key got 401, with the key a one page Markdown file was stored (`created` true, 1 page, 1 chunk) and the same file again returned `created` false; a bm25 question about it was answered with a citation to that document, page 1. Not verified here: the UI in a real browser (no browser in this environment, so no screenshots), the nginx image (no Docker daemon) and the UI on Kubernetes.

## Data stores

### PostgreSQL (with pgvector): the system of record

Used when `DATABASE_URL` is set. Everything that must survive a restart and be shared by the API replicas and the workers lives here; nothing of it can be rebuilt from Redis or Kafka (Kafka keeps events for 7 days, the data must outlive that).

| Table | What | Keys, constraints and indexes |
|-------|------|-------------------------------|
| `documents` | one row per stored file: slug, title, source file name, content type, SHA-256, page count, version of the text rules that read it | `id` = first 16 hex of `sha256` (CHECK), `sha256` UNIQUE, `source` UNIQUE (one version per file name) |
| `pages` | the normalised text of every page, which chunk offsets point into | PK (`doc_id`, `page`), FK to `documents` ON DELETE CASCADE |
| `chunks` | chunk text and offsets, the document title (copied, see below), `terms text[]`, `embedding vector(1024)`, and `tsv tsvector GENERATED ALWAYS AS (to_tsvector('english', title || ' ' || text)) STORED` | identity PK; FK to `pages` ON DELETE CASCADE; `chunks_embedding_hnsw_idx` HNSW `vector_cosine_ops` (m 16, ef_construction 64); `chunks_tsv_gin_idx` GIN on `tsv`; `chunks_terms_gin_idx` GIN on `terms`; btree on `doc_id` |
| `corpus_state` | one row: the corpus revision and the embedder that built the vectors | CHECK `id = 1` |
| `ingest_jobs` | Kafka mode: queued, ingested or failed, attempts, last error, correlation id | PK `doc_id`, CHECK on `status`, index on `status` |
| `upload_blobs` | Kafka mode: the uploaded bytes until (and after) the worker ingests them | PK `sha256`, CHECK that `size_bytes` matches the data |
| `question_events` | `question.answered` events stored by the analytics consumer | PK `event_id` (idempotent sink), index on `occurred_at`; the view `question_daily` aggregates by day |
| `schema_migrations` | applied migration versions with their SHA-256 | PK `version` |

Why each piece is in Postgres:

* The title is copied into `chunks` because a generated column can only read its own row; full-text search then sees the same "title + text" that the in-process BM25 index sees.
* `terms` holds the project tokenizer's terms per chunk, so the support gate's document frequencies come from one indexed query and match the BM25 idf exactly. Postgres' own `tsvector` uses a different stemmer and stopword list, which is fine for ranking but would change the gate.
* The uploaded bytes are in `upload_blobs` (bytea) rather than on a shared volume, so the API and worker pods need no ReadWriteMany storage; uploads are capped at `MAX_UPLOAD_MB` (20). They are kept after ingestion, like the files of the folder store; a cleanup job would be needed at scale.
* A write is one transaction: the document, its pages, its chunks with vectors and terms, and the revision bump commit together, so a reader never sees half a document and the worker's "commit the offset after the write" means what it says.

Connections come from a `psycopg_pool.ConnectionPool` (`DB_POOL_MIN` 1, `DB_POOL_MAX` 5 per process, checked before use). A request waits at most 10 seconds for one and a statement runs at most 60 seconds, of which at most 30 waiting for a lock (a full re-embedding excepted); connecting takes at most 5 seconds and TCP keepalives notice a database host that vanished, unless `DATABASE_URL` sets these itself. While the database is away the API answers 503. Migrations run on startup by default (`DB_AUTO_MIGRATE`), under an advisory lock; docker compose and Kubernetes run them in a separate step instead and set it to false.

**Upgrading a store of an earlier release.** The rules that turn a file into text, sentences and terms have a version (`TEXT_VERSION` in `docqa/text.py`, now 2), stored with every document; migration 003 adds the column to Postgres, SQLite gets a small table of its own. Documents that are already there keep working as version 1. To get the corrected rules (sentences that end in "terms." or "items.", superscripts, values that were taken for page footers, words with accents or in other scripts), ingest or upload the same file again: it is then read anew instead of skipped, and keeps the name it is stored under. A document in another script than Latin should be ingested again, because its old terms do not match the new ones. Processes of both releases can run side by side during a rolling update.

### Redis: cache, revision counter and rate limit

Used when `REDIS_URL` is set. Nothing in Redis is the only copy of anything: losing all of it costs some recomputation and resets the rate limit windows.

| Key (after `REDIS_PREFIX`, default `docqa:`) | Value | TTL | Why Redis |
|-----|-------|-----|-----------|
| `corpus:rev` | integer, `INCR` after every write that changes retrieval (new or replaced document, re-embedding), by whichever process wrote: API, CLI or worker | none | one counter all API replicas read in one round trip |
| `answer:<sha256>` | the `/ask` response body as JSON; the hash covers the normalised question, k, mode, `corpus:rev`, generator, embedder, `MIN_SUPPORT` and the citation policy | `CACHE_ANSWER_TTL_S`, 300 s | shared by every replica; invalidated as a whole by the revision, cleaned up by the TTL |
| `emb:<embedder>:<sha256 of the text rules' version and the text>` | a query vector, float32 bytes | `CACHE_EMBEDDING_TTL_S`, 86400 s | a model gives the same vector for the same text, so it is never invalidated, only expired; saves an embeddings API call per repeated question (with the stand-in it saves little) |
| `ratelimit:upload:<key id>:<window>` | upload count in the current fixed window, `INCR` and `PEXPIRE` in one Lua script | `UPLOAD_RATE_WINDOW_S`, 60 s | a limit per API key that holds across all replicas; the key id is a SHA-256 prefix of the API key, never the key |

A model outage is an error and never cached. `X-Cache: hit|miss` on `/ask` says which path answered.

What happens when Redis is down: every call has a 0.5 second connect and read timeout and the code fails open. `/ask` answers without the cache (and `X-Cache: miss`), query embeddings are computed again, uploads are not rate limited, and each failure is logged and counted in `/health` under `cache.errors`, with `cache.redis` false. A test runs the API against a closed port to check this. The one real risk is a missed revision bump: if Redis is unreachable at the moment a worker commits a new document and reachable again before the next request, answers cached under the old revision can be served until their TTL (300 s) runs out. The bump failure is logged at WARNING for that reason. A worker that dies between its commit and the bump is covered: the record is delivered again, and the redelivery bumps the revision. Every process that writes the corpus needs `REDIS_URL` (the `ingest-pg` make target sets it) for the same reason.

The SQLite path has no Redis by default; `REDIS_URL` works with SQLite too (the Redis tests use SQLite).

## Kafka design

The Kafka paths are unit tested with fakes in place of the client's `Producer` and `Consumer`, the client configuration is checked by constructing real `confluent_kafka` clients, and the integration tests run here against a local Apache Kafka 3.9.0 broker (KRaft, single node): the four Kafka tests and the full stack test with Postgres and Redis pass (see [Tests](#tests)).

**Topics** (defaults; every name is configurable):

| Topic | Partitions | Key | Written by | Read by |
|-------|------------|-----|------------|---------|
| `docqa.document.uploaded` | 3 | document id | API, `POST /documents` | worker, group `docqa-ingest` |
| `docqa.document.ingested` | 3 | document id | worker | analytics consumer; any downstream indexer |
| `docqa.document.uploaded.dlt` | 1 | original key | worker | people, replay tooling |
| `docqa.question.answered` | 3 | SHA-256 of the normalised question | API, `POST /ask` | analytics, group `docqa-analytics` |

Retention is 7 days, 28 days for the dead-letter topic.

**Ordering.** Kafka orders records within a partition, and a key always maps to the same partition, so everything about one document (an upload, a re-upload of the same bytes, a redelivery) is processed in order by one worker, while different documents are ingested in parallel by up to 3 workers. The limit of this key: a changed file with the same name has a new document id (the id is its content hash), so two versions can sit in different partitions, and the "same file name replaces the old version" rule keeps whichever version the workers finish last. Keying by file name would order versions of a file; it is not implemented. Analytics events are keyed by question hash so that repeats of one question stay together for any per question aggregation.

**Delivery semantics.** Every producer runs with `acks=all` and `enable.idempotence=true`: a record counts as written only when all in-sync replicas have it, and the producer's own retries cannot duplicate or reorder records within a partition. The API answers 202 only after that acknowledgement. The worker consumes with `enable.auto.commit=false` and commits each record synchronously after (1) the store write (one SQLite or Postgres transaction) and (2) the acknowledgement of its `document.ingested` or dead-letter record. A crash anywhere before the commit means the record is delivered again: at least once. The redelivery finds the SHA-256 in the store, skips chunking and embedding, bumps the cache revision, and publishes `document.ingested` again with `already_stored: true`, so downstream consumers must tolerate duplicates (the analytics consumer drops repeated `event_id`s). Exactly once is not possible here without putting the SQLite write and the offset in one transaction, which Kafka transactions cannot span; the idempotent consumer is the practical substitute.

**Retries and dead letters.** The worker classifies every failure:

| Failure | Examples | Handling |
|---------|----------|----------|
| poison record | value not JSON, unknown `schema-version`, schema violation, key not equal to `document_id` | dead-letter at once (`dlt-reason: poison`) |
| content that can never be ingested | corrupt, encrypted or empty PDF, a file over the page, text or time limit, unsupported type, blob bytes not matching their hash | dead-letter after 1 attempt (`non-retriable`), document `failed` |
| database outage | unreachable, locked, restarting, no connection free, not migrated yet | not the record's fault: the worker rewinds to the record and waits with the same backoff for as long as it lasts; no attempt is used up, nothing is dead-lettered, and it keeps polling, so it stays in its group |
| anything else, possibly transient | blob not yet visible, embedding API error, a value the database refuses, a statement that runs into its 60 second limit (the text itself can be the cause) | retry in the worker with backoff 500 ms, 1 s, 2 s ... capped at 8 s; after `KAFKA_MAX_ATTEMPTS` (3) dead-letter (`max-attempts`), document `failed` |
| the worker does not survive the record | killed for memory, or by the liveness probe | every attempt is written to the upload's row before it begins, so after `KAFKA_MAX_ATTEMPTS` deliveries the record is dead-lettered (`RecordAbandoned`) instead of blocking its partition for ever |
| the corpus was re-embedded by another model | processes run with different embedder settings | the worker stops without committing; restart every process with the same settings |

An upload is never lost silently: sending a file again while it is `queued` publishes its event again (the worker skips what it has already stored), so a lost event is repaired by repeating the upload. A redelivered event of a version that a newer file has replaced since is skipped (`superseded`), so an old version does not come back.

A dead-letter record keeps the original key, value and headers and adds `dlt-reason`, `dlt-error-type`, `dlt-error-message`, `dlt-attempts`, `dlt-original-topic`, `-partition`, `-offset`, `-timestamp`, `dlt-consumer-group` and `dlt-failed-at`, so it can be inspected and replayed to the original topic once the cause is fixed (or the file uploaded again). A record so large that the broker would refuse it with these headers goes without its value (`dlt-value-omitted`); the original stays at its offset. Its offset is committed, so one bad file never blocks the partition. Retries do block the partition while they run, which keeps per key order and is cheap at a few seconds; a chain of delay topics would avoid that head of line blocking at the cost of more moving parts.

**Schemas.** Each payload has a JSON Schema (draft 2020-12) in `schemas/`, named `<event type>.v<N>.json`, validated with `jsonschema` on produce (a bad event is a bug and never leaves the process; for analytics it is counted and dropped) and on consume (a bad record is poison). The version travels in the `schema-version` header next to `event-type`, `content-type`, `producer` and `correlation-id`. Adding an optional field keeps the version: schemas allow unknown properties and readers ignore them. A breaking change ships as a new file (`v2`): consumers accept every version that has a file, producers write the newest, and `v1` is deleted once no retained record uses it. A schema registry would replace the files in a larger system.

**Compression.** Producers compress with `KAFKA_COMPRESSION` (`lz4`). Azure Event Hubs accepts only `gzip` or `none`, so the azure overlay sets `gzip`.

**Correlation.** `X-Request-ID` on `POST /documents` or `POST /ask` (generated when absent) becomes the `correlation-id` header, is copied by the worker to `document.ingested` and dead-letter records, stored with the upload's status, and returned by `/ask` as `X-Request-ID`.

**Metrics and lag.** `GET /health` reports `ingest_jobs` (queued, ingested, failed; queued is the backlog in business terms, and an upload that a newer version has replaced is no longer counted) and producer counters: `uploads.published` and `failed`, and for analytics `enqueued`, `delivered`, `delivery_failed`, `dropped_buffer_full`, `dropped_invalid`, `errors` and `in_buffer`. The worker logs a JSON stats line every 30 seconds and at shutdown: consumed, ingested, already_stored, superseded, retries, waits (for the database), dead_lettered, poison, committed, commit_failures, consumer_errors and lag per assigned partition (high watermark minus position). On the broker, `kafka-consumer-groups.sh --describe --group docqa-ingest` shows the same lag.

**When the broker is down.** Observed in a local run of the API with the real `confluent_kafka` client pointed at a closed localhost port (so no broker), `INGEST_MODE=kafka` and `KAFKA_PUBLISH_TIMEOUT_S=3`:

* `POST /ask` still answered 200 in 0.049 s; its analytics event waited in the producer's buffer and was counted as `delivery_failed` once the 30 second message timeout passed. A full buffer (10000 events) would count `dropped_buffer_full` instead of blocking.
* `POST /documents` returned 503 after 3.01 s ("the event bus is unavailable; the upload was not queued, retry later") and the upload showed as `failed` with that reason in `GET /documents`. The blob is kept, so the retry costs only the publish.
* The worker kept polling while librdkafka reconnected, and on SIGTERM logged its stats, flushed its producer, closed the consumer and exited 0. If the broker goes away while the worker holds a processed record, it cannot get the acknowledgement for `document.ingested`, so it stops without committing (exit 1); docker compose restarts it and it resumes from the last committed offset.

**Graceful shutdown.** The worker handles SIGINT and SIGTERM by finishing the current record (or abandoning a retry wait, leaving that record uncommitted), then flushing and closing; closing the consumer leaves the group, so its partitions move to another worker at once. The API flushes the analytics producer for up to 5 seconds when it stops.

## Run on Docker and Kubernetes

None of this was run here: the environment this was built in has no Docker daemon and no Kubernetes cluster, so the images were not built and the manifests were not applied. The YAML files were parsed (every compose and Kubernetes file loads with PyYAML), `docker compose config --quiet` accepts the compose file, `kubectl kustomize` renders `k8s/base` and the local, AWS, Azure and GCP overlays, and the commands below are the intended use.

### Docker

```bash
docker build -t doc-qa-citations:local .
docker run -p 8000:8000 -e DOCQA_API_KEY=change-me doc-qa-citations:local     # SQLite, sample corpus baked in

docker build -t doc-qa-citations-ui:local frontend                             # the web UI
```

The web UI is its own image (`frontend/Dockerfile`): a `node:22-alpine` stage runs `npm ci` and `npm run build`, and the runtime stage is `nginxinc/nginx-unprivileged:1.27-alpine` on port 8080 as uid 101 with a `HEALTHCHECK` on `/healthz`.

The Dockerfile has two stages: the build stage installs `requirements.txt` (no test tools) into a virtual environment and ingests the sample corpus into a SQLite file; the runtime stage (`python:3.13.1-slim-bookworm`) copies only the venv and the application, runs as the non-root user 10001 and has a `HEALTHCHECK` on `/health`. The same image runs the API, the worker, the migrations and the analytics consumer. `.dockerignore` keeps tests, docs, `var/` and local databases out of the build context.

### docker compose: the whole stack

```bash
docker compose up --build                     # postgres, redis, kafka, kafka-init, db-init, api, ui, worker
                                              # web UI on http://localhost:8080
docker compose --profile analytics up --build # also the analytics consumer

export DOCQA_API_KEY=dev-api-key
curl -s -X POST localhost:8000/documents -H "X-API-Key: $DOCQA_API_KEY" \
  -F file=@examples/calibration-lab-rules.md   # 202, "status":"queued", plus the event's partition and offset
curl -s localhost:8000/documents/331bde37121e7ce9   # queued, then ingested once the worker is done

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 \
  --topic docqa.document.ingested --from-beginning --property print.key=true --property print.headers=true
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 \
  --describe --group docqa-ingest              # committed offsets and lag per partition
docker compose exec postgres psql -U docqa -d docqa -c 'SELECT * FROM question_daily'
```

`postgres` is `pgvector/pgvector:pg16` with a named volume, `redis` is `redis:7-alpine` run as a cache (256 MB, `allkeys-lru`, no persistence), `kafka` is `apache/kafka:3.9.0` in KRaft mode. Each has a healthcheck. `kafka-init` creates the four topics (partitions and retention as in the table under [Kafka design](#kafka-design)) because broker side auto-creation is off; `db-init` builds the image, runs `python -m docqa migrate` and ingests the sample corpus into Postgres (a no-op on later starts). The API and the worker wait for both one-shot services to complete (`service_completed_successfully`) and share only Postgres, Redis and Kafka; there is no shared volume. Kafka keeps its log on a named volume too, so uploads that are still waiting survive `docker compose down`. `ui` builds `frontend/`, waits for the API's healthcheck and proxies `/api/` to `api:8000`. To run the API and worker from a checkout against those containers instead: `docker compose up -d postgres redis kafka kafka-init`, then, each with `PG=postgresql://docqa:docqa-local@localhost:5432/docqa`, `make migrate` and `make run-pg` with `INGEST_MODE=kafka KAFKA_BOOTSTRAP_SERVERS=localhost:9092`, and `make worker` with `DATABASE_URL` (that same URL) and `REDIS_URL` set.

### Kubernetes (kustomize)

```
k8s/
  base/                  the application only
    configmap.yaml       non-secret settings (INGEST_MODE, KAFKA_BOOTSTRAP_SERVERS, REDIS_URL, pool size, TTLs, limits)
    api-deployment.yaml  2 replicas, init container `python -m docqa migrate`, startup and liveness on /livez,
                         readiness on /health (needs the store), requests and limits, non-root, read-only root
    api-service.yaml     ClusterIP on port 8000
    api-hpa.yaml         HorizontalPodAutoscaler on CPU (70 percent, 2 to 6 replicas): the API is stateless
    api-pdb.yaml         minAvailable 1
    worker-deployment.yaml  2 replicas (3 partitions; more would idle), migrate init container, heartbeat probes
    worker-pdb.yaml      maxUnavailable 1
    ui-deployment.yaml   web UI: Deployment (2 replicas, probes on /healthz, uid 101, read-only root with
                         emptyDirs for the rendered nginx config and /tmp), Service on 80, PDB
    ingress.yaml         / to docqa-ui (its nginx forwards /api/ to docqa-api); 21m body size
  overlays/local/        for kind
    kustomization.yaml   namespace docqa, images doc-qa-citations:local and doc-qa-citations-ui:local,
                         1 replica each, secretGenerator, ingressClassName nginx
    pull-policy.yaml     imagePullPolicy IfNotPresent (the image is loaded into kind, never pulled)
    postgres.yaml        StatefulSet pgvector/pgvector:pg16 with a 1 Gi volume claim, headless Service
    redis.yaml           StatefulSet redis:7-alpine as a cache, Service
    kafka.yaml           StatefulSet apache/kafka:3.9.0 (KRaft, single node) with a 2 Gi claim, Service
    kafka-topics-job.yaml  creates the four topics
    seed-job.yaml        migrate and ingest the sample corpus
  overlays/aws/, azure/, gcp/   managed services, see "Run on AWS, Azure or Google Cloud" below
```

```bash
docker build -t doc-qa-citations:local .
kind create cluster --name docqa
docker build -t doc-qa-citations-ui:local frontend
kind load docker-image doc-qa-citations:local doc-qa-citations-ui:local --name docqa
kubectl apply -k k8s/overlays/local
kubectl -n docqa wait --for=condition=complete job/docqa-seed --timeout=300s
kubectl -n docqa port-forward svc/docqa-api 8000:8000
curl -s localhost:8000/health
kubectl -n docqa port-forward svc/docqa-ui 8080:80     # the web UI, or through ingress-nginx
```

Both Deployments read `docqa-config` and the Secret `docqa-secrets` (`DATABASE_URL`, `DOCQA_API_KEY`) through `envFrom`. The base names that Secret but does not contain it; the local overlay generates it with local-only values. Pods run as user 10001 with `runAsNonRoot`, a read-only root filesystem (an `emptyDir` on `/tmp` is the only writable path; with Postgres the app writes no files), all capabilities dropped, `RuntimeDefault` seccomp and no service account token. `enableServiceLinks: false` keeps Kubernetes from injecting `KAFKA_PORT`-style variables, which the Kafka image would read as broker settings. The worker has no HTTP port, so it touches `WORKER_HEARTBEAT_FILE` on every pass of its poll loop (at most every 5 seconds), and from a thread while it processes a record, and its probes check that the file is less than a minute old. The thread gives up after 270 seconds, so a worker that hangs is still restarted. The liveness probe of the API is `/livez`, which does not touch Postgres, so a database outage takes pods out of the Service (readiness) without restarting them.

The local overlay's Postgres, Redis and Kafka are single replica StatefulSets for a kind cluster. The cloud overlays below use managed services instead.

### Managed services: Kafka, Redis and PostgreSQL over TLS

The defaults stay as they were (PLAINTEXT Kafka, `redis://`, the URL's own sslmode); managed services are reached with these settings, which the cloud overlays and the Terraform runtime secrets set:

| Service | Setting | Local default | AWS | Azure | GCP |
|---------|---------|---------------|-----|-------|-----|
| Kafka | `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM` | `PLAINTEXT`, none | MSK `SASL_SSL` + `SCRAM-SHA-512` (port 9096) | Event Hubs `SASL_SSL` + `PLAIN` (9093, user `$ConnectionString`) | Managed Kafka `SASL_SSL` + `PLAIN` (service account key) |
| Kafka | `KAFKA_COMPRESSION` | `lz4` | `lz4` | `gzip` (Event Hubs refuses lz4) | `lz4` |
| Kafka | `KAFKA_REPLICATION_FACTOR`, `KAFKA_CREATE_TOPICS` | `1`, `true` | `3`, `true` | topics from Terraform, `false` (check only) | `3`, `true` |
| Redis | `REDIS_URL`, `REDIS_CA_CERT` | `redis://`, none | `rediss://` (ElastiCache) | `rediss://` on 6380 | `rediss://` + Memorystore server CA |
| PostgreSQL | `DATABASE_URL` | no sslmode | `?sslmode=require` | `?sslmode=require` | `?sslmode=require` (or the Cloud SQL Auth Proxy) |

Every process checks these at startup and stops with the variable's name if one is wrong (an unknown protocol, mechanism or compression, SASL without a user or password, a replication factor below 1, a URL that is neither `redis://` nor `rediss://`); the CLI exits with code 2. The same security settings go to every producer, consumer and admin client, the password never appears in a log line or `repr()`, `rediss://` always verifies the server certificate, and `DATABASE_URL` reaches libpq unchanged. `python -m docqa topics` creates the four topics with `KAFKA_REPLICATION_FACTOR` replicas, or with `KAFKA_CREATE_TOPICS=false` only checks that they exist (exit code 1 if one is missing). Checked here: 22 unit tests (real librdkafka clients built from the MSK and Event Hubs settings, no broker), three integration tests against the local services (`sslmode=disable` and `sslmode=require` reach libpq; `topics` against the local broker: 4 missing in check mode, then 4 created, then 4 existing), and a `rediss://` connection to a throwaway local Redis with TLS and its own CA, given as PEM text and as a file path (verification fails without the CA). Not checked here: a SASL or TLS Kafka broker, a Postgres server with TLS (the local one has it off) and any cloud service.

### Run on AWS, Azure or Google Cloud

`k8s/overlays/aws`, `azure` and `gcp` deploy the same base into namespace `docqa` against the services that `infra/terraform/<cloud>` creates. Nothing was deployed here; each overlay renders with `kubectl kustomize` (base 11 objects, local 21, aws 16, azure 17, gcp 20), and CI renders all of them.

* **Identity.** A ServiceAccount `doc-qa-citations` (the project slug, which the Terraform workload identity trusts as `system:serviceaccount:docqa:doc-qa-citations`) with the IRSA role, Azure workload identity client id or GKE service account annotation. The API, the worker and the topic Job run under it; the web UI keeps the default account.
* **Secrets.** External Secrets Operator: a `SecretStore` (Secrets Manager, Key Vault or Secret Manager) and an `ExternalSecret` that writes the Secret `docqa-secrets` the pods already read, from the Terraform runtime secret (`DATABASE_URL` with `sslmode=require`, `REDIS_URL` with `rediss://`, the `KAFKA_*` settings) plus an operator-managed secret with `DOCQA_API_KEY` and, optionally, a model provider key.
* **Kafka.** `docqa-config` gets the managed broker's address and security settings and replication factor 3; a `docqa-kafka-topics` Job runs `python -m docqa topics` (on Azure the event hubs come from Terraform's `kafka_topics` and the Job only checks them). On GCP the runtime secret names OAUTHBEARER, which this client does not ship, so the API, the worker (with their migrate init containers) and the Job get SASL/PLAIN with the service account key from a second `ExternalSecret`.
* **Ingress.** Two hosts with TLS: the web UI (whose nginx serves the API under `/api/`) and the API on its own host for programmatic clients. ALB with an ACM certificate on AWS, the application routing add-on on AKS, a GKE Ingress with a managed certificate and BackendConfig health checks on GCP; 21 MB uploads and 120 second timeouts throughout. The API has no login for reading, on either host, so each overlay admits only the address ranges you put in: `inbound-cidrs` on the ALB, `whitelist-source-range` on NGINX, a Cloud Armor policy (which you create) on both GKE backends.
* **Images.** `doc-qa-citations` and `doc-qa-citations-ui` from ECR, ACR or Artifact Registry; replace every `REPLACE_WITH_...` and `<...>` placeholder with the Terraform outputs named at the top of each `kustomization.yaml`.
* **Cloud SQL.** The GCP overlay connects to the private IP with `sslmode=require`; a commented patch adds the Cloud SQL Auth Proxy as a native sidecar instead.

```bash
terraform -chdir=../../../infra/terraform/aws output -json workloads   # values for the placeholders
kubectl apply -k k8s/overlays/aws
kubectl -n docqa wait --for=condition=complete job/docqa-kafka-topics --timeout=300s
```

## API

| Method | Path | Auth | Purpose |
|--------|------|------|---------|
| GET | `/health` | none | readiness: status, document and chunk counts (so it needs the store), `store` (sqlite or postgres), `ask_mode`, active embedder and generator, `cache` (Redis reachable, hit, miss and error counters, upload limit) or null, `modes` (what `/search` and `/ask` accept with this store), `ingest_mode`, `ingest_jobs` (Kafka mode) and producer counters under `events` |
| GET | `/livez` | none | liveness: the process answers; touches no store and needs no worker thread |
| POST | `/documents` | `X-API-Key` | multipart `file` (.pdf, .md, .txt); 201 with the document, `created` false for a duplicate, `replaced` set when the old version of this file name was replaced or removed; 401 bad key (the file is not read), 503 uploads disabled, 413 too large, 415 unsupported type, 422 unreadable, encrypted, no text, over a parsing limit or a file name over 255 characters; with Redis, 429 with `Retry-After` (seconds to the end of the window) past `UPLOAD_RATE_LIMIT` per window and key, and `X-RateLimit-Limit` and `X-RateLimit-Remaining` on every answer to an upload with a valid key, unless its body was refused unread. In Kafka mode: 202 with `status` queued, the event's topic, partition and offset and a `Location` header; 200 with `created` false if the same bytes are already ingested; a repeated upload that is still queued publishes its event again; 503 if Kafka does not acknowledge in time; unreadable files end as `failed` instead of 422. Optional `X-Request-ID` becomes the correlation id |
| GET | `/documents` | none | stored documents with page and chunk counts and `status` ingested; in Kafka mode also queued and failed uploads with `attempts` and `error` |
| GET | `/documents/{id}` | none | one document, or an upload's status (queued, failed, or replaced when a newer version of the file has taken its place); 404 if unknown |
| POST | `/search` | none | `{query, mode, k}` with mode `bm25`, `vector`, `hybrid`, or with Postgres `pg`, `pg-fts`, `pg-vector` (400 without it); returns passages with title, page, offsets, score and each retriever's rank and score (`bm25`, `vector`, and `fts` in the pg modes) |
| POST | `/ask` | none | `{question, k?, mode?}` (mode defaults to `ASK_MODE`) returns `answer`, `refused`, `reason`, `support`, `generator`, `mode`, checked `sentences`, `dropped_sentences`, `citations` (title, page, snippet) and `sources` with scores; with Redis, `X-Cache: hit` or `miss`; echoes or creates `X-Request-ID`; publishes `question.answered` when Kafka is configured. 503 when the model gives no usable answer |

Any endpoint answers 503 with `Retry-After` while the database or the embedding model is unavailable, or when another process has re-embedded the corpus with other embedder settings. JSON bodies over 64 KB get 413.

## CLI

| Command | Purpose |
|---------|---------|
| `python -m docqa ingest PATH... [--recursive]` | add files or folders; prints added, skipped (same content) or replaced |
| `python -m docqa docs [--json]` | list stored documents |
| `python -m docqa search QUERY [--mode bm25\|vector\|hybrid\|pg\|pg-fts\|pg-vector] [--k 5] [--json]` | retrieve passages with per retriever scores (pg modes need `DATABASE_URL`) |
| `python -m docqa ask QUESTION [--k 5] [--mode MODE] [--json]` | answer with page citations or refuse (not cached: the cache is for the API) |
| `python -m docqa eval [--queries FILE] [--out FILE] [--ask-mode MODE] [--json]` | retrieval metrics for every mode the store supports, answer metrics with `ASK_MODE` or `--ask-mode` |
| `python -m docqa migrate` | apply pending SQL migrations to `DATABASE_URL` in `DB_SCHEMA` |
| `python -m docqa topics [--timeout S]` | create the four Kafka topics with `KAFKA_REPLICATION_FACTOR` replicas, or with `KAFKA_CREATE_TOPICS=false` only check that they exist |
| `python -m docqa worker [--max-messages N] [--idle-timeout S] [--stats-interval S]` | Kafka mode: consume `document.uploaded` in group `docqa-ingest` and ingest; logs stats and lag |
| `python -m docqa analytics [--interval S] [--max-messages N] [--idle-timeout S]` | read `question.answered` and `document.ingested` and print refusal rate, mean support, latency and counts; with `DATABASE_URL` also store each question event in `question_events` |
| `python -m docqa analytics-report [--days 30]` | daily aggregates from the `question_daily` view |

`--db FILE` before the command overrides `DOCQA_DB` (ignored when `DATABASE_URL` is set). Make targets: `install`, `sample`, `ingest-sample`, `run`, `ask`, `search` (both take `Q="..."`), `eval`, `test`, `clean`; for Kafka: `run-kafka`, `worker`, `analytics` (broker at `KAFKA`, default `localhost:9092`), `kafka-demo` and `test-kafka`; for Postgres and Redis (at `PG` and `REDIS`): `migrate`, `ingest-pg`, `run-pg`, `eval-pg`, `test-pg` and `test-platform`; for the web UI: `ui-install`, `ui`, `ui-check`, `ui-build` and `docker-build-ui`.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `DOCQA_DB` | `docqa.db` (`var/docqa.db` with make) | SQLite file, used when `DATABASE_URL` is not set |
| `DOCQA_API_KEY` | unset (uploads disabled) | value expected in `X-API-Key`, or several separated by commas (one per client, each with its own rate limit); `make run` sets `dev-api-key` |
| `MAX_UPLOAD_MB` | `20` | upload size limit |
| `MAX_PDF_PAGES`, `MAX_DOCUMENT_CHARS` | `2000`, `5000000` | pages and characters of text that one file may have; more is refused |
| `PARSE_TIMEOUT_S` | `60` | how long reading one PDF may take; keep it well below the 270 seconds a worker may spend on a record |
| `CHUNK_MAX_WORDS` | `120` | maximum words per chunk |
| `CHUNK_OVERLAP_SENTENCES` | `1` | sentences repeated at the start of the next chunk |
| `BM25_K1`, `BM25_B` | `1.5`, `0.75` | BM25 term frequency saturation and length normalisation |
| `RRF_K` | `60` | Reciprocal Rank Fusion constant |
| `BM25_WEIGHT`, `VECTOR_WEIGHT` | `1.0`, `1.0` | fusion weights |
| `RETRIEVAL_CANDIDATES` | `50` | results taken from each retriever before fusion |
| `ANSWER_K` | `5` | passages given to the generator |
| `MIN_SUPPORT` | `0.45` | support gate threshold (0 to 1) |
| `CITATION_POLICY` | `drop` | `drop` or `flag` sentences with missing or invalid citations |
| `LLM_PROVIDER` | anthropic if its key is set, else openai if its key is set, else `stub` | answer generator |
| `ANTHROPIC_API_KEY`, `ANTHROPIC_MODEL` | unset, `claude-sonnet-5-5` | Anthropic Messages API |
| `OPENAI_API_KEY`, `OPENAI_MODEL` | unset, `gpt-4o-mini` | OpenAI Chat Completions |
| `OPENAI_BASE_URL` | `https://api.openai.com/v1` | used for chat and embeddings |
| `EMBEDDINGS_PROVIDER` | `openai` if `OPENAI_API_KEY` is set, else `hashing` | embedder |
| `OPENAI_EMBED_MODEL` | `text-embedding-3-small` | OpenAI embeddings model |
| `HTTP_TIMEOUT` | `60` | seconds, for model calls |
| `INGEST_MODE` | `sync` | `sync` ingests inside `POST /documents`; `kafka` stores the file, publishes `document.uploaded` and answers 202 (needs `KAFKA_BOOTSTRAP_SERVERS`) |
| `KAFKA_BOOTSTRAP_SERVERS` | unset (no Kafka) | broker list; when set, `/ask` also publishes analytics events |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`, for every producer, consumer and admin client |
| `KAFKA_SASL_MECHANISM` | unset | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` (needed with the SASL protocols) |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | unset | SASL credentials (the password is never logged) |
| `KAFKA_SSL_CA_LOCATION` | unset (system CAs) | CA file for the broker certificate (`SSL` or `SASL_SSL`) |
| `KAFKA_COMPRESSION` | `lz4` | `none`, `gzip`, `snappy`, `lz4` or `zstd`, for every producer; Azure Event Hubs accepts only `gzip` or `none` |
| `KAFKA_REPLICATION_FACTOR` | `1` | replicas of topics created by `python -m docqa topics` (3 on a managed cluster) |
| `KAFKA_CREATE_TOPICS` | `true` | `python -m docqa topics` creates missing topics; `false` only checks that they exist |
| `DOCQA_BLOB_DIR` | `blobs` (`var/blobs` with make) | without Postgres: uploads waiting for the worker, named by SHA-256, shared by API and worker (with Postgres they are rows in `upload_blobs`) |
| `KAFKA_CLIENT_ID` | `docqa` | prefix of the client ids (`docqa-api`, `docqa-worker`, `docqa-analytics`) |
| `KAFKA_TOPIC_UPLOADED`, `KAFKA_TOPIC_INGESTED` | `docqa.document.uploaded`, `docqa.document.ingested` | ingestion topics |
| `KAFKA_TOPIC_DLT` | `docqa.document.uploaded.dlt` | dead-letter topic |
| `KAFKA_TOPIC_QUESTIONS` | `docqa.question.answered` | analytics topic |
| `KAFKA_INGEST_GROUP`, `KAFKA_ANALYTICS_GROUP` | `docqa-ingest`, `docqa-analytics` | consumer groups |
| `KAFKA_MAX_ATTEMPTS` | `3` | attempts for a possibly transient failure before dead-lettering (waiting for the database uses none) |
| `KAFKA_RETRY_BACKOFF_MS`, `KAFKA_RETRY_BACKOFF_MAX_MS` | `500`, `8000` | first backoff, doubled per retry, and its cap |
| `KAFKA_PUBLISH_TIMEOUT_S` | `10` | how long the API and the worker wait for an acknowledgement (also the producer's `message.timeout.ms`) |
| `ANALYTICS_EVENTS` | `true` | publish `question.answered` when Kafka is configured |
| `ANALYTICS_BUFFER_MESSAGES` | `10000` | bound of the analytics producer's local buffer; beyond it events are dropped and counted |
| `ANALYTICS_INCLUDE_QUESTION` | `false` | include the raw question text in `question.answered` |
| `DOCQA_SCHEMA_DIR` | `schemas/` of the project | where the event JSON Schemas are read from |
| `DATABASE_URL` | unset (SQLite) | `postgresql://user:pass@host:5432/db`; PostgreSQL with pgvector becomes the store; add `?sslmode=require` for a managed server (passed to libpq unchanged) |
| `DB_SCHEMA` | `public` | schema for the tables (the tests and `make eval-pg` use their own) |
| `DB_POOL_MIN`, `DB_POOL_MAX` | `1`, `5` | connection pool size per process |
| `DB_AUTO_MIGRATE` | `true` | apply pending migrations when a process opens the store; compose and Kubernetes set `false` and run `python -m docqa migrate` first |
| `HNSW_EF_SEARCH` | `100` | `hnsw.ef_search` for vector queries (raised to the number of rows asked for when that is larger) |
| `ASK_MODE` | `pg` with `DATABASE_URL`, else `hybrid` | retrieval mode of `/ask` and `ask` when the request names none |
| `REDIS_URL` | unset (no cache, no rate limit) | `redis://host:6379/N`, or `rediss://` for TLS (the server certificate is verified) |
| `REDIS_CA_CERT` | unset (system CAs) | with `rediss://`: a CA as PEM text or the path of a PEM file (Memorystore's server CA) |
| `REDIS_PREFIX` | `docqa:` | prefix of every Redis key |
| `CACHE_ANSWER_TTL_S` | `300` | TTL of cached `/ask` answers |
| `CACHE_EMBEDDING_TTL_S` | `86400` | TTL of cached query embeddings |
| `UPLOAD_RATE_LIMIT`, `UPLOAD_RATE_WINDOW_S` | `30`, `60` | uploads per API key per fixed window (0 turns the limit off) |
| `WORKER_HEARTBEAT_FILE` | unset | file the worker touches every poll loop pass and while it processes a record, for an exec liveness probe (`/tmp/docqa-worker.heartbeat` in Kubernetes) |

## Tests

```bash
make test
```

261 tests run offline (pytest and FastAPI `TestClient`; about 7 seconds locally); 37 more are integration tests, skipped unless their services are configured. 111 of the offline tests cover text normalisation, sentence spans and abbreviations, footer removal that keeps values, superscripts, other scripts; the PDF writer and a check that the committed sample PDFs match their source; chunk offsets, overlap and over long sentences; idempotent ingestion and replacement of a changed file, also by content stored under another name; page, text and time limits, encrypted and damaged PDFs; rebuilding what an older release stored; no mixing of two embedders' vectors; BM25 against a hand computed score; the stand-in embedder; RRF math and weights; all three search modes on the sample corpus; re-embedding when the embedder changes; citation parsing in several styles and in lists, the drop and flag policies and refusals; the extractive stand-in and the LLM path with a fake model; the OpenAI and Anthropic adapters and the OpenAI embedder over `httpx.MockTransport` (request shape, parsing, errors, timeouts, cut off and declined replies); provider selection; the metrics against hand computed values and the eval runner, whose numbers on the sample are pinned to the tables above; every API endpoint with its auth and error cases; and the CLI.

15 (`tests/test_request_limits.py`) cover what happens before a body is read (bad key, declared and chunked bodies over the limit), the rate limit headers on every kind of answer, and the 503 answers of a model, embeddings or database outage.

50 (`tests/test_kafka_events.py`) cover the Kafka paths with `docqa/events/memory.py` injected in place of `confluent_kafka.Producer` and `Consumer`: schema files and record mapping (topic, key, JSON value, headers), nine kinds of poison record, decoding a real `confluent_kafka.Message`, the client configuration accepted by librdkafka (real `Producer` and `Consumer` objects, no broker), both publishers (acknowledgement, timeout, full buffer, delivery failure); the worker committing only after the SQLite write and the `document.ingested` acknowledgement, redelivery of an uncommitted record without duplicate chunks, a transient failure retried with backoff, a database outage waited out, a statement that always times out, a record that kills its worker, a lost event repaired by a second upload, a replaced version that does not come back, the heartbeat during a long record, dead-lettering after the maximum attempts with every header checked, a corrupt PDF dead-lettered without retries, a poison record followed by a good one, a failed commit, consumer error records, shutdown during a retry wait; the 202 flow end to end on the in-memory bus (upload, queued, worker, ingested, ask, duplicate upload), a corrupt upload ending `failed`, 503 when the bus is down; the `question.answered` event (hash, not text), `/ask` succeeding while analytics cannot be delivered, and the analytics consumer's numbers, duplicate and invalid handling.

12 more offline tests (`tests/test_platform.py`) cover what the Postgres and Redis paths do without either service: migration file discovery and checksums, schema name validation, the OR `tsquery` builder (no operator can be injected), the `terms` column matching the BM25 tokenizer, the pg modes refused with 400 without Postgres, several API keys and `/livez`, answer cache keys changing with question, k, mode and revision, the analytics event built from a cached body, and the API with Redis pointed at a closed port (answers uncached, uploads not limited, errors counted).

41 more are in `tests/test_cli_commands.py` (16), `tests/test_offline_paths.py` (21) and `tests/test_scripts.py` (4), and 10 in `tests/test_deploy_files.py` check that the compose file, the Makefile, this README and the cloud overlays agree.

The last 22 (`tests/test_cloud_settings.py`) cover the managed service settings: PLAINTEXT and one replica by default, the MSK SCRAM and Event Hubs PLAIN settings in every producer, consumer and admin config, the compression setting, SSL without SASL, eight invalid settings rejected at startup without the password in the message, the CLI's exit code 2, real librdkafka clients built from the SASL settings, topics created with the replication factor and the check-only path, `rediss://` building a TLS client with the CA (PEM text or path), and sslmode in `DATABASE_URL`.

Integration tests, run here against the local services (PostgreSQL 16 with pgvector 0.6.0, Redis 7, Apache Kafka 3.9.0). Each run isolates itself: a schema `docqa_test_<random>` per test (dropped afterwards; the session wide sample corpus gets its own), a Redis key prefix `docqa:test:<random>:` (its keys deleted afterwards, never FLUSHDB), and topics and consumer groups with a random suffix (topics deleted afterwards).

| Marker | Tests | Command (local run result) |
|--------|-------|----------------------------|
| `postgres` | 25 | `DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/docqa python -m pytest -m postgres` (25 passed, 1 skipped: the full stack test) |
| `redis` | 6 | `REDIS_URL=redis://localhost:6379/5 python -m pytest -m redis` (6 passed, 1 skipped) |
| `kafka` | 5 | `KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m pytest -m kafka` (5 passed, 1 skipped, about 15 seconds) |
| all three | 1 | with all three variables: `python -m pytest -m "postgres and redis and kafka"` (1 passed, about 14 seconds) |

`make test-pg` runs the Postgres and Redis tests (31 passed, 1 skipped) and `make test-platform` runs all 37 (37 passed in about 25 seconds). With all three variables exported, plain `python -m pytest` runs everything: 298 tests (261 run and 37 skipped offline).

The web UI has its own 37 Vitest tests: `cd frontend && npm test` (37 passed), see [Web UI](#web-ui-document-qa).

The offline tests unset `DATABASE_URL` and `REDIS_URL` for themselves, so exported variables never point them at a real service.

* Postgres: migrations apply once, record checksums and reject an edited file; the HNSW, full-text GIN and terms GIN indexes and the generated `tsvector` exist; the sample corpus stores the same 5 documents and 38 chunks as SQLite, re-ingestion changes nothing and chunk offsets survive the round trip; a changed file with the same name replaces the old one; the three pg modes find the right page and `pg` fuses with RRF; `pg-vector` returns the same chunks and scores as numpy; with sequential scans disabled the plan uses `chunks_embedding_hnsw_idx`; the idf counted in SQL equals the BM25 idf for every question term; `ask` in pg mode cites and refuses; re-embedding with a 256 dimensional embedder changes the column type and a vector of the old size is then refused; two services ingesting the same file at the same moment store it once; vectors of two models with the same length are not mixed; a database of the previous release is upgraded and its documents rebuilt; text in other scripts is found in every mode, and a question without a word finds nothing; an outage is told from data that Postgres refuses; upload blobs (duplicate, missing, corrupt) and ingest jobs; question events stored once per event id and the daily view; the API in sync mode on Postgres.
* Redis: a repeated question is a cache hit with the same body, a different k or mode is a miss, keys carry the TTL; a new document bumps the revision and makes the next answer a miss, a duplicate upload does not; query embeddings are cached; the upload limit returns 429 with `Retry-After` per API key while a second key keeps its own budget, and the raw key never appears in Redis; fixed windows expire; the sample ingest bumps the revision once per new document.
* Managed service settings (`tests/test_cloud_integration.py`): `sslmode=disable` connects without TLS and `sslmode=require` reaches libpq (TLS, or an SSL error from a server without it); `python -m docqa topics` reports 4 missing topics in check mode, creates them, finds them on a second run and passes the check.
* Kafka: upload through the API in Kafka mode, the worker ingests, `document.ingested` and `question.answered` records are checked; a restarted worker resumes from the committed offset; a corrupt PDF goes to the dead-letter topic; a database outage is waited out and every record behind it is ingested once.
* Full stack (`tests/test_platform_integration.py`): upload through the API in Kafka mode, the worker (in a thread, with its own service and connection pool) ingests into Postgres, the bytes travel through `upload_blobs` and no folder is created, the worker bumps the Redis revision, `/ask` answers with a citation from the `pg` mode, the repeat is an `X-Cache: hit` with the same body, a second upload makes it a miss again, and the analytics consumer stores the three `question.answered` events in Postgres (one marked as a cache hit).

## Project structure

```
docqa/
  api.py           FastAPI app, request limits, upload auth and rate limit, sync or Kafka (202) uploads, answer cache, status
  service.py       DocQA: ingest, search, ask (support gate, generation, citation check), cached ask
  ingest.py        PDF, Markdown and text loading; sentence chunking with offsets
  text.py          normalisation, footer removal, sentence splitting, tokenizer and stemmer
  store.py         SQLite schema and access; open_store picks SQLite or Postgres
  pgstore.py       PostgreSQL store: documents, chunks with pgvector and tsvector, full-text and vector
                   search in SQL, idf from the terms column, upload blobs, ingest jobs, question events
  migrate.py       numbered SQL migration runner (schema_migrations, checksums, advisory lock)
  outage.py        tells an outage of the database from data that it refuses
  migrations/      001_documents_and_chunks.sql, 002_question_events.sql, 003_text_version.sql
  cache.py         Redis: answer and query embedding cache, corpus revision, upload rate limit (Lua)
  blobs.py         content addressed file store for uploads waiting for the worker (without Postgres)
  bm25.py          Okapi BM25
  embeddings.py    Embedder protocol, HashingEmbedder (stand-in), OpenAIEmbedder
  retrieval.py     BM25, vector and hybrid search in process; pg, pg-fts and pg-vector in SQL; RRF
  answer.py        prompt, extractive stand-in, LLM answerer, citation parsing and checks
  llm.py           OpenAI and Anthropic chat adapters over httpx
  evaluation.py    recall@k, MRR, nDCG per mode, answer metrics, threshold sweep
  cli.py           python -m docqa
  config.py        settings from environment variables; Kafka security, Redis TLS and sslmode helpers
  events/
    codec.py       record encoding and decoding: JSON value, key, headers, poison detection
    schemas.py     loads and applies schemas/*.json (jsonschema, draft 2020-12)
    publishers.py  SyncPublisher (waits for acks=all) and AsyncPublisher (bounded, never blocks)
    kafka.py       confluent-kafka producer, consumer and topic settings (imported lazily)
    clients.py     what the API publishes: document.uploaded and question.answered
    worker.py      ingest worker: retries, waiting for the database, dead letters, commit after success, lag, heartbeat file
    analytics.py   question.answered event, aggregator, consumer with an optional Postgres sink
    memory.py      in-memory broker with the same producer and consumer calls (tests, demo)
schemas/           document.uploaded.v1, document.ingested.v1, question.answered.v1 JSON Schemas
scripts/           pdfwriter.py (PDF 1.4 writer), build_sample_pdfs.py, kafka_demo.py
data/sample/       generated PDFs, office-guide.md, source/ text for the PDFs
data/eval/         queries.jsonl
examples/          a Markdown file to upload and an /ask request body
tests/             pytest suite; test_platform.py (offline), test_postgres.py, test_redis.py,
                   test_kafka_events.py (fakes), test_kafka_integration.py, test_platform_integration.py,
                   test_cloud_settings.py (offline), test_cloud_integration.py, test_request_limits.py,
                   test_deploy_files.py; data/ holds an encrypted PDF
frontend/          Document Q&A web UI: src/api (typed client), src/pages, src/components,
                   src/test (MSW handlers, recorded fixtures), nginx/ template, Dockerfile
k8s/base/          API, worker and UI Deployments, Services, HPA, PDBs, ConfigMap, Ingress
k8s/overlays/local/  kind: Postgres, Redis and Kafka StatefulSets, topic and seed Jobs, local Secret
k8s/overlays/aws/, azure/, gcp/  managed services: ServiceAccount, External Secrets, Kafka over SASL_SSL, topic Job, Ingress
Dockerfile         multi-stage build, non-root runtime, health check
docker-compose.yml postgres (pgvector), redis, kafka (KRaft), kafka-init, db-init, api, ui, worker, analytics
```

## Built with AI assistance

Every command and every number in this README (test counts aside) was produced by running the code in this repository locally on the sample data: the offline tests, the evaluation on SQLite and on PostgreSQL, the walkthroughs, and the Postgres, Redis and Kafka integration tests against a local PostgreSQL 16 with pgvector 0.6.0, Redis 7 and Apache Kafka 3.9.0 broker. The web UI's build, unit tests and its proxy to the running API were run the same way. Not run here: Docker image builds (API and UI), docker compose and Kubernetes (no Docker daemon or cluster in that environment), and any real OpenAI or Anthropic API call.

## License

MIT, see [LICENSE](LICENSE).
