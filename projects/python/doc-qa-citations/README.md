# Document QA with Citations: Hybrid Retrieval, Page Level Citations and Refusals

A personal reference implementation of question answering over a document collection that cites its sources. It ingests PDFs, Markdown and plain text, splits each page into sentence based chunks that remember their document, page and character offsets, and retrieves with a hand written BM25 index and a vector index fused by Reciprocal Rank Fusion. Answers cite a numbered source after every sentence; a post-processing step checks every citation, drops sentences that cite nothing or cite a source that was not retrieved, and maps each `[n]` to a document title and page. When the documents do not support an answer the service replies "Not found in the documents." instead of guessing. An `eval` command measures retrieval quality (recall@k, MRR, nDCG) for each retriever and checks citations and refusals on a labelled query set. Everything runs offline with deterministic stand-ins for the embedding model and the answer generator; OpenAI or Anthropic models switch on when an API key is set. It is built from scratch, with SQLite and numpy as the only storage and math, small enough to read in one sitting.

Ingestion can also run event driven through Kafka. In Kafka mode `POST /documents` stores the file under its SHA-256, publishes a `document.uploaded` event and answers 202; a separate worker process (`python -m docqa worker`, consumer group `docqa-ingest`) parses, chunks, embeds and stores it, commits the offset only after the SQLite write, retries failures with backoff and sends what cannot be ingested to a dead-letter topic with the error in its headers. Every `/ask` publishes a `question.answered` analytics event through a non-blocking producer, and `python -m docqa analytics` aggregates them. Kafka is off by default: without `KAFKA_BOOTSTRAP_SERVERS` ingestion is synchronous exactly as before and nothing needs a broker.

## Architecture

![Architecture: ingestion, hybrid retrieval, cited answers and evaluation](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph ING["Ingestion: POST /documents (sync), python -m docqa ingest or the worker"]
        UP["PDF, Markdown, text"] --> PARSE["parse pages<br/>pypdf, footers removed"]
        PARSE --> CHUNK["sentence chunks<br/>page + char offsets"]
        CHUNK --> EMB["embed<br/>stand-in or OpenAI"]
    end
    EMB --> DB[("SQLite<br/>documents, pages,<br/>chunks, float32 vectors")]

    subgraph KAF["Kafka mode: INGEST_MODE=kafka"]
        UP202["POST /documents<br/>blob by sha256, 202"] -->|"document.uploaded<br/>key = document id"| TUP[["docqa.document.uploaded<br/>3 partitions"]]
        TUP --> WRK["worker, group docqa-ingest<br/>retry with backoff,<br/>commit after SQLite write"]
        WRK -->|"ack, then commit"| TING[["docqa.document.ingested"]]
        WRK -->|"poison, corrupt or<br/>max attempts"| TDLT[["docqa.document.uploaded.dlt<br/>error in headers"]]
    end
    WRK -->|"same parse, chunk, embed"| PARSE

    Q["Question"] --> BM["BM25 (own Okapi)"]
    Q --> VEC["Vector search (cosine)"]
    DB -->|"load index"| BM
    DB -->|"load index"| VEC
    BM --> RRF["Reciprocal Rank Fusion<br/>w / (60 + rank)"]
    VEC --> RRF
    RRF --> TOP["top k passages<br/>with both retrievers' scores"]

    TOP --> GATE{"support gate<br/>idf weighted term coverage"}
    GATE -->|"below MIN_SUPPORT"| NF["Not found in the documents."]
    GATE -->|"pass"| GEN["generate<br/>extractive stand-in,<br/>OpenAI or Anthropic"]
    GEN --> CHECK["citation check<br/>parse [n], drop invalid sentences"]
    CHECK -->|"no valid sentence"| NF
    CHECK --> ANS["answer + citations<br/>title, page, snippet"]
    ANS -.->|"question.answered<br/>non-blocking"| TQ[["docqa.question.answered"]]
    TQ -.-> AGG["python -m docqa analytics<br/>refusal rate, mean support"]

    EVQ["queries.jsonl<br/>labelled pages"] --> EV["eval: recall@k, MRR, nDCG,<br/>citations, refusals"]
    EV -.-> TOP
    EV -.-> ANS
```

</details>

## Design decisions

* **Chunks never cross a page.** Each page is normalised on its own (wrapped lines joined, hyphenated line breaks repaired, running headers and footers that repeat on most pages removed), split into sentences and grouped into chunks of at most 120 words with a one sentence overlap. A chunk stores its page number and character offsets into the stored page text, so a citation always names exactly one page and `page_text[start:end]` gives back the chunk.
* **Idempotent ingestion by content hash.** A document's id is the first 16 hex characters of the SHA-256 of the file bytes. Ingesting the same bytes again, under any file name, returns the existing document without re-chunking or re-embedding. A changed file with the same name replaces the old version in one transaction.
* **BM25 written by hand.** Okapi BM25 with the Lucene style idf `ln(1 + (N - df + 0.5) / (df + 0.5))`, configurable `k1` and `b`, a small stopword list and a light suffix stripper (plural, -ing, -ed, final -e), not a full stemmer. The document title is indexed with every chunk.
* **Embedder behind a protocol, with an honest stand-in.** The offline default is `HashingEmbedder`, a stand-in and not a trained model: stemmed word unigrams, word bigrams and character trigrams are hashed (BLAKE2b) into 1024 signed dimensions, log scaled and L2 normalised. It only captures surface overlap. `OpenAIEmbedder` calls the embeddings endpoint over plain HTTP when `OPENAI_API_KEY` is set. The store records which embedder built its vectors and re-embeds every chunk if a different one is configured.
* **Fusion by rank, not by score.** BM25 scores and cosine similarities live on different scales, so hybrid mode uses weighted Reciprocal Rank Fusion, `sum of w / (k + rank)` with `k = 60`. Every hit returns its fused score plus each retriever's rank and raw score, so the ranking can be explained.
* **Refuse before generating.** The support gate takes the idf weighted share of the question's terms that appear in each of the top three passages and refuses below `MIN_SUPPORT` (0.45). Terms that never occur in the corpus carry the largest idf, so a question about a "Denver office" scores low even when "office" matches. The gate runs before any model call, which also saves the call.
* **Citations are checked, not trusted.** The prompt numbers the sources and asks for `[n]` after every sentence or exactly "Not found in the documents.". The reply is split into sentences (`Sentence. [1]` and `Sentence [1].` are both accepted, as are `[1, 2]` and `[1][2]`); a sentence with no citation or with a number outside the retrieved sources is dropped (`CITATION_POLICY=drop`) or kept with its issue (`flag`). If no valid sentence remains, the answer becomes a refusal. The same check runs on the stand-in's output.
* **Extractive stand-in answerer.** Without a model key, `ExtractiveAnswerer` returns the one or two sentences from the top three passages that best cover the question's terms, verbatim, each with its source number. It is a stand-in for an LLM, not a language model: it never paraphrases or combines facts. For a list item it keeps the list's lead-in, so "The warranty does not cover:" is not lost.
* **Evaluation at page level.** Labels are (document, page) pairs, which survive changes to chunk size. Chunk rankings are collapsed to page rankings (first occurrence wins) before computing recall@k, MRR@10 and nDCG@5 with binary relevance.
* **Sample PDFs are generated and reproducible.** `scripts/pdfwriter.py` is a dependency free PDF 1.4 writer (Helvetica and Helvetica-Bold, standard glyph widths for wrapping, running footers). Its output is byte for byte deterministic, and a test checks that the committed PDFs match their source text.
* **In Kafka mode, Kafka is the ingestion transport.** The API only stores the bytes (content addressed, so a second write is a no-op) and publishes `document.uploaded`; it answers 202 only after the broker acknowledged the event (acks=all), and 503 if it did not. The worker owns parsing, chunking and embedding, so a slow PDF or a slow embedding API never holds an HTTP request, and workers scale by adding members to the consumer group. The API and the worker share the SQLite file and the blob folder, which is what `GET /documents` reads its `queued`, `ingested` or `failed` status from.
* **At-least-once plus an idempotent consumer.** The worker commits a record's offset only after the SQLite write and the broker's acknowledgement of `document.ingested`; the content hash that already made re-ingestion a no-op makes a redelivered record harmless. Details, failure classes and what happens when the broker is down are in [Kafka design](#kafka-design).
* **Analytics never touch the answer.** `question.answered` goes through a separate producer with a bounded buffer and a background delivery thread; a full buffer or a broker outage drops the event and counts it, and `/ask` neither waits nor fails. The event carries a SHA-256 of the normalised question, not its text, unless `ANALYTICS_INCLUDE_QUESTION=true`.
* **Uploads are opt in.** `POST /documents` requires `X-API-Key`, compared in constant time. If `DOCQA_API_KEY` is not set it returns 503 instead of accepting unauthenticated writes. Read endpoints are open.

## Quick start

Requires Python 3.12 or 3.13. No API key is needed.

```bash
make install          # pip install -r requirements-dev.txt
make ingest-sample    # parse, chunk, embed and store the sample corpus in var/docqa.db
make ask              # asks the default question below
```

Output of `make ingest-sample`, local run:

```
added    data/sample/employee-handbook.pdf  id=783d81be6441fbb4 pages=4 chunks=11 title='Employee Handbook'
added    data/sample/it-security-policy.pdf  id=91058b2ae0314219 pages=4 chunks=8 title='IT Security Policy'
added    data/sample/office-guide.md  id=e189a07b1b1a7099 pages=1 chunks=2 title='Alder Falls Office Guide'
added    data/sample/product-warranty-guide.pdf  id=c3153854755f37c8 pages=4 chunks=8 title='Product Warranty Guide'
added    data/sample/travel-expense-policy.pdf  id=e4205707296ea8de pages=4 chunks=9 title='Travel and Expense Policy'
store: 5 documents, 38 chunks (hashing-stand-in-1024)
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
# support 1.000 (MIN_SUPPORT 0.45), generator extractive-stand-in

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
# {"status":"ok","documents":5,"chunks":38,"embedder":"hashing-stand-in-1024","generator":"extractive-stand-in",
#  "ingest_mode":"sync","events":{"kafka":false,"uploads":null,"analytics":null}}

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

Excerpt of the `/ask` response (the full response also lists `sentences`, `dropped_sentences` and all five `sources`):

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

### Use a real model

```bash
export OPENAI_API_KEY=...        # OpenAI embeddings and, unless Anthropic is also set, OpenAI answers
export ANTHROPIC_API_KEY=...     # Anthropic answers (preferred when both keys are set)
make ingest-sample               # the store re-embeds every chunk when the embedder changes
make ask
```

`LLM_PROVIDER=stub|openai|anthropic` and `EMBEDDINGS_PROVIDER=hashing|openai` override the automatic choice. The adapters are plain `httpx` calls (OpenAI Chat Completions and embeddings, Anthropic Messages) and are tested against a mocked transport only; no real API was called while building this project, so no numbers are shown for them.

### Docker

```bash
docker build -t doc-qa-citations .
docker run -p 8000:8000 -e DOCQA_API_KEY=change-me doc-qa-citations
```

The image ingests the sample corpus at build time and runs as a non-root user with a health check on `/health`. The same image runs the Kafka worker.

### Kafka mode with docker compose

Not run here: there is no Docker daemon or Kafka broker in the environment this was built in, so the commands below have no recorded output.

```bash
docker compose up --build                     # kafka (KRaft, apache/kafka:3.9.0), kafka-init, api, worker
docker compose --profile analytics up --build # also the analytics consumer

export DOCQA_API_KEY=dev-api-key
curl -s -X POST localhost:8000/documents -H "X-API-Key: $DOCQA_API_KEY" \
  -F file=@examples/calibration-lab-rules.md   # 202, "status":"queued", plus the event's partition and offset
curl -s localhost:8000/documents/331bde37121e7ce9   # queued, then ingested once the worker is done

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 \
  --topic docqa.document.ingested --from-beginning --property print.key=true --property print.headers=true
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 \
  --describe --group docqa-ingest              # committed offsets and lag per partition
```

`kafka-init` creates the four topics (partitions and retention as in the table under [Kafka design](#kafka-design)) and exits; broker side auto-creation is off. The API and the worker share the `docqa-var` volume (SQLite file and blobs), which Docker seeds from the image on first start, so the sample corpus is there. To run the API and worker from a checkout against that broker instead: `docker compose up -d kafka kafka-init`, then `make run-kafka` and `make worker` in two terminals.

### The Kafka flow without a broker

`make kafka-demo` (`python -m scripts.kafka_demo`) wires the API and the worker exactly as in Kafka mode, but to the in-memory broker in `docqa/events/memory.py`, and prints every record that crosses it. The records below are from a local run of that script; they are what the code produces, but they did not pass through a real broker.

```
== POST /documents (Kafka mode)
202 {"id": "783d81be6441fbb4", "sha256": "783d81be...611856c", "source": "employee-handbook.pdf", "status": "queued",
     "attempts": 0, "error": null, "correlation_id": "req-7f3a", ...,
     "event": {"topic": "docqa.document.uploaded", "partition": 2, "offset": 0}}
== GET /documents/{id} before the worker: queued
== worker
worker stats: {"consumed": 1, "ingested": 1, "already_stored": 0, "retries": 0, "dead_lettered": 0, "poison": 0,
               "committed": 1, "commit_failures": 0, "consumer_errors": 0,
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
 "latency_ms": 5.61, "occurred_at": "2026-12-16T04:00:17.408Z",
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

## Kafka design

The Kafka paths are unit tested with fakes in place of the client's `Producer` and `Consumer`, and the client configuration is checked by constructing real `confluent_kafka` clients; they have not been run against a live broker here. Integration tests for a real broker are included (see [Tests](#tests)).

**Topics** (defaults; every name is configurable):

| Topic | Partitions | Key | Written by | Read by |
|-------|------------|-----|------------|---------|
| `docqa.document.uploaded` | 3 | document id | API, `POST /documents` | worker, group `docqa-ingest` |
| `docqa.document.ingested` | 3 | document id | worker | analytics consumer; any downstream indexer |
| `docqa.document.uploaded.dlt` | 1 | original key | worker | people, replay tooling |
| `docqa.question.answered` | 3 | SHA-256 of the normalised question | API, `POST /ask` | analytics, group `docqa-analytics` |

Retention is 7 days, 28 days for the dead-letter topic.

**Ordering.** Kafka orders records within a partition, and a key always maps to the same partition, so everything about one document (an upload, a re-upload of the same bytes, a redelivery) is processed in order by one worker, while different documents are ingested in parallel by up to 3 workers. The limit of this key: a changed file with the same name has a new document id (the id is its content hash), so two versions can sit in different partitions, and the "same file name replaces the old version" rule keeps whichever version the workers finish last. Keying by file name would order versions of a file; it is not implemented. Analytics events are keyed by question hash so that repeats of one question stay together for any per question aggregation.

**Delivery semantics.** Every producer runs with `acks=all` and `enable.idempotence=true`: a record counts as written only when all in-sync replicas have it, and the producer's own retries cannot duplicate or reorder records within a partition. The API answers 202 only after that acknowledgement. The worker consumes with `enable.auto.commit=false` and commits each record synchronously after (1) the SQLite write and (2) the acknowledgement of its `document.ingested` or dead-letter record. A crash anywhere before the commit means the record is delivered again: at least once. The redelivery finds the SHA-256 in the store, skips chunking and embedding, and publishes `document.ingested` again with `already_stored: true`, so downstream consumers must tolerate duplicates (the analytics consumer drops repeated `event_id`s). Exactly once is not possible here without putting the SQLite write and the offset in one transaction, which Kafka transactions cannot span; the idempotent consumer is the practical substitute.

**Retries and dead letters.** The worker classifies every failure:

| Failure | Examples | Handling |
|---------|----------|----------|
| poison record | value not JSON, unknown `schema-version`, schema violation, key not equal to `document_id` | dead-letter at once (`dlt-reason: poison`) |
| content that can never be ingested | corrupt or empty PDF, unsupported type, blob bytes not matching their hash | dead-letter after 1 attempt (`non-retriable`), document `failed` |
| anything else, possibly transient | blob not yet visible, SQLite busy, embedding API error | retry in the worker with backoff 500 ms, 1 s, 2 s ... capped at 8 s; after `KAFKA_MAX_ATTEMPTS` (3) dead-letter (`max-attempts`), document `failed` |

A dead-letter record keeps the original key, value and headers and adds `dlt-reason`, `dlt-error-type`, `dlt-error-message`, `dlt-attempts`, `dlt-original-topic`, `-partition`, `-offset`, `-timestamp`, `dlt-consumer-group` and `dlt-failed-at`, so it can be inspected and replayed to the original topic once the cause is fixed (or the file uploaded again). Its offset is committed, so one bad file never blocks the partition. Retries do block the partition while they run, which keeps per key order and is cheap at a few seconds; a chain of delay topics would avoid that head of line blocking at the cost of more moving parts.

**Schemas.** Each payload has a JSON Schema (draft 2020-12) in `schemas/`, named `<event type>.v<N>.json`, validated with `jsonschema` on produce (a bad event is a bug and never leaves the process; for analytics it is counted and dropped) and on consume (a bad record is poison). The version travels in the `schema-version` header next to `event-type`, `content-type`, `producer` and `correlation-id`. Adding an optional field keeps the version: schemas allow unknown properties and readers ignore them. A breaking change ships as a new file (`v2`): consumers accept every version that has a file, producers write the newest, and `v1` is deleted once no retained record uses it. A schema registry would replace the files in a larger system.

**Correlation.** `X-Request-ID` on `POST /documents` or `POST /ask` (generated when absent) becomes the `correlation-id` header, is copied by the worker to `document.ingested` and dead-letter records, stored with the upload's status, and returned by `/ask` as `X-Request-ID`.

**Metrics and lag.** `GET /health` reports `ingest_jobs` (queued, ingested, failed; queued is the backlog in business terms) and producer counters: `uploads.published` and `failed`, and for analytics `enqueued`, `delivered`, `delivery_failed`, `dropped_buffer_full`, `dropped_invalid`, `errors` and `in_buffer`. The worker logs a JSON stats line every 30 seconds and at shutdown: consumed, ingested, already_stored, retries, dead_lettered, poison, committed, commit_failures, consumer_errors and lag per assigned partition (high watermark minus position). On the broker, `kafka-consumer-groups.sh --describe --group docqa-ingest` shows the same lag.

**When the broker is down.** Observed in a local run of the API with the real `confluent_kafka` client pointed at a closed localhost port (so no broker), `INGEST_MODE=kafka` and `KAFKA_PUBLISH_TIMEOUT_S=3`:

* `POST /ask` still answered 200 in 0.049 s; its analytics event waited in the producer's buffer and was counted as `delivery_failed` once the 30 second message timeout passed. A full buffer (10000 events) would count `dropped_buffer_full` instead of blocking.
* `POST /documents` returned 503 after 3.01 s ("the event bus is unavailable; the upload was not queued, retry later") and the upload showed as `failed` with that reason in `GET /documents`. The blob is kept, so the retry costs only the publish.
* The worker kept polling while librdkafka reconnected, and on SIGTERM logged its stats, flushed its producer, closed the consumer and exited 0. If the broker goes away while the worker holds a processed record, it cannot get the acknowledgement for `document.ingested`, so it stops without committing (exit 1); docker compose restarts it and it resumes from the last committed offset.

**Graceful shutdown.** The worker handles SIGINT and SIGTERM by finishing the current record (or abandoning a retry wait, leaving that record uncommitted), then flushing and closing; closing the consumer leaves the group, so its partitions move to another worker at once. The API flushes the analytics producer for up to 5 seconds when it stops.

## API

| Method | Path | Auth | Purpose |
|--------|------|------|---------|
| GET | `/health` | none | status, document and chunk counts, active embedder and generator, `ingest_mode`, `ingest_jobs` (Kafka mode) and producer counters under `events` |
| POST | `/documents` | `X-API-Key` | multipart `file` (.pdf, .md, .txt); 201 with the document, `created` false for a duplicate, `replaced` set when a same name file was replaced; 401 bad key, 503 uploads disabled, 413 too large, 415 unsupported type, 422 unreadable or no text. In Kafka mode: 202 with `status` queued, the event's topic, partition and offset and a `Location` header; 200 with `created` false if the same bytes are already ingested; 503 if Kafka does not acknowledge in time; unreadable files end as `failed` instead of 422. Optional `X-Request-ID` becomes the correlation id |
| GET | `/documents` | none | stored documents with page and chunk counts and `status` ingested; in Kafka mode also queued and failed uploads with `attempts` and `error` |
| GET | `/documents/{id}` | none | one document, or an upload's status (queued, ingested, failed); 404 if unknown |
| POST | `/search` | none | `{query, mode: bm25, vector or hybrid, k}` returns passages with title, page, offsets, score and each retriever's rank and score |
| POST | `/ask` | none | `{question, k?}` returns `answer`, `refused`, `reason`, `support`, checked `sentences`, `dropped_sentences`, `citations` (title, page, snippet) and `sources` with scores; echoes or creates `X-Request-ID`; publishes `question.answered` when Kafka is configured |

## CLI

| Command | Purpose |
|---------|---------|
| `python -m docqa ingest PATH... [--recursive]` | add files or folders; prints added, skipped (same content) or replaced |
| `python -m docqa docs [--json]` | list stored documents |
| `python -m docqa search QUERY [--mode bm25\|vector\|hybrid] [--k 5] [--json]` | retrieve passages with per retriever scores |
| `python -m docqa ask QUESTION [--k 5] [--json]` | answer with page citations or refuse |
| `python -m docqa eval [--queries FILE] [--out FILE] [--json]` | retrieval and answer metrics on a labelled set |
| `python -m docqa worker [--max-messages N] [--idle-timeout S] [--stats-interval S]` | Kafka mode: consume `document.uploaded` in group `docqa-ingest` and ingest; logs stats and lag |
| `python -m docqa analytics [--interval S] [--max-messages N] [--idle-timeout S]` | read `question.answered` and `document.ingested` and print refusal rate, mean support, latency and counts |

`--db FILE` before the command overrides `DOCQA_DB`. Make targets: `install`, `sample`, `ingest-sample`, `run`, `ask`, `search` (both take `Q="..."`), `eval`, `test`, `clean`; for Kafka: `run-kafka`, `worker`, `analytics` (broker at `KAFKA`, default `localhost:9092`), `kafka-demo` and `test-kafka`.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `DOCQA_DB` | `docqa.db` (`var/docqa.db` with make) | SQLite file |
| `DOCQA_API_KEY` | unset (uploads disabled) | value expected in `X-API-Key`; `make run` sets `dev-api-key` |
| `MAX_UPLOAD_MB` | `20` | upload size limit |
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
| `DOCQA_BLOB_DIR` | `blobs` (`var/blobs` with make) | uploads waiting for the worker, named by SHA-256; shared by API and worker |
| `KAFKA_CLIENT_ID` | `docqa` | prefix of the client ids (`docqa-api`, `docqa-worker`, `docqa-analytics`) |
| `KAFKA_TOPIC_UPLOADED`, `KAFKA_TOPIC_INGESTED` | `docqa.document.uploaded`, `docqa.document.ingested` | ingestion topics |
| `KAFKA_TOPIC_DLT` | `docqa.document.uploaded.dlt` | dead-letter topic |
| `KAFKA_TOPIC_QUESTIONS` | `docqa.question.answered` | analytics topic |
| `KAFKA_INGEST_GROUP`, `KAFKA_ANALYTICS_GROUP` | `docqa-ingest`, `docqa-analytics` | consumer groups |
| `KAFKA_MAX_ATTEMPTS` | `3` | attempts for a possibly transient failure before dead-lettering |
| `KAFKA_RETRY_BACKOFF_MS`, `KAFKA_RETRY_BACKOFF_MAX_MS` | `500`, `8000` | first backoff, doubled per retry, and its cap |
| `KAFKA_PUBLISH_TIMEOUT_S` | `10` | how long the API and the worker wait for an acknowledgement (also the producer's `message.timeout.ms`) |
| `ANALYTICS_EVENTS` | `true` | publish `question.answered` when Kafka is configured |
| `ANALYTICS_BUFFER_MESSAGES` | `10000` | bound of the analytics producer's local buffer; beyond it events are dropped and counted |
| `ANALYTICS_INCLUDE_QUESTION` | `false` | include the raw question text in `question.answered` |
| `DOCQA_SCHEMA_DIR` | `schemas/` of the project | where the event JSON Schemas are read from |

## Tests

```bash
make test
```

99 tests run offline (pytest and FastAPI `TestClient`, about 3 seconds locally). 66 of them cover text normalisation, sentence spans and footer removal; the PDF writer and a check that the committed sample PDFs match their source; chunk offsets, overlap and over long sentences; idempotent ingestion and replacement of a changed file; BM25 against a hand computed score; the stand-in embedder; RRF math and weights; all three search modes on the sample corpus; re-embedding when the embedder changes; citation parsing in several styles, the drop and flag policies and refusals; the extractive stand-in and the LLM path with a fake model; the OpenAI and Anthropic adapters and the OpenAI embedder over `httpx.MockTransport` (request shape, parsing, errors); provider selection; the metrics against hand computed values and the eval runner; every API endpoint with its auth and error cases; and the CLI.

The other 33 cover the Kafka paths with `docqa/events/memory.py` injected in place of `confluent_kafka.Producer` and `Consumer`: schema files and record mapping (topic, key, JSON value, headers), seven kinds of poison record, decoding a real `confluent_kafka.Message`, the client configuration accepted by librdkafka (real `Producer` and `Consumer` objects, no broker), both publishers (acknowledgement, timeout, full buffer, delivery failure); the worker committing only after the SQLite write and the `document.ingested` acknowledgement, redelivery of an uncommitted record without duplicate chunks, a transient failure retried with backoff, dead-lettering after the maximum attempts with every header checked, a corrupt PDF dead-lettered without retries, a poison record followed by a good one, a failed commit, consumer error records, shutdown during a retry wait; the 202 flow end to end on the in-memory bus (upload, queued, worker, ingested, ask, duplicate upload), a corrupt upload ending `failed`, 503 when the bus is down; the `question.answered` event (hash, not text), `/ask` succeeding while analytics cannot be delivered, and the analytics consumer's numbers, duplicate and invalid handling.

Three integration tests need a real broker and are skipped unless `KAFKA_BOOTSTRAP_SERVERS` is set. Each creates its own topics and consumer groups (random suffix), and fails within about 10 seconds if nothing listens:

```bash
docker compose up -d kafka            # or any broker on localhost:9092
make test-kafka                       # KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m pytest -m kafka
```

They upload a sample PDF through the API in Kafka mode, run the worker until the document is ingested, check the `document.ingested` record, ask a question and read its `question.answered` event; restart the worker and check it resumes from the committed offset; and send a corrupt PDF to the dead-letter topic. They have not been run here (no broker); their logic was exercised once locally with the in-memory broker standing in for the client library.

## Project structure

```
docqa/
  api.py           FastAPI app, upload auth, sync or Kafka (202) uploads, document status
  service.py       DocQA: ingest, search, ask (support gate, generation, citation check)
  ingest.py        PDF, Markdown and text loading; sentence chunking with offsets
  text.py          normalisation, footer removal, sentence splitting, tokenizer and stemmer
  store.py         SQLite schema and access (documents, pages, chunks, vectors, ingest jobs)
  blobs.py         content addressed file store for uploads waiting for the worker
  bm25.py          Okapi BM25
  embeddings.py    Embedder protocol, HashingEmbedder (stand-in), OpenAIEmbedder
  retrieval.py     BM25, vector and hybrid search, Reciprocal Rank Fusion
  answer.py        prompt, extractive stand-in, LLM answerer, citation parsing and checks
  llm.py           OpenAI and Anthropic chat adapters over httpx
  evaluation.py    recall@k, MRR, nDCG, answer metrics, threshold sweep
  cli.py           python -m docqa
  config.py        settings from environment variables
  events/
    codec.py       record encoding and decoding: JSON value, key, headers, poison detection
    schemas.py     loads and applies schemas/*.json (jsonschema, draft 2020-12)
    publishers.py  SyncPublisher (waits for acks=all) and AsyncPublisher (bounded, never blocks)
    kafka.py       confluent-kafka producer, consumer and topic settings (imported lazily)
    clients.py     what the API publishes: document.uploaded and question.answered
    worker.py      ingest worker: retries, dead letters, commit after success, lag
    analytics.py   question.answered event, aggregator and consumer
    memory.py      in-memory broker with the same producer and consumer calls (tests, demo)
schemas/           document.uploaded.v1, document.ingested.v1, question.answered.v1 JSON Schemas
scripts/           pdfwriter.py (PDF 1.4 writer), build_sample_pdfs.py, kafka_demo.py
data/sample/       generated PDFs, office-guide.md, source/ text for the PDFs
data/eval/         queries.jsonl
examples/          a Markdown file to upload and an /ask request body
tests/             pytest suite; test_kafka_events.py (fakes), test_kafka_integration.py (marker kafka)
docker-compose.yml kafka (KRaft), kafka-init (topics), api, worker, optional analytics
```

## Built with AI assistance

This project was developed with Claude Code as an AI coding assistant. Every command and every number in this README was produced by running the code in this repository locally on the sample data, except where a section says it was not run: docker compose, and anything that needs a live Kafka broker.

## License

MIT, see [LICENSE](LICENSE).
