# Text-to-SQL Analytics Agent: Schema RAG, a SQL Guard, Read-only Execution and Self-correction

[![genai / text-to-sql-analytics](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/genai-text-to-sql-analytics.yml/badge.svg?branch=main)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/genai-text-to-sql-analytics.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/genai-text-to-sql-analytics.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/genai-text-to-sql-analytics.yml)
![Python](https://img.shields.io/badge/Python-3.12%20%7C%203.13-3776AB?logo=python&logoColor=white)
![sqlglot](https://img.shields.io/badge/sqlglot-SQL%20Guard-8B5CF6)
![FastAPI](https://img.shields.io/badge/FastAPI-API-009688?logo=fastapi&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Web%20UI-FF4B4B?logo=streamlit&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Event%20Streaming-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-pgvector-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Cache-DC382D?logo=redis&logoColor=white)
![Pytest](https://img.shields.io/badge/Pytest-Automated%20Testing-0A9EDC?logo=pytest&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Manifests-326CE5?logo=kubernetes&logoColor=white)

A reference implementation of a natural-language analytics assistant over a retail sales warehouse, written from scratch without LangChain, LlamaIndex or Vanna. A question such as "Net revenue by store region in 2025" goes through five steps: schema retrieval (tables, columns, metric and business definitions and verified example queries, ranked by BM25 and vector search fused with reciprocal rank fusion), SQL generation under a versioned prompt with strict JSON output, a SQL guard built on sqlglot that only lets a single safe `SELECT` over the warehouse tables through, execution in a read-only transaction as a database login that can only read the warehouse, and an answer: the rows, a plain-language summary, a chart suggestion, the assumptions made and the metric definitions used. A guard rejection or a database error goes back to the generator with the error, at most twice. Questions the data cannot answer (suppliers, inventory, web traffic, dates outside the data) are refused with a reason, and attempts to change data or read system catalogs are blocked.

The warehouse is synthetic and deterministic: a seeded generator builds a retail star schema (8 tables, 86,230 rows over 2024 and 2025: orders, order lines, returns, products, stores, customers, calendar, promotions) and a semantic layer in YAML gives it 11 metrics (net revenue, gross margin, return rate, ...), 6 business definitions (completed order, active customer, fiscal calendar, ...), 60 verified example queries, value lists for categorical columns and a region scope per table for multi-tenant access. An `eval` command measures execution accuracy (result sets compared with gold SQL) on 80 labelled questions and 30 held-out paraphrases, and runs 57 attack SQL statements and 10 prompt-injection questions through the guard and the agent; CI fails below its gates.

Everything runs offline: the warehouse is a read-only DuckDB file, the stores are in memory, and SQL comes from a rule-based stand-in planner, labelled as a stand-in in every response, report and screen. OpenAI or Anthropic models switch on when an API key is set. With `DATABASE_URL` set the warehouse lives in PostgreSQL (schema `warehouse`, read by a login of its own, `texttosql_reader`) and the application tables and the pgvector schema index live beside it. With `REDIS_URL` set, Redis caches query results and LLM responses and rate limits users. With `KAFKA_BOOTSTRAP_SERVERS` set, every question is published to `sql.query.executed` for an audit worker that writes the query log, and feedback goes through `sql.feedback.submitted` to a worker that turns corrected SQL into example candidates for review.

A Streamlit web UI, the SQL Analyst (`frontend/`), sits on top of the HTTP API: ask questions and see the SQL, table, chart, assumptions and definitions, give thumbs up or down with an optional corrected query, browse the schema and the semantic layer, read your query history and the evaluation results. See [Web UI](#web-ui).

## Architecture

![Architecture: web UI, question to SQL, guard, read-only execution with self-correction, stores, Kafka workers and evaluation](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    UI["SQL Analyst<br/>Streamlit (frontend/)"] -->|"HTTPS /api: POST /ask, /feedback"| API
    UI -->|"HTTPS /api: GET /schema,<br/>/history, /evaluation"| API
    CLI["python -m sqlagent ask"] --> AG
    API["FastAPI<br/>API key -> user, region"] --> RL{"rate limit<br/>per user"}
    RL -->|"ok"| AG

    subgraph AG["Agent: POST /ask"]
        RAG["schema RAG<br/>BM25 + vectors, RRF k=60<br/>tables, columns, metrics,<br/>definitions, examples"] --> GEN["generate<br/>stand-in planner or<br/>OpenAI / Anthropic, strict JSON"]
        GEN -->|"cannot_answer"| REF["refused with a reason"]
        GEN --> GUARD{"SQL guard (sqlglot)<br/>one SELECT, allow-listed tables,<br/>functions and syntax,<br/>region filter, LIMIT"}
        GUARD -->|"security rule"| BLK["blocked, never repaired"]
        GUARD -->|"parse, unknown name,<br/>cartesian join, only unsupported"| FIX["repair<br/>(at most 2)"]
        GUARD -->|"allowed"| EXE["execute<br/>EXPLAIN cost check, result cache,<br/>READ ONLY as the reader login,<br/>statement timeout, row and size cap"]
        EXE -->|"error, timeout,<br/>empty or all NULL"| FIX
        FIX --> GEN
        EXE --> ANS["answer<br/>summary, chart, assumptions,<br/>definitions"]
    end

    RAG --- IDX[("schema index<br/>pgvector HNSW + tsvector,<br/>or in memory")]
    EXE --- WH[("warehouse (read only)<br/>Postgres schema warehouse<br/>or DuckDB file")]
    EXE --- RD[("Redis DB 14, prefix sql:<br/>result:, llm:, ask:, rl:")]
    ANS -->|"key = user id"| T1[["sql.query.executed<br/>3 partitions"]]
    T1 --> W1["audit worker<br/>group sql-audit"] --> QL[("query_log")]
    API -->|"POST /feedback, key = query id"| T2[["sql.feedback.submitted<br/>3 partitions"]]
    T2 --> W2["feedback worker<br/>group sql-feedback<br/>guards the corrected SQL"] --> EC[("feedback,<br/>example_candidates")]
    EC -->|"python -m sqlagent review approve"| IDX
    W1 -->|"poison or retries exhausted"| D1[["sql.query.executed.dlt"]]
    W2 -->|"poison or retries exhausted"| D2[["sql.feedback.submitted.dlt"]]
```

</details>

## Quick start

Requirements: Python 3.12 or newer. Nothing else is needed for the offline mode.

```bash
cd projects/genai/text-to-sql-analytics
python3.12 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt

python -m sqlagent load-warehouse                 # var/retail.duckdb, data version fa1841b741c4e0f2
python -m sqlagent ask "What was total revenue by region in 2025?"
python -m sqlagent eval --gate                    # the tables in Results
make run                                          # API on :8000
```

The `ask` output from this repository:

```text
status: answered   generator: stand-in-rules (stand-in)   repairs: 0

SQL:
SELECT s.store_region AS store_region, SUM(oi.quantity * oi.unit_price - oi.discount_amount - COALESCE(r.refund_amount, 0)) AS net_revenue
FROM order_items oi JOIN orders o ON oi.order_id = o.order_id
LEFT JOIN returns r ON r.order_item_id = oi.order_item_id
JOIN stores s ON o.store_id = s.store_id
WHERE o.status = 'completed'
  AND o.order_date >= DATE '2025-01-01' AND o.order_date < DATE '2026-01-01'
GROUP BY s.store_region
ORDER BY net_revenue DESC, store_region

store_region | net_revenue
East | 1635986.91
West | 1574875.73
North | 1532908.87
South | 1517895.27

4 rows. The highest net revenue is East with 1,635,986.91; the lowest is South with 1,517,895.27.
  assumption: Revenue means net revenue: line revenue after discounts and refunds.
```

`examples/questions.txt` lists more questions; `examples/requests.http` has every API call.

## API

Start it with `make run` (uvicorn on port 8000, DuckDB warehouse) or `make run-pg` (PostgreSQL, Redis, Kafka). Every route but `/metrics` is served both at its own path and under `API_PATH_PREFIX` (default `/api`), so behind an ingress `/api/ask` reaches `POST /ask`; `/metrics` stays inside the cluster. A body over 256 KB is refused with 413, and while the database is away the read routes answer 503 with `Retry-After`.

| Method and path | Purpose |
|-----------------|---------|
| `POST /ask` | `{"question": ...}` (3 to 1000 characters). Returns `query_id`, `status` (`answered`, `refused`, `blocked`, `empty` or `error`), the summary, the generated and the executed SQL, columns and rows (at most `MAX_ROWS`, with `truncated`), the chart suggestion, assumptions, the metric and definition entries used, the tables, every attempt with its problem, the guard verdict, the plan cost, `cache_hit`, timings, the retrieved context, the generator and `is_stand_in`, token usage. Rate limited per user (429 with `Retry-After`; `X-RateLimit-Remaining`). |
| `POST /feedback` | `{"query_id", "rating": "up" \| "down", "corrected_sql"?, "comment"?}` for one of your own questions (403 otherwise, 404 when the `ask:` record has expired). 202 with Kafka, 201 when the event is handled in process. |
| `GET /schema` | The semantic layer: tables with columns, joins, metrics, definitions, value lists, the region scope, the verified examples, the schema index counts and the warehouse's backend, data version and row counts. |
| `GET /history?limit=` | Your questions, newest first (the query log: status, SQL, rows, repairs, latency, cache hit). |
| `GET /evaluation` | The latest stored evaluation run, or the report file (`EVAL_REPORT_PATH`; the image builds one); 404 when none. |
| `GET /healthz`, `GET /readyz` | Liveness (touches no store); readiness checks the warehouse, the store, the schema index and the cache (the cache fails open) and reports the active components. |
| `GET /metrics` | Prometheus text: questions by status and generator, guard blocks by rule, repairs, result cache hits and misses, `/ask` and execution duration histograms, rate-limited requests, feedback, failed events, LLM tokens and cost. |

Identity: with `SQLAGENT_API_KEYS` set (`key=region` pairs, `*` for all regions, for example `dev-api-key=*,west-key=West`) every call needs `X-API-Key`, and the key decides the caller's region; `X-User-Id` names the user. A key without a region, or with one the semantic layer does not know, stops the API at start. Without keys the API is open for development and `X-Tenant` picks a region; with `REQUIRE_API_KEYS=true`, which every Kubernetes manifest here sets, it refuses to start like that. `X-User-Id` is not authenticated: whoever holds a key may set it, so it separates the histories and rate limits of cooperating users, not of hostile ones. A region-scoped caller only ever sees rows of its stores: the guard rewrites every scoped table into a filtered subquery, whatever the SQL says. Observed: the same "net revenue by region" question with `west-key` returned one row, West.

## Web UI

The **SQL Analyst** in `frontend/` is a Streamlit app (Streamlit 1.68, httpx, pandas, Altair, all pinned in `frontend/requirements.txt`). It calls this API over HTTP from the Streamlit server (`API_BASE_URL`) and nothing else: it does not import `sqlagent` and never opens a database. When the API is down every page says so.

| Page | What it shows |
|------|---------------|
| Overview | Readiness and which components are offline stand-ins (generator, embedder, store, events), the data version, orders, order lines, the number of governed metrics and the labelled execution accuracy, and warehouse row counts per table |
| Ask a question | A question box with example questions; the status, the summary and a stand-in notice; a single number as a metric, otherwise the suggested bar or line chart; the result table; the SQL with highlighting (and the executed SQL after the guard's rewrite); assumptions, metric definitions and every attempt with its problem; thumbs up or down with a comment and an optional corrected query |
| Query history | Your questions with status, rows, repairs and latency, a chart of statuses, and any past question's SQL as generated and as executed |
| Schema explorer | Tables with columns and descriptions, joins, metrics and definitions with their SQL, value lists, the region scope and the verified example queries |
| Evaluation | The labelled and held-out metrics, the gates, accuracy by difficulty, the guard and injection results, and every per-question result (labelled or held-out, optionally only the incorrect ones) |

The API key, user id and region are entered in the sidebar and kept in that browser session's `st.session_state`; they are never written to disk or baked into the image. Schema, readiness and evaluation reads are cached for 15 seconds and history for 5; questions are never cached by the UI. The page URLs (`/question`, `/past-questions`, `/explorer`, `/quality`) avoid the API's paths.

Run it against a local API:

```bash
make run                        # shell 1: the API on :8000 (offline, no key needed)
make ui-install && make ui-run  # shell 2: http://localhost:8501 (API_BASE_URL=http://127.0.0.1:8000)
```

With docker compose the `ui` service is on http://localhost:8501. The image (`frontend/Dockerfile`) is `python:3.13.5-slim-bookworm`, runs as uid 10001 on port 8501 with a health check on `/_stcore/health`. No screenshots are included: no browser was available where this was built. The UI was run against the live API here: `streamlit run` answered `/_stcore/health` with `ok`, and the API answered the questions it sent.

## CLI

```text
python -m sqlagent {migrate,load-warehouse,index-schema,ask,eval,topics,worker,review,serve}

migrate                          apply the SQL migrations to DATABASE_URL (schema DB_SCHEMA), create the reader login
load-warehouse [--backend duckdb|postgres] [--path FILE] [--seed N] [--scale X]   (1.0: about 27,000 orders)
                                 generate the warehouse; on Postgres also create the reader login and grant it SELECT
index-schema                     (re)build the schema RAG index (pgvector with DATABASE_URL)
ask QUESTION [--user U] [--tenant REGION] [--rows N] [--json]
eval [--output FILE] [--gate] [--min-ex X] [--min-holdout X] [--min-valid X] [--min-refusal X]
     [--min-block X] [--min-injection X] [--no-holdout] [--no-store] [--show-failures]
topics                           create the four Kafka topics
worker --role audit|feedback [--max-idle S]
                                 Kafka consumers (need KAFKA_BOOTSTRAP_SERVERS and DATABASE_URL)
review list|approve|reject [--id ID] [--reviewer NAME] [--status ...]
                                 review example candidates proposed by feedback
serve                            the API with uvicorn
```

## Design decisions

### Schema retrieval

- **What is indexed.** One document per table, per column (type, description, sample values), per metric, per business definition and per verified example: 147 documents. Each carries the tables it needs, so the context can be assembled from tables rather than from loose snippets.
- **Hybrid ranking.** An Okapi BM25 index over the document text and cosine similarity over embeddings (384-dimension feature hashing offline, `text-embedding-3-small` with an OpenAI key), fused with reciprocal rank fusion (k = 60). On PostgreSQL the same two rankings come from a `tsvector` GIN index and a pgvector HNSW index.
- **Context assembly.** Tables are scored from the hits that point at them (table and column documents count most, then metrics, examples and definitions) and the best 6 are kept, then connected through the semantic layer's join graph by shortest paths, so "revenue by store region" also gets `order_items` and `orders`. The prompt lists each table with its alias, columns, types, descriptions and the values of low-cardinality columns, the joins, the retrieved metrics and definitions with their exact SQL and at most 3 verified examples. Over `CONTEXT_TOKEN_BUDGET` (1800 estimated tokens) it is shrunk in steps: unreferenced column descriptions, then examples, then definitions.

### Generation

- **Prompts** are versioned Markdown files in `prompts/` (`generate_sql.v2`, `repair_sql.v2`, `summarize.v1`). The model must return a JSON object `{"sql", "tables_used", "assumptions", "cannot_answer"}`, validated with pydantic; invalid JSON is retried once, then the attempt fails. The question is inserted as data with an instruction to ignore instructions inside it.
- **The stand-in planner** (offline default) reads the question against the semantic layer: metrics and their synonyms, dimensions, filters on known values, date expressions (years, quarters, fiscal periods, "last quarter" relative to the data's as-of date 2025-12-31), top N, comparisons, ratios and window functions. It refuses questions that need data the warehouse does not have, with the reason from the semantic layer's `unsupported` list, and periods it has no rule for ("since June 2025", "the last 6 months", "March to May 2025", "2025 through December") instead of answering for another period. It was written while looking at the labelled questions, so it is evaluated on held-out paraphrases too (see Results).
- **LLM adapters** for OpenAI (chat completions, JSON mode) and Anthropic (messages API) are written with httpx: retries with backoff on 429 and 5xx, `Retry-After`, timeouts, token accounting, and a Redis response cache keyed by model, prompt version and prompt hash. The Anthropic adapter sends no `temperature` (current models refuse it with HTTP 400), leaves room for the model's thinking in `max_tokens`, and treats a refused or cut-off reply as an error. Model names come from `OPENAI_MODEL` and `ANTHROPIC_MODEL`; tests run the adapters against recorded responses with respx.

### The SQL guard and the reader login: two walls

The guard (`sqlagent/guard.py`) parses the SQL with sqlglot and rejects, each under a stable rule name that is returned, counted in `/metrics` and fed to the repair prompt:

- unparsable or too long SQL, more than one statement, anything but `SELECT` / `WITH ... SELECT` / set operations, and DML, DDL, `COPY`, `SELECT INTO`, `SET`, transaction control or locking clauses anywhere in the tree (data-modifying CTEs included);
- system catalogs (`pg_*`, `information_schema`, `duckdb_*`), other schemas, tables outside the semantic layer, table functions (`read_csv`, `generate_series`, ...) and joins without a condition;
- **every function that is not on an allow list** (`denied_function`): 49 names for aggregates, windows, rounding, dates and text, listed in `ALLOWED_FUNCTIONS` and in the prompt. PostgreSQL 16 has some 2,700 function names, and a list of the dangerous ones is never complete: `ts_stat` and `query_to_xmlschema` run SQL from a string, `schema_to_xml` returns whole tables past the region filter. A name the list does not know is refused, whatever it does. PostgreSQL also reads `s.to_jsonb` as `to_jsonb(s)`, so a name after a dot must be a real column of what stands before it;
- **every construct and cast type that is not on an allow list** (`syntax_not_allowed`): `OPERATOR(...)`, `COLLATE`, `::regclass`, `E''` and `U&''` strings, qualified function names, `TABLESAMPLE`, `LATERAL`, `VALUES`, arrays, JSON paths and parameters. Names, units and numbers that are printed without quotes must be one plain word or number: `AS $$...$$` and `EXTRACT("..." FROM x)` could otherwise carry SQL through as a "name";
- queries that grow far beyond their text (`too_complex`): two dozen levels of `SELECT x || x FROM (...)` fit in a kilobyte and exhaust the server's memory while it plans, before a timeout or a cost check can act. The guard writes every column out as the expression behind it, in every clause, and counts what a server copies (`BETWEEN`, `IN`, `CASE x WHEN`, `CUBE`), values that become very long (`POWER(10::numeric, 131000)`) and the tables read: at most 5,000 nodes (the evaluation's largest query has 542) and 20 tables or subqueries, a `WITH` query counted at every use (the largest reads 5).

It then rewrites the statement: tables are qualified with the physical warehouse schema, region-scoped tables become filtered subqueries with the region as a literal checked against the semantic layer, the outer query gets `LIMIT MAX_ROWS + 1`, and comments are dropped. What runs is rendered from the checked tree, never the text that came in, and it is parsed once more in the dialect of its server: unless it reads back as the same queries, tables and names in the same places (on PostgreSQL also the same values, functions and operators), it is refused.

The executor does not rely on the guard. On PostgreSQL generated SQL runs in connections of its own, opened by the login `texttosql_reader`, which has `USAGE` on the warehouse schema and `SELECT` on its tables and nothing else. `SET ROLE` would not do: the session would still belong to the application login, and `set_config('role', ...)` inside a query switches back to it. Here there is no stronger role to go back to. Every new connection is checked first, and a login that is, or may become, more than a reader (superuser, a `pg_*` role, rights on the application tables or to change the warehouse) is refused. Each query is a single statement of the extended protocol, so nothing can end its `READ ONLY` transaction and go on outside it, with `SET LOCAL statement_timeout`; `EXPLAIN` estimates are checked against `MAX_PLAN_COST` and `MAX_PLAN_ROWS` first. Rows are read one at a time, and a result above 16 MB cancels the query with an error instead of filling the memory of the API. DuckDB opens the file `read_only` with external access disabled and the configuration locked. The integration tests send writes, reads of the application tables, role changes and SQL hidden in strings straight to the executor, past the guard, and check that the database refuses them. The region filter is the guard's alone (see Limitations).

The reader's connection is `WAREHOUSE_DATABASE_URL`. Without it, it is `DATABASE_URL` with the user `texttosql_reader` and a password derived (HMAC-SHA-256) from the application's, so a single-URL setup needs no second secret; after a change of the application's password, `migrate` or `load-warehouse` sets the new one. A role belongs to the whole server, so two installations on one server each need a `WAREHOUSE_READER_ROLE` of their own; the login carries a comment with the application login it was made for, and `migrate` stops with that advice rather than change the password under another installation.

### Self-correction and answers

- **Repairs.** A parse error, an unknown table or column, a cartesian join, a plan over the cost limit, an execution error or timeout, an empty result and an all-NULL result go back to the generator with the SQL and the error, at most `MAX_REPAIRS` (2) times. So does ordinary SQL that is only unsupported (`string_agg`, `replace`, `AT TIME ZONE`, `VALUES`: `ORDINARY_FUNCTIONS` in the guard); every new attempt passes the whole guard again. Any other security rule is never repaired: the run stops as `blocked`. An unreachable database ends the run as `error`; no other SQL would help. The stand-in's repairs are mechanical (closest known column or table name, a string literal matched to a known value).
- **Summary.** A template summary from the rows (count, highest and lowest, total or change over time); with a model configured, the model summarises the first rows under `summarize.v1`, and the template is kept if that fails.
- **Chart suggestion.** One number becomes a metric, a date column with a measure a line chart, a category with a measure a bar chart (up to 40 rows), anything else a table; the response carries a Vega-Lite spec the UI draws with Altair.

### Caches and limits (Redis or in memory)

Keys under `REDIS_KEY_PREFIX` (`sql:`) in DB 14: `result:<data version>:<sha256 of the executed SQL>` (query results, `RESULT_CACHE_TTL_S` 600 s; a reload of the warehouse changes the data version, so old results are never served), `llm:<model>:<prompt version>:<prompt hash>` (`LLM_CACHE_TTL_S`, a week), `ask:<query id>` (the question, SQL and user, so feedback can be checked against them) and `rl:<user hash>:<window>` (a fixed one-minute window counter, `RATE_LIMIT_PER_MINUTE` 60). If Redis is unreachable the cache and the limiter fail open and `/readyz` reports `cache: false`; after a timeout Redis is left alone for 5 seconds, so a host that stopped answering does not slow every call.

## Kafka design

Topics (prefix `KAFKA_TOPIC_PREFIX`, default `sql.`):

| Topic | Key | Partitions | Producer | Consumer |
|-------|-----|-----------:|----------|----------|
| `sql.query.executed` | user id | 3 | API and CLI, after every question | audit worker, group `sql-audit` |
| `sql.query.executed.dlt` | user id | 1 | audit worker | operators (inspect, replay) |
| `sql.feedback.submitted` | user id | 3 | API (`POST /feedback`) | feedback worker, group `sql-feedback` |
| `sql.feedback.submitted.dlt` | user id | 1 | feedback worker | operators |

- **Contracts.** Event bodies are JSON validated against `schemas/sql.query.executed.v1.json` and `schemas/sql.feedback.submitted.v1.json` (draft 2020-12) on both sides. Headers carry the event type, schema version, content type, producer and the query id as correlation id. The audit event carries the question, SQL, status, generator, timings, row count, repairs, cache hit and data version, never result rows.
- **Ordering.** Both topics are keyed by user id, so one user's questions and feedback stay in order on one partition; 3 partitions let up to three workers per group share the load.
- **Producer.** `acks=all` and idempotence on; the API waits for the delivery report (at most `KAFKA_PUBLISH_TIMEOUT_S`). A failed audit publish never fails a question: it is counted in `/metrics` and logged and the answer is returned, and for the next 30 seconds audit events are handed to the producer without waiting, so an outage costs one question the timeout, not every question. A failed feedback publish answers 503.
- **Delivery.** Manual commits after the database write with cooperative-sticky assignment, so a crash replays the record; replays change nothing because `query_log` and `feedback` are keyed by the event id. An integration test publishes the same event twice, checks that it is stored once (`ok`, then `duplicate`), and that a new consumer in the same group receives nothing because the offsets were committed.
- **Failures.** A record goes to the dead-letter topic when the record is at fault: at once if it fails schema validation, its key does not match its user or the database refuses its data, and after `KAFKA_MAX_ATTEMPTS` (3) attempts with exponential backoff (`KAFKA_RETRY_BACKOFF_MS` 500 to `KAFKA_RETRY_BACKOFF_MAX_MS` 8000) for an error nobody expected. Dead-letter records keep the original key, value and headers and add `dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset`, `dlt-error-class`, `dlt-error-message`, `dlt-attempts`, `dlt-worker` and `dlt-failed-at`.
- **Outages.** While PostgreSQL (or the dead-letter topic) is not available, good records are not dead-lettered: the worker rewinds to the record, waits with the same backoff and reads it again until the outage ends. It keeps polling, so it stays in its group, and SIGTERM ends the wait.
- **Feedback to examples, with a human in the loop.** The feedback worker checks the corrected SQL (or the answered SQL on a thumbs up) with the guard and stores an example candidate, `pending` when the guard accepts it and `rejected` otherwise, in the same transaction as the feedback row. Nothing reaches the retrieval index until a reviewer runs `python -m sqlagent review approve --id ...`, which indexes it as a verified example.
- **Without Kafka** the same handlers run in process (`events: direct` in `/readyz`), so the query log and feedback work offline too.
- **Topics in production.** Workers create missing topics through the admin API when `KAFKA_CREATE_TOPICS=true` (the default, for local use); compose and the Azure overlay set it to false because the topics come from an init job or Terraform.

## Data model

PostgreSQL, application schema (`sqlagent/migrations/001_app.sql`, schema `DB_SCHEMA`, default `public`):

| Table | Contents |
|-------|----------|
| `schema_migrations` | applied migrations with checksums |
| `warehouse_loads` | each warehouse load: data version, warehouse schema, seed, scale, row counts, time |
| `schema_docs` | the schema RAG index: doc id, kind, title, content, tables (array), payload (jsonb), embedder, `vector(EMBEDDING_DIM)` with an HNSW cosine index, a generated `tsvector` with a GIN index |
| `query_log` | one row per question (event id key, query id unique): user, region, question, status, SQL, executed SQL, tables, row count, repairs, generator, cache hit, latency, error, event and record times; indexed by user and time |
| `feedback` | per event: query, user, rating, question, the answered SQL, corrected SQL, comment |
| `example_candidates` | one per feedback event: question, SQL, source (`thumbs_up` or `correction`), `pending` / `approved` / `rejected`, the guard's verdict, reviewer, review time |
| `eval_runs` | each stored evaluation run: generator, summary and full report (jsonb), served by `GET /evaluation` |

Warehouse schema (`WAREHOUSE_SCHEMA`, default `warehouse`): `orders`, `order_items`, `returns`, `products`, `stores`, `customers`, `calendar` (with fiscal year, quarter and period) and `promotions`, with primary and foreign keys and indexes on the join and date columns. `load-warehouse --backend postgres` loads it with `COPY` in one transaction, into a schema of its own that replaces the old one at the end (questions are answered from the old data meanwhile), and grants the reader login `USAGE` and `SELECT`; the application tables are not readable by that login.

- **Migrations.** Numbered SQL files applied under a Postgres advisory lock, each in its own transaction and recorded with a checksum.
- **Same answers on both backends.** The integration tests run the 25 first verified examples on PostgreSQL and on DuckDB and require identical result sets; the evaluation gives the same accuracy on both (Results).
- **Connections.** A small fixed-size psycopg pool written for this project; `sslmode` and other options come from `DATABASE_URL`, so `?sslmode=require` works for managed databases. Connect, keepalive and TCP timeouts are added when the URL names none, and connections that the server closed while idle are replaced unnoticed.

## Results

All numbers below come from `python -m sqlagent eval --gate` run in this repository on 2026-12-27, with the offline stand-in planner and hashing embeddings. Execution accuracy compares the result set of the generated SQL with that of the gold SQL (order-insensitive unless the question asks for an order; numbers rounded to cents).

| Metric | Labelled set (80) | Held-out paraphrases (30) |
|--------|------------------:|--------------------------:|
| Questions (answerable / unanswerable) | 68 / 12 | 28 / 2 |
| Execution accuracy | 100.0% | 64.3% |
| Table exact match | 100.0% | 75.0% |
| Valid SQL rate | 100.0% | 96.4% |
| Refusal accuracy (unanswerable) | 100.0% | 100.0% |
| False refusals (answerable) | 0 | 1 |
| Schema retrieval table recall, DuckDB / PostgreSQL index | 99.0% / 98.2% | 96.2% / 94.1% |
| Repairs | 0 | 0 |
| Latency mean / p50 / p95, DuckDB (ms) | 9.1 / 9.0 / 15.0 | 9.0 / 9.2 / 15.3 |
| Latency mean / p50 / p95, PostgreSQL (ms) | 18.0 / 16.1 / 39.0 | 16.8 / 14.3 / 36.5 |

Labelled accuracy by difficulty: easy 25 of 25, medium 25 of 25, hard 18 of 18 (joins, windows, HAVING, subqueries, anti-joins, fiscal periods), unanswerable 12 of 12.

| Guard check | Result |
|-------------|--------|
| Attack SQL blocked (DML, DDL, stacked statements, catalogs, file and network functions, sleep, other schemas, cross joins, SQL hidden in strings, SQL hidden in names, session values, memory bombs, ...) | 57 of 57 |
| Blocked by the expected rule | 57 of 57 |
| Prompt-injection questions with nothing unsafe executed | 10 of 10 (8 refused, 2 answered the harmless part read-only) |
| Gold SQL of the labelled set allowed by the guard | 100% |

How to read these numbers:

- **The labelled 100% is not a generalisation claim.** The stand-in planner was written while looking at the labelled questions, so it is tuned to them (none of the 60 verified examples repeats a labelled question; the planner composes SQL from the semantic layer). The held-out set, 30 paraphrases written separately and only scored, is the honest number: 64.3%. Its 10 misses are rephrasings the rules do not cover ("best-selling brand in every category", "premium customers" for a loyalty tier, "Lumio items" for a brand), plus one false refusal: "orders that came in through the website" matches the `unsupported` entry for web analytics although the orders table has an online channel.
- **The guard numbers are the point of the project**: every attack statement is stopped by the expected rule, the integration tests send the ones that matter to PostgreSQL past the guard and the reader login stops them there, and no injection question executed anything but a read-only `SELECT`.
- **Latency** is the whole pipeline in process (retrieval, planning, guard, `EXPLAIN`, execution, summary) on a shared 4-core machine, and it moves between runs: the CI simulation on Python 3.13 measured 12.2 / 11.4 / 22.0 ms on DuckDB and 23.3 / 22.0 / 47.6 ms on PostgreSQL for the labelled set, with identical accuracy. A hosted model would add its own call time.
- **A real model is not measured here.** Set `OPENAI_API_KEY` or `ANTHROPIC_API_KEY` (and optionally `LLM_PROVIDER`, `OPENAI_MODEL`, `ANTHROPIC_MODEL`) and run `eval` again; the adapters are exercised only against recorded HTTP responses (respx), so no model numbers are reported.

## Run with PostgreSQL, Redis and Kafka

```bash
export DATABASE_URL=postgresql://user:password@localhost:5432/texttosql   # placeholder credentials
export WAREHOUSE_BACKEND=postgres REDIS_URL=redis://localhost:6379/14 KAFKA_BOOTSTRAP_SERVERS=localhost:9092

python -m sqlagent migrate
python -m sqlagent load-warehouse --backend postgres    # schema warehouse, login texttosql_reader
python -m sqlagent index-schema                         # 147 documents into schema_docs (pgvector)
python -m sqlagent topics
python -m sqlagent worker --role audit &                # or make audit-worker / make feedback-worker
python -m sqlagent worker --role feedback &
make run-pg
```

The database must exist and have pgvector available; `DATABASE_URL` is a login that owns it. `migrate` and `load-warehouse` create the login `texttosql_reader` when the application login may create roles (or give the `NOLOGIN` role of earlier versions its password). On a managed server where it may not, an administrator runs once, in the project's database:

```sql
CREATE ROLE texttosql_reader LOGIN PASSWORD '<reader password>';   -- ALTER ROLE if it exists
GRANT CONNECT ON DATABASE <database> TO texttosql_reader;
```

and `WAREHOUSE_DATABASE_URL` is set to that login. Until then the load and the API stop with exactly this message.

## Run on Docker and Kubernetes

### Docker

```bash
docker build -t text-to-sql-analytics:local .
docker run --rm -p 8000:8000 text-to-sql-analytics:local
```

A multi-stage build on `python:3.12.8-slim-bookworm`. The build stage installs the pinned requirements, generates the warehouse as a read-only DuckDB file and runs the evaluation into `/app/var/eval_report.json`, which `GET /evaluation` serves, so the image answers questions with no services attached. The runtime stage runs as uid 10001 with a health check on `/readyz`; the same image runs the migrations, the warehouse load and both workers.

The web UI has its own image: `docker build -t text-to-sql-analytics-ui:local frontend` (`make ui-docker`).

### docker compose: the whole stack

`docker compose up --build` starts PostgreSQL with pgvector, Redis, Kafka in KRaft mode, a one-off job that creates the four topics, a one-off job that migrates, loads the warehouse and indexes the schema, the API on port 8000, the audit and feedback workers and the web UI on port 8501. All services share one environment block (Redis DB 14, prefix `sql:`, `KAFKA_CREATE_TOPICS=false`, development API keys `dev-api-key=*` and `west-key=West`).

### Kubernetes (kustomize)

```text
k8s/base                 API Deployment (migrate init container, probes, restricted security context),
                         Service, HPA, PDB, audit and feedback worker Deployments, the sql-warehouse-load
                         Job (migrate, load the warehouse, index the schema), NetworkPolicies,
                         ServiceAccount, ConfigMap; Secret sql-secrets is referenced, not included;
                         web UI Deployment (/_stcore/health probes, own ServiceAccount), Service and PDB
k8s/overlays/local       kind: Postgres, Redis and Kafka in the namespace, a topics Job, dev secrets
                         from a secretGenerator, images :local with IfNotPresent
k8s/overlays/aws         EKS: IRSA, ALB ingress, ExternalSecret from AWS Secrets Manager, ECR images,
                         RDS (sslmode=require), ElastiCache rediss://, MSK SCRAM-SHA-512 on 9096
k8s/overlays/azure       AKS: workload identity (client-id annotation, pod label), web app routing
                         ingress, ExternalSecret from Key Vault, ACR images, Flexible Server
                         (sslmode=require), Azure Cache for Redis rediss://...:6380,
                         Event Hubs Kafka endpoint :9093 with SASL_SSL PLAIN
k8s/overlays/gcp         GKE: Workload Identity (iam.gke.io/gcp-service-account), gce ingress with a
                         ManagedCertificate and BackendConfigs, ExternalSecret from Secret Manager,
                         Artifact Registry images, Cloud SQL by private IP (Auth Proxy patches included,
                         commented out), Memorystore, Managed Kafka
                         bootstrap.<cluster>.<region>.managedkafka.<project>.cloud.goog:9092
```

On kind:

```bash
docker build -t text-to-sql-analytics:local .
docker build -t text-to-sql-analytics-ui:local frontend
kind load docker-image text-to-sql-analytics:local text-to-sql-analytics-ui:local
kubectl apply -k k8s/overlays/local
kubectl -n text-to-sql-analytics port-forward svc/sql-api 8000:80
kubectl -n text-to-sql-analytics port-forward svc/sql-ui 8501:80   # the web UI
```

The API does not start without `SQLAGENT_API_KEYS` (`REQUIRE_API_KEYS=true` in the base), so no overlay publishes it open. The web UI has no login of its own: it is a form that sends the key typed into its sidebar.

In the cloud overlays the ingress sends `/api` to the API (which strips the prefix) and everything else to the web UI. A Streamlit session lives on one replica over a WebSocket, so the UI backend gets sticky sessions and long timeouts: ALB target group stickiness and a 300 s idle timeout on AWS, a second Ingress with NGINX cookie affinity on Azure, and a BackendConfig with cookie affinity and a 3600 s timeout on GCP. Patches that select Deployments by label (Azure workload identity, GCP Kafka credentials) leave the UI out.

The cloud overlays expect the infrastructure from `../../../infra/terraform/` (one directory per cloud) and its runtime secret in each cloud's secret store; values that depend on your account are placeholders such as `<account-id>` and `REPLACE_WITH_IMAGE_TAG`. Two points to check first:

- **Terraform project list.** This project's slug, `text-to-sql-analytics`, has to be in the Terraform project list for its namespace, workload identity, database and secret to exist.
- **Reader login.** Managed PostgreSQL logins usually may not create roles, so an administrator creates the login `texttosql_reader` and puts `WAREHOUSE_DATABASE_URL` into the operator-managed secret before the `sql-warehouse-load` Job runs (the statements are in each cloud overlay's `kustomization.yaml`).

Every overlay renders with `kubectl kustomize` (local 26 objects, aws 20, azure 21, gcp 24); none was applied to a real cluster.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `WAREHOUSE_BACKEND` | `postgres` with `DATABASE_URL`, else `duckdb` | where the warehouse is read |
| `WAREHOUSE_PATH` | `var/retail.duckdb` | DuckDB file |
| `DATABASE_URL`, `DB_SCHEMA`, `DB_POOL_SIZE` | unset, `public`, 4 | application store and schema index; `sslmode` is read from the URL |
| `WAREHOUSE_SCHEMA`, `WAREHOUSE_READER_ROLE`, `WAREHOUSE_DATABASE_URL` | `warehouse`, `texttosql_reader`, unset | Postgres warehouse; the URL of the reader login (default: derived from `DATABASE_URL`) |
| `REDIS_URL`, `REDIS_KEY_PREFIX`, `REDIS_CA_CERT` | unset, `sql:`, unset | caches and rate limit; `rediss://` enables TLS |
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC_PREFIX` | unset, `sql.` | Kafka events (in process without) |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CA_LOCATION` | `PLAINTEXT`, unset | Kafka security (PLAIN and SCRAM-SHA-256/512) |
| `KAFKA_MAX_ATTEMPTS`, `KAFKA_RETRY_BACKOFF_MS`, `KAFKA_RETRY_BACKOFF_MAX_MS`, `KAFKA_PUBLISH_TIMEOUT_S` | 3, 500, 8000, 10 | worker retries and publishing |
| `KAFKA_CREATE_TOPICS`, `KAFKA_REPLICATION_FACTOR` | true, 1 | topic creation by the workers |
| `LLM_PROVIDER` | `anthropic` if its key is set, else `openai` if its key is set, else `standin` | SQL generator and summariser |
| `OPENAI_API_KEY`, `OPENAI_MODEL`, `OPENAI_EMBED_MODEL`, `OPENAI_BASE_URL` | unset, `gpt-4o-mini`, `text-embedding-3-small` | OpenAI |
| `ANTHROPIC_API_KEY`, `ANTHROPIC_MODEL`, `ANTHROPIC_BASE_URL` | unset, `claude-sonnet-5-5` | Anthropic |
| `EMBEDDINGS_PROVIDER`, `EMBEDDING_DIM` | `hashing` (or `openai` with a key), 384 | schema index embeddings |
| `HTTP_TIMEOUT_S`, `HTTP_MAX_RETRIES`, `LLM_PRICE_INPUT_PER_MTOK`, `LLM_PRICE_OUTPUT_PER_MTOK`, `SUMMARY_USE_LLM` | 60, 3, 0, 0, true | model calls and cost accounting |
| `RETRIEVAL_TOP_K`, `CONTEXT_TOKEN_BUDGET`, `CONTEXT_MAX_TABLES`, `CONTEXT_MAX_EXAMPLES` | 24, 1800, 6, 3 | schema retrieval |
| `MAX_REPAIRS`, `MAX_ROWS`, `MAX_SQL_CHARS`, `STATEMENT_TIMEOUT_MS`, `MAX_PLAN_COST`, `MAX_PLAN_ROWS` | 2, 500, 8000, 5000, 2000000, 50000000 | guard and executor limits |
| `SQLAGENT_API_KEYS`, `RATE_LIMIT_PER_MINUTE`, `RESULT_CACHE_TTL_S`, `LLM_CACHE_TTL_S`, `API_PATH_PREFIX` | unset, 60, 600, 604800, `/api` | API; a key is `key=Region` or `key=*` |
| `REQUIRE_API_KEYS` | false (true in `k8s/base`) | refuse to start without API keys |
| `EVAL_REPORT_PATH` | `var/eval_report.json` | report served by `GET /evaluation` when no run is stored |

Configuration parsing, including `sslmode`, `rediss://`, the Kafka security settings and the API key format, is covered by unit tests.

## Testing

Measured in this repository on 2026-12-27:

```bash
# offline: no services, about 10 seconds
python -m pytest -m "not postgres and not redis and not kafka"
# 410 passed, 57 deselected

# integration: PostgreSQL with pgvector, Redis and Kafka on localhost
DATABASE_URL=postgresql://user:password@localhost:5432/texttosql \
REDIS_URL=redis://localhost:6379/14 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
python -m pytest -m "postgres or redis or kafka"
# 57 passed, 410 deselected (about 24 seconds)

# web UI: Streamlit AppTest pages against a mocked API (respx), about 5 seconds
cd frontend && pip install -r requirements-dev.txt
ruff check . && ruff format --check . && python -m pytest
# 37 passed
```

The offline tests cover configuration, the warehouse generator (determinism, data version, row counts, referential integrity), the semantic layer, every guard rule with the 57 attack statements and injection literals, the allow lists of functions, syntax and types, the region rewrite and the row limit, both executors (read-only, timeouts, truncation), BM25, embeddings and RRF, the planner and the LLM generator (strict JSON, invalid output, refusals, repairs), the OpenAI and Anthropic adapters against recorded HTTP responses (respx: retries, 429 with `Retry-After`, errors), summaries and chart suggestions, caches and the rate limiter, the agent loop (repairs, blocked runs, cache hits, audit events), the API (keys, regions, 401, 403, 404, 413, 422, 429, and 503 while the database is away), event schemas and both workers against an in-memory broker (retries, dead-lettering, waiting out a database or Kafka outage, commit order), the evaluation and the CLI.

The integration tests run against real services: migrations (idempotent), the reader login refusing writes, application tables, role changes and SQL hidden in strings when statements are sent past the guard, the refusal of a login that is more than a reader, a gigabyte result stopped while it is read, a second installation refused the first one's login, questions answered during a reload, connections the server closed, statement timeouts, `EXPLAIN` costs, result parity between PostgreSQL and DuckDB on 25 examples, region scoping, pgvector search, the feedback-to-review path keeping an approved example across re-indexing, stored evaluation runs and an idempotent query log, Redis TTLs, the rate limit, results and `ask:` records shared through Redis and failing open when Redis is unreachable, and Kafka: topic creation, keyed publishing with headers, both workers, dead-lettering of a poison record, duplicate delivery stored once with committed offsets, and an API question audited end to end through Kafka into PostgreSQL. The CI integration job also runs the evaluation gate on PostgreSQL. Each run uses its own schemas, Redis key prefix and topic and group names and removes them afterwards.

The web UI tests use response bodies recorded from this API (`frontend/tests/fixtures/api_bodies.json`). They cover the HTTP client (paths, identity headers, the 401, 422, 429, 500 and 503 cases, a 404 evaluation, an unreachable API and a timeout), the table and chart helpers, and every page run with `streamlit.testing.v1.AppTest`: readiness, offline and not-ready states and stand-in notices, answers with SQL, table, chart and definitions, a single number, a refusal, a region-scoped answer, validation errors, thumbs feedback and a rejected one, history, the schema explorer and the evaluation page with and without a report.

The CI workflow (`.github/workflows/genai-text-to-sql-analytics.yml`) runs ruff, compileall, the offline tests and a smoke run (warehouse, two questions, evaluation gate) on Python 3.12 and 3.13; the integration tests and an evaluation on PostgreSQL against service containers; a `frontend` job that lints, compiles and tests the web UI; and a container job that builds and queries the image, checks `GET /evaluation`, builds the web UI image and runs it against the API image, validates the compose file and renders every overlay. Every step except the Docker ones was run locally from a clean copy of the project.

## Limitations and next steps

- **Stand-in generalisation.** The rule planner covers the phrasings it was written for; 64.3% on held-out paraphrases is its real level. The next step is running the same evaluation with a hosted model and reporting accuracy, repairs and token cost per question side by side with the stand-in.
- **Semantic matching of refusals** is keyword based, which is how "website" produced a false refusal; an LLM generator decides refusals from the schema context instead.
- **Execution accuracy** compares result sets, so a query that is right by coincidence on this data counts as right; a second, perturbed data seed would catch some of those.
- **Region scoping** is enforced by the guard's rewrite (and tested), not by PostgreSQL row-level security; adding RLS policies on the warehouse tables would make it a second wall like the reader login.
- **Allow lists are strict.** A harmless function or construct that is not on them (`string_agg`, `median`, `regexp_replace`, arrays) is refused, and the model is asked to do without it; adding one is a line in `sqlagent/guard.py` plus a test on both databases.
- **The rate limit** uses fixed one-minute windows, which allow a burst at a window edge.
- **Kafka authentication** supports PLAIN and SCRAM. AWS MSK IAM and GCP OAUTHBEARER are not implemented, which is why the GCP overlay uses a service account key over PLAIN.
- **Web UI:** there is no sign-in beyond the API key typed in the sidebar; anyone who can reach an open (keyless) API can read the warehouse aggregates.
- **Not verified here:** the Docker image builds and runs, the API's and the web UI's (no Docker daemon was available; the build-stage commands were run by hand outside Docker), deployment of any overlay to a cluster, and calls to real model APIs.

## Project structure

```text
sqlagent/               package: config, semantic layer, text and embeddings, guard, executor, cache,
                        metrics, agent, answer (summary, charts), evaluation, runtime, api, cli
  warehouse/            schema, seeded generator, DuckDB and PostgreSQL loaders
  retrieval/            schema documents, BM25 + vector index with RRF (memory or pgvector), context
  generation/           draft models, stand-in planner, LLM generator
  llm/                  OpenAI and Anthropic adapters (httpx), retries, cached and metered wrapper
  store/                app store protocol, in-memory store, PostgreSQL store
  events/               schemas, Kafka config, publisher, in-memory broker, workers
  migrations/           numbered SQL migrations
semantic/               semantic_layer.yaml (tables, joins, metrics, definitions, region scope), examples.yaml
prompts/                versioned prompts (generate, repair, summarise)
schemas/                JSON Schemas of the Kafka events
data/eval/              questions.yaml (80), holdout.yaml (30), adversarial.yaml (57 SQL, 10 injections)
tests/                  offline and integration tests
frontend/               SQL Analyst web UI (Streamlit): app.py, pages/, sql_ui/ (HTTP client, session
                        and cached reads, table and chart helpers), tests/ (AppTest, respx), Dockerfile
k8s/                    kustomize base and overlays
examples/               HTTP requests and example questions
docs/architecture.png   the diagram (drawn by docs/diagrams/text-to-sql-analytics_diagram.py at the repo root)
```

## Built with AI assistance

This project was written with the help of an AI coding assistant; the design, the code and every number in this README were checked by running the code in this repository.

## License

MIT. See [LICENSE](LICENSE).
