# GraphRAG Knowledge Assistant: Entity Graphs, Community Reports and Cited Multi-hop Answers

[![genai / graphrag-knowledge-assistant](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/genai-graphrag-knowledge-assistant.yml/badge.svg?branch=main)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/genai-graphrag-knowledge-assistant.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/genai-graphrag-knowledge-assistant.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/genai-graphrag-knowledge-assistant.yml)
![Python](https://img.shields.io/badge/Python-3.12%20%7C%203.13-3776AB?logo=python&logoColor=white)
![GraphRAG](https://img.shields.io/badge/GraphRAG-From%20Scratch-8B5CF6)
![FastAPI](https://img.shields.io/badge/FastAPI-API-009688?logo=fastapi&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Web%20UI-FF4B4B?logo=streamlit&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Event%20Streaming-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-pgvector-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Cache-DC382D?logo=redis&logoColor=white)
![Pytest](https://img.shields.io/badge/Pytest-Automated%20Testing-0A9EDC?logo=pytest&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Manifests-326CE5?logo=kubernetes&logoColor=white)

A reference implementation of graph-based retrieval augmented generation (GraphRAG), written from scratch without LangChain, LlamaIndex or Microsoft's graphrag package. It indexes a collection of internal engineering documents into a knowledge graph: Markdown is split into section-aware chunks, an LLM (or an offline pattern stand-in) extracts entities, relations and claims under a versioned prompt with strict pydantic validation, entity resolution merges different spellings of the same thing, a hand-written seeded Louvain algorithm groups the graph into hierarchical communities, and every community gets a report. Questions are answered in one of three modes, chosen by a router: naive vector search over chunks (the baseline), local search that walks paths of up to three hops from the entities a question names, and global search that map-reduces over community reports for questions about themes across the whole collection. Every answer sentence cites a numbered chunk, citations are checked after generation, local answers show the entity path they followed, and a question the documents cannot support gets "Not found in the documents." instead of a guess.

The data is a deterministic synthetic corpus about a fictional company, Corvane: 46 documents about teams, services, incidents, architecture decisions, vendors and projects, and 48 labelled questions (single-hop, multi-hop, global and unanswerable). An `eval` command scores every mode on fact recall, retrieval recall, evidence recall, citation validity, refusal correctness, prompt tokens and latency. Everything runs offline with deterministic stand-ins for the extractor, the embeddings and the answer generator; OpenAI or Anthropic models switch on when an API key is set.

With no services configured the graph lives in memory and is saved as a JSON snapshot. With `DATABASE_URL` set, PostgreSQL with pgvector is the system of record (graph tables, HNSW vector indexes, extraction runs with token and cost accounting, numbered SQL migrations) and local search finds its paths with a recursive CTE. With `REDIS_URL` set, Redis caches LLM calls and answers and rate limits the API. With `KAFKA_BOOTSTRAP_SERVERS` set, indexing becomes event driven: `POST /documents` publishes `kg.document.ingested`, an extraction worker updates the graph and publishes `kg.graph.updated`, and a debounced community worker rebuilds communities and reports. A Dockerfile, a docker compose file for the whole stack and kustomize manifests (kind plus AWS, Azure and GCP overlays) are included.

A Streamlit web UI, the Knowledge Graph Explorer (`frontend/`), sits on top of the HTTP API: ask a question in any mode or in all four side by side, search entities and draw their neighbourhood graph, read the community reports, browse the evaluation results and add documents. See [Web UI](#web-ui).

## Architecture

![Architecture: web UI, indexing pipeline, graph stores, query modes with an answer gate, Kafka workers and evaluation](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph IDX["Indexing: python -m graphrag_kb index, POST /documents (sync) or the extract worker"]
        DOCS["Markdown documents<br/>front matter + sections"] --> CH["chunk<br/>section aware, 160 tokens,<br/>content hash"]
        CH --> EX["extract<br/>prompt extract_graph.v2,<br/>pydantic, retry once, skip"]
        EX --> RES["resolve entities<br/>names, aliases, tokens,<br/>embedding cosine >= 0.88"]
        RES --> COM["communities<br/>seeded Louvain,<br/>levels L0..L2"]
        COM --> REP["community reports<br/>reused when inputs unchanged"]
    end
    EX -.->|"cache: model, prompt version, prompt hash"| RD[("Redis DB 10, prefix kg:<br/>LLM cache, answer cache,<br/>rate limit")]
    EX -.-> LLM["OpenAI or Anthropic<br/>(httpx) or stand-ins"]
    REP --> ST{"store"}
    ST -->|"DATABASE_URL unset"| MEM[("in memory<br/>+ JSON snapshot")]
    ST -->|"DATABASE_URL set"| PG[("PostgreSQL + pgvector<br/>graph tables, HNSW,<br/>extraction_runs")]

    subgraph KAF["Kafka mode"]
        API202["POST /documents<br/>store, publish, 202"] -->|"key = doc_id"| T1[["kg.document.ingested<br/>3 partitions"]]
        T1 --> W1["extract worker<br/>group kg-extract"]
        W1 -->|"write graph, publish,<br/>then commit"| T2[["kg.graph.updated<br/>key = graph"]]
        W1 -->|"bad record or<br/>retries exhausted"| D1[["kg.document.ingested.dlt"]]
        T2 --> W2["community worker<br/>group kg-communities<br/>debounced"]
        W2 -->|"failure"| D2[["kg.graph.updated.dlt"]]
    end
    W1 --> CH
    W2 --> COM

    UI["Knowledge Graph Explorer<br/>Streamlit (frontend/)"] -->|"HTTP: POST /query"| Q
    UI -->|"HTTP: GET /entities, /communities,<br/>/evaluation; POST /documents"| API202
    Q["POST /query"] --> AC{"answer cache<br/>key: graph revision key,<br/>settings, mode, question"}
    AC -->|"hit"| OUT
    AC -->|"miss"| RT{"router"}
    RT -->|"no entity, no theme"| NV["naive<br/>vector top-k chunks"]
    RT -->|"names an entity"| LC["local<br/>paths <= 3 hops<br/>(recursive CTE)"]
    RT -->|"thematic cue"| GL["global<br/>map-reduce over reports"]
    NV --> GATE
    LC --> GATE
    GL --> GATE
    GATE{"answer gate<br/>support >= 0.5,<br/>identifier + name guards,<br/>citation check"} --> OUT["answer with [n] citations<br/>+ entity path, or<br/>Not found in the documents."]
    MEM --- LC
    PG --- LC
```

</details>

## Quick start

Requirements: Python 3.12 or newer. Nothing else is needed for the default in-memory mode.

```bash
cd projects/genai/graphrag-knowledge-assistant
python3.12 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt

python -m scripts.generate_corpus --check        # the committed corpus matches the generator
python -m graphrag_kb index --corpus data/corpus  # builds the graph, saves var/graph.json
python -m graphrag_kb query "Who leads the team that owns the service affected by INC-2041?"
```

Output from this repository (memory store, stand-ins):

```text
INC-2041 affected the Ledger service for 47 minutes on 2026-03-14. [1] The Ledger API is owned by the
Payments team. [2] Dana Whitlock leads the Payments team. [3] Omar Reyes is a member of the Payments
team. [3] Priya Natarajan is a member of the Payments team. [3]

[1] INC-2041: Ledger posting delays / Summary (inc-2041#0)
[2] Ledger API / Ownership (svc-ledger-api#1)
[3] Payments team / People (team-payments#1)
path: INC-2041 -> Ledger API -> Payments -> Dana Whitlock
mode local (heuristic: names inc-2041), support 1.000, 6.4 ms, generator extractive-stand-in
```

The index step printed:

```text
incremental index: 46 of 46 documents extracted, 169 chunks (0 skipped), reports 27 generated / 0 reused,
  extractor pattern-stand-in (pattern-stand-in.v1), llm calls 0, tokens 0+0, cost 0.0000 USD
graph: 65 entities, 119 relations, 127 claims, 27 communities, revision 2 (memory)
```

Communities by level: 14 at level 0, 7 at level 1, 6 at level 2 (`python -m graphrag_kb stats`).

A global question, answered from community reports (shortened):

```text
$ python -m graphrag_kb query "What are the recurring root causes across incidents?"
INC-2041 (incident) root cause: The root cause of INC-2041 was connection pool exhaustion after a deploy
doubled the number of workers. [1] INC-2058 (incident) root cause: The root cause of INC-2058 was an
expired TLS certificate on the public load balancer. [2] ... ADR-019 (decision) context: Two incidents
this year were caused by certificates that expired unnoticed. [9]
...
communities: L0-C0, L0-C10, L0-C11, L0-C12, L0-C6, L0-C7, L0-C8, L0-C9
mode global (heuristic: thematic cue 'recurring'), support 1.000, 7.0 ms, generator extractive-stand-in
```

A question about an incident that does not exist:

```text
$ python -m graphrag_kb query "What was the root cause of INC-3001?"
Not found in the documents.

mode naive (heuristic: no thematic cue and no known entity), support 0.502,
  refused: INC-3001 does not appear in the retrieved evidence, 5.6 ms, generator extractive-stand-in
```

The Makefile wraps these steps: `make install corpus-check index ask ask-global eval test run`.

For the web UI, run `make index eval` (the graph, and a report for the Evaluation page) and `make run` in one shell, then `make ui-install ui-run` in another and open http://localhost:8501.

## API

Start it with `make run` (uvicorn on port 8000, graph from `KG_SNAPSHOT`, default `var/graph.json`). `examples/requests.http` has every call.

| Method and path | Purpose |
|-----------------|---------|
| `POST /documents` | Store a Markdown document (`content`, optional `doc_id`, `source`). Needs `X-API-Key` (keys in `KG_API_KEYS`; without keys writes are disabled with 503). Returns 201 and indexes it synchronously, 200 when the content hash is unchanged, or 202 with the Kafka offset in Kafka mode. Only this document is indexed, so another one that fails does not block uploads. |
| `POST /index` | Incremental (default) or `{"mode": "full"}` re-index of the stored documents. A document that fails stays pending and is named in `run.failures` (status `partial`). Needs `X-API-Key`. |
| `POST /query` | `{"question": ..., "mode": "auto" \| "naive" \| "local" \| "global"}`. Returns the answer, citations (chunk id, document, section, snippet, grounded flag), the entity path, the communities used, support, the refusal reason and token estimates. `X-Cache: hit` or `miss`. |
| `GET /entities?q=&type=&limit=` | Entity search: a case-insensitive substring of the name or an alias, optional type, exact name matches first, then by degree (no `q`: the most connected entities). Added for the web UI. |
| `GET /entities/{id}` | An entity with aliases, neighbours (relation type, direction, evidence chunks), claims and communities. |
| `GET /communities?level=` | Communities with their parent, size and report title, rating and summary. |
| `GET /communities/{id}` | One community: its report with every finding (summary, explanation, evidence chunk ids), its members by degree, its parent and its child communities. Added for the web UI. |
| `GET /evaluation` | The evaluation report that `graphrag_kb eval` wrote to `KG_EVAL_REPORT` (default `var/eval_report.json`; the image builds one), 404 when there is none. Added for the web UI. |
| `GET /documents` | Stored documents and whether each is indexed at its current hash. |
| `GET /healthz`, `GET /readyz` | Liveness; readiness checks the store and cache and reports the active components and graph revision (503 with the failed check when the store is away). |
| `GET /metrics` | Prometheus text: queries by mode and refusal, query duration, answer cache hits, graph object counts, LLM tokens, rate-limited requests. |

Observed against the running API (memory store) with `examples/new-team.md`: the first upload without a key returned 401, with the key 201 (`"result":"created"`, `"graph_revision":3`, 2 chunks extracted), the same upload again 200 (`"result":"unchanged"`). "Who leads the Reliability Engineering team?" was then answered in local mode from the new document with the path Reliability Engineering -> Priya Raman. A repeated `POST /query` returned `X-Cache: hit`.

Errors: a body over 6.1 MB is refused with 413 before it is parsed, invalid input is 422 (without repeating the input), a store that is away is 503 with `Retry-After`, and a model call that failed, was cut at its token limit or was refused by the model is 502.

**Who can call it.** Only the two write endpoints need a key; reading and asking need none. So the cloud overlays admit only the source ranges you set (see Kubernetes), and requests are limited per valid API key, or per client address without one. An invalid key counts for the address. Behind a proxy the address comes from `X-Forwarded-For` only when the proxy is listed in `FORWARDED_ALLOW_IPS` (read by uvicorn). Questions asked in the web UI without a key all come from the UI's own address and share one counter; a key typed in the sidebar has its own.

## Web UI

The **Knowledge Graph Explorer** in `frontend/` is a Streamlit app (Streamlit 1.68, httpx, pandas, Altair, all pinned in `frontend/requirements.txt`). It calls this API over HTTP from the Streamlit server (`API_BASE_URL`) and nothing else: it does not import `graphrag_kb` or open the store. Everything it shows comes from the API; when the API is down every page says so.

| Page | What it shows |
|------|---------------|
| Overview | Readiness, which components are offline stand-ins (embedder, extractor, reporter, generator), counts of documents, entities and communities, entities by type, the most connected entities and the routed fact recall from the evaluation report |
| Ask and compare modes | A question in `auto`, `naive`, `local` or `global` mode: the answer with its `[n]` citations (snippet, section, grounded flag), the route the router chose and why, support, prompt tokens, latency and `X-Cache`, the entity path as a graph, the communities used and any sentences the citation check dropped, with the reason. Text from documents is shown as text: its images and Markdown links are not rendered (a bare web address can still be clicked). "Compare all four modes" asks the same question in every mode and shows the answers side by side with a table and a chart of context size |
| Entities | Search by name or alias and type; an entity's description, aliases, neighbourhood graph (optionally two hops), relations with their evidence, claims and communities; any neighbour opens with one click; `?entity=<id>` links to an entity |
| Communities and reports | Every community by level with size, rating and number of findings; a community's report with each finding and its evidence chunks, its members and links to its parent and child communities |
| Evaluation | The API's evaluation report: the four quality metrics and token and latency figures per mode, a heatmap by question type, where `auto` routed each type, and every per-question result with filters (mode, type, misses only) |
| Documents | Stored documents and their index state, adding a Markdown document (201 indexed, 202 queued on Kafka, 200 unchanged) and an incremental or full re-index |

Graphs are Graphviz DOT drawn in the browser by `st.graphviz_chart`, so neither image needs Graphviz installed. The API key (needed only for adding documents and re-indexing) is typed in the sidebar and kept in that browser session's `st.session_state`; it is never written to disk or baked into the image. Reads are cached for 15 seconds; questions are never cached by the UI (the API's answer cache reports hits in `X-Cache`). The page URLs (`/ask`, `/explore`, `/community-reports`, `/quality`, `/library`) avoid the API's own paths, so one host can serve both.

Run it against a local API:

```bash
make index eval && make run    # shell 1: graph and evaluation report, then the API on :8000 (key dev-api-key)
make ui-install && make ui-run # shell 2: http://localhost:8501 (API_BASE_URL=http://127.0.0.1:8000)
```

With docker compose the `ui` service is on http://localhost:8501. The image (`frontend/Dockerfile`) is `python:3.13.5-slim-bookworm`, runs as uid 10001 on port 8501 with a health check on `/_stcore/health`. No screenshots are included: no browser was available where this was built.

## CLI

```text
python -m graphrag_kb [--snapshot PATH] {migrate,index,query,eval,worker,export-graph,stats}

migrate                          apply pending SQL migrations to DATABASE_URL (schema DB_SCHEMA)
index [--corpus DIR] [--full] [--prune] [--json]
query QUESTION [--mode auto|naive|local|global] [--json]
eval [--questions FILE] [--modes ...] [--out FILE] [--index-corpus DIR]
     [--min-fact-recall X] [--min-refusal-correctness X]   exits non-zero below a gate (auto mode);
                                 the report goes to --out, by default to KG_EVAL_REPORT
worker [--role extract|communities] [--max-messages N] [--idle-timeout S]
                                 Kafka consumers (need KAFKA_BOOTSTRAP_SERVERS and DATABASE_URL)
export-graph [--format graphml|json] [--out FILE] [--level N]
stats                            store counts, communities per level and the last extraction runs
```

## Design decisions

### Indexing

- **Chunking.** Each document has YAML-style front matter (id, title, type, the entity it describes) and `##` sections. Chunks never cross a section, long sections split on sentence boundaries, and between list items, table rows and lines of a code block, so that every chunk stays under `CHUNK_MAX_TOKENS` (160; one longer sentence is cut between words), and each chunk is prefixed with its document title and section so it reads alone in a prompt.
- **Incremental re-indexing.** Every document carries a SHA-256 of its content and the hash it was last indexed at. An incremental run extracts only changed documents, keeps cached extractions for unchanged chunks, then rebuilds resolution, communities and reports over the whole graph. A second run over the unchanged corpus extracted 0 of 46 documents. `--full` re-extracts everything and does not read cached replies; `--prune` deletes stored documents missing from the folder (a folder without documents is an error, not an empty corpus).
- **Failures and repeats.** A document that fails stays pending while the others are indexed. The store records in the same transaction that its chunks are newer than the graph, so a run that stops half way (after the chunks, after a delete, or before the communities) is completed by the next run, or by the retry of the Kafka record. Vectors are stored with the name of the embedder that made them, and a run with another embedder makes them all again. Until that run is finished, questions are compared with vectors of the old embedder, so start `index` right after such a change; a changed `EMBEDDING_DIM` on PostgreSQL needs a new schema (`DB_SCHEMA`), because the vector columns have a fixed size.
- **Extraction.** `prompts/extract_graph.md` is versioned (`extract_graph.v2`) and the version is stored with every extraction and every run. The model must return JSON that validates against strict pydantic models (fixed entity and relation types, no extra keys). A response that fails is retried once with the validation error appended; a second failure skips that chunk and records it in the run; rejected replies are removed from the cache. Offline, a pattern extractor written for the corpus' sentence patterns plays the same role (see Limitations).
- **Entity resolution.** Union-find over mentions with explicit rules: equal normalised names, equal token sets, declared aliases (unless two different entities declare the same one), a unique strict token subset, and a name-embedding cosine at or above `RESOLUTION_SIMILARITY` (0.88). Names that differ in a number (INC-2041 and INC-2058) or in a `+` or `#` (C, C++, C#) are never merged, also not through a third form that has none: "Postgres" may join "Postgres 14", but never joins it with "Postgres 16". The canonical name prefers a form that is not declared as an alias, then the most frequent, then one without a leading article.
- **Communities.** Louvain modularity optimisation, written by hand, seeded (`COMMUNITY_SEED`) so the result is reproducible. Each pass aggregates the previous level, giving a hierarchy (ids like `L1-C0` with parent links); communities that Louvain leaves disconnected are split.
- **Community reports.** One report per community: title, summary, rating and findings that each cite chunks. The offline reporter is extractive; the LLM reporter uses `prompts/community_report.md` and falls back to the extractive report if the output is invalid. A report is reused when the hash of its inputs is unchanged.
- **Accounting.** Every run is recorded with documents seen, extracted and deleted, chunks skipped, LLM calls, prompt and completion tokens and cost (from `LLM_PRICE_INPUT_PER_MTOK` and `LLM_PRICE_OUTPUT_PER_MTOK`). A run counts only its own calls, not those of questions answered at the same time. Embedding tokens are not part of it.
- **Document text is data.** In every prompt the text of documents stands between `<<<` and `>>>`, which it cannot close itself, and the prompt says that nothing in there is an instruction. That lowers the risk of a planted instruction; it does not remove it, so give write keys only to people you trust.

### Querying

- **Router.** `auto` uses a heuristic: a thematic cue ("across", "recurring", "all", "summarise") goes to global, a question that names a known entity goes to local, anything else to naive. `ROUTER_USE_LLM=true` asks the model with `prompts/route.md` instead and falls back to the heuristic.
- **Local search.** Seeds come from a name index over entity names and aliases (longest match first); embedding similarity is used for seeds only when the question names no known entity. Paths of up to `LOCAL_MAX_HOPS` (3) are enumerated from the seeds (in Postgres by the recursive CTE in `store/postgres.py`), scored by how well each hop's relation type and description match the question and whether the end entity has the expected type ("who" expects a person), and the evidence chunks of the best paths are packed into `LOCAL_TOKEN_BUDGET`.
- **Global search.** Map: each community report at `GLOBAL_COMMUNITY_LEVEL` yields rated points with citations. Reduce: the best points up to `GLOBAL_MAX_POINTS` and `GLOBAL_TOKEN_BUDGET` become the answer.
- **Answer gate.** An answer is refused when no context was retrieved, when support (the share of question content terms found in the core evidence) is below `MIN_SUPPORT` (0.5), when an identifier in the question such as INC-3001 is absent from the evidence, or, outside local mode, when a multi-word name in the question ("Platform Reliability") is absent from the evidence. After generation every sentence must cite a context number that exists; sentences that do not are dropped, as is a model's sentence that shares no term with the chunk it cites, and an answer with no valid sentence is refused.

### Caches and limits (Redis or in memory)

| Key | Contents | Invalidation |
|-----|----------|--------------|
| `kg:llm:<model>:<prompt version>:<sha256(prompt)>` | LLM replies that were complete | TTL `LLM_CACHE_TTL_S` (7 days); a new prompt version changes the key, a reply that fails validation is removed |
| `kg:answer:<revision key>:<hash of the answer settings>:<mode>:<sha256(normalised question)>` | `/query` response JSON | every graph change gives the store a new random revision key; model, prompt versions and query settings are in the settings hash; TTL `ANSWER_CACHE_TTL_S` (600 s) |
| `kg:rl:<hash of valid API key or client address>:<window>` | request counter | fixed one-minute window, `RATE_LIMIT_PER_MINUTE` (120) |

Without `REDIS_URL` the same interfaces are backed by in-process dictionaries. A `rediss://` URL turns on TLS with certificate verification; `REDIS_CA_CERT` supplies a private CA (Memorystore).

## Kafka design

Topics (prefix `KAFKA_TOPIC_PREFIX`, default `kg.`):

| Topic | Key | Partitions | Producer | Consumer |
|-------|-----|-----------:|----------|----------|
| `kg.document.ingested` | doc_id | 3 | API (`POST /documents`) | extract worker, group `kg-extract` |
| `kg.document.ingested.dlt` | doc_id | 1 | extract worker | operators (inspect; upload the document again, or run `index`, to repeat it) |
| `kg.graph.updated` | `graph` | 1 | extract worker | community worker, group `kg-communities` |
| `kg.graph.updated.dlt` | `graph` | 1 | community worker | operators |

- **Contracts.** Event bodies are JSON validated against `schemas/kg.document.ingested.v1.json` and `schemas/kg.graph.updated.v1.json` (draft 2020-12) on both sides. Headers carry the event type, schema version, content type, producer and a correlation id (from `X-Request-Id`). The event carries the document id and content hash, not the content: the document is stored before the event is published.
- **Producer.** `acks=all`, idempotence on, and `POST /documents` waits for the delivery report before answering 202; if Kafka is unavailable it answers 503 with `Retry-After` and the document stays stored for a later `POST /index`.
- **Ordering.** Keying by document id keeps all versions of one document in order on one partition; the 3 partitions let up to three extract workers share the load.
- **Delivery.** Manual commits with cooperative-sticky assignment. The extract worker commits only after the graph write and the `kg.graph.updated` publish, so a crash replays the record; a replay is harmless because a document already indexed at its hash is not extracted again; only a graph rebuild that is still missing is done. An integration test crashes a worker before it commits and checks that a second worker in the same group receives the record and indexes the document.
- **Failures.** A record that fails schema validation or names a document that is not stored goes straight to the dead-letter topic. Other errors of a record are retried with exponential backoff (`KAFKA_RETRY_BACKOFF_MS` 500 to `KAFKA_RETRY_BACKOFF_MAX_MS` 8000) up to `KAFKA_MAX_ATTEMPTS` (3), then dead-lettered. Dead-letter records keep the original key, value and headers and add `dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset`, `dlt-error-class`, `dlt-error-message`, `dlt-attempts`, `dlt-worker` and `dlt-failed-at` (and `dlt-value-omitted` instead of the value when the record would be too large with them; its key and own headers are left out too if they alone are too large).
- **Outages.** While PostgreSQL or Kafka is away, the worker waits with the same backoff, tries the same record again and dead-letters nothing. The same holds for a model provider that answers 429 or 5xx or refuses the API key (401), but for at most `KAFKA_MODEL_OUTAGE_MAX_S` (3600), since a provider that always fails on one document looks the same. The partitions are paused and the consumer keeps polling meanwhile, so the worker stays in its group. A worker that starts before the database has this version's migrations waits for them.
- **Debounce.** Community detection runs over the whole graph, so the community worker waits until no update has arrived for `COMMUNITY_DEBOUNCE_S` (5 s), or at most `COMMUNITY_MAX_WAIT_S` (60 s) after the first pending one, runs once, and commits all pending offsets. It skips the rebuild when the stored community revision already matches the graph revision.
- **Topics in production.** Workers create missing topics through the admin API when `KAFKA_CREATE_TOPICS=true` (the default, for local use). The cloud overlays set it to true as well; compose and the local overlay set it to false, because a one-off job creates the topics there. Dead letters are kept for `KAFKA_DLT_RETENTION_DAYS` (28; 7 on Azure, the most that a Standard Event Hubs namespace keeps).

## Data model

PostgreSQL schema (`graphrag_kb/migrations/`; the vector dimension comes from `EMBEDDING_DIM`, default 384):

| Table | Contents |
|-------|----------|
| `documents` | id, title, type, source, content, content hash, indexed hash |
| `chunks` | chunk id, document, section, ordinal, text, tokens, `vector` with an HNSW cosine index, the embedder that made it |
| `chunk_extractions` | validated extraction output per chunk, with extractor, prompt version, tokens and ok or skipped status |
| `entities` | id, canonical name, type, description, aliases, degree, name `vector` (HNSW) |
| `relations` | source and target entities (foreign keys, both indexed), type, description, weight, evidence chunk ids |
| `entity_mentions` | which chunk mentions which entity under which surface form |
| `claims` | typed statements (root cause, goal, renewal date, ...) about an entity, with their chunk |
| `communities`, `community_members` | level, parent, ordered members |
| `community_reports` | title, summary, rating, findings (jsonb), input hash, `vector` |
| `extraction_runs` | per run: mode, extractor, prompt version, documents and chunks, LLM calls, tokens, cost, status, timings, documents that failed |
| `graph_meta` | one row: revision, graph and community revision, how far the graph is behind the chunks, embedder names, revision key, stats |
| `schema_migrations` | applied migrations with checksums |

- **Migrations.** Numbered SQL files applied by `python -m graphrag_kb migrate` under a Postgres advisory lock, each in its own transaction, recorded with a checksum; an edited migration is reported instead of silently skipped. 002 to 004 only add columns, one table each, so replicas of the previous version keep working during a rolling update, and chunks that such a replica stored without finishing the graph are found and finished. The first index run after the update rebuilds the graph once and embeds the chunks again, in parts (a run that stops goes on from there), without extraction calls; until then search uses the stored vectors, which are still right.
- **Atomic graph writes.** Replacing the graph (entities, relations, mentions, claims) and replacing communities and reports each happen in one transaction. Graph rebuilds take turns under one advisory lock, community rebuilds under another, across all processes (API and workers); extraction runs side by side, and of two runs over the same document only the one with the current content is stored. The locks are held on connections of their own, so a rebuild that waits takes none from the pool.
- **Same answers on both stores.** Orderings use `COLLATE "C"` so that Postgres returns rows in the same order as the in-memory store. An integration test runs all 48 questions in all 4 modes on both stores and requires identical answers, and another checks that the recursive CTE returns the same paths as the in-memory walk.
- **Connections.** A small fixed-size pool written for this project; a connection that sat idle is tested before it is used, and connecting, statements (30 s) and dead peers have timeouts. `sslmode` and other options are taken from `DATABASE_URL`, so `?sslmode=require` works for managed databases.

## Results

All numbers below come from `python -m graphrag_kb eval` run in this repository on 2026-12-29, with the offline stand-ins (pattern extractor, 384-dimension hashing embeddings, extractive generator) over the 48 labelled questions. The memory store and PostgreSQL gave the same quality numbers; the latencies shown are from the memory store (on PostgreSQL the auto mode mean was 9.4 ms, p95 12.3 ms, on a busy shared machine).

| Mode | Fact recall | Retrieval recall | Evidence recall | Citation validity | Refusal correctness | Prompt tokens (mean) | Latency ms (mean / p95) |
|------|-------------|------------------|-----------------|-------------------|---------------------|---------------------|--------------------------|
| naive | 0.361 | 0.594 | 0.492 | 1.000 | 0.708 | 302 | 1.2 / 1.4 |
| local | 0.810 | 0.845 | 0.810 | 1.000 | 0.833 | 984 | 3.9 / 5.5 |
| global | 0.381 | 0.405 | 0.474 | 1.000 | 0.625 | 7194 | 5.4 / 6.4 |
| auto | 1.000 | 1.000 | 0.998 | 1.000 | 1.000 | 2142 | 4.5 / 6.6 |

Fact recall is the share of the expected facts that stand in the answer; retrieval recall is the share that stand in the chunks the mode retrieved, whatever the generator then wrote.

Retrieval recall by question type, with naive search also at the same prompt size as local search (`NAIVE_TOP_K=26`, 981 tokens on average):

| Mode | single-hop (16) | multi-hop (18) | global (8) |
|------|---:|---:|---:|
| naive, 5 chunks (default) | 0.938 | 0.278 | 0.619 |
| naive, 26 chunks | 1.000 | 0.861 | 0.982 |
| local | 1.000 | 1.000 | 0.189 |
| global | 0.500 | 0.056 | 1.000 |
| auto | 1.000 | 1.000 | 1.000 |

Fact recall by question type (refusal correctness for the unanswerable column):

| Mode | single-hop (16) | multi-hop (18) | global (8) | unanswerable (6) |
|------|---:|---:|---:|---:|
| naive | 0.938 | 0.000 | 0.021 | 1.000 |
| local | 1.000 | 1.000 | 0.000 | 1.000 |
| global | 0.500 | 0.000 | 1.000 | 1.000 |
| auto | 1.000 | 1.000 | 1.000 | 1.000 |

Routing in auto mode: single-hop to local 16 times, multi-hop to local 18 times, global to global 8 times, unanswerable to local twice and naive four times.

Indexing the 46 documents took 1.2 s of wall time on PostgreSQL including process start (same busy machine); the incremental re-run over the unchanged corpus took 0.7 s and extracted nothing.

How to read these numbers:

- **They show retrieval structure, not LLM quality.** The extractor, embeddings and generator are deterministic stand-ins. The pattern extractor was written for the sentence patterns the corpus generator uses, so extraction here is close to perfect, and auto's 1.000 is an upper bound for this pipeline, not a prediction of what an LLM extractor would reach.
- **Do not read naive's 0.000 on multi-hop questions as a limit of vector search.** It is what this stand-in generator writes from 5 chunks: it picks at most two sentences that resemble the question. The retrieval table is the fair comparison. With the same prompt size as local search, plain vector search does bring 0.861 of the multi-hop facts and 0.982 of the global ones, which a real model could then combine. What the graph adds here is the rest: local search reaches all multi-hop facts, in a chain that names each step, and community reports cover all global ones (at about seven times the tokens).
- **Citation validity** is the share of citations whose chunk holds at least half of the terms of the sentences that cite it. It is 1.000 here because the stand-in copies its sentences from the chunk it cites; with a model it can be lower.
- **Answer precision is not measured.** Fact recall checks that the expected facts appear in the answer; it does not penalise extra sentences (the INC-2041 answer above also lists Payments team members).
- **Refusal correctness** counts a refusal of an answerable question as wrong and an answer to an unanswerable one as wrong, so forcing the wrong mode lowers it.

To run with a real model, set `OPENAI_API_KEY` or `ANTHROPIC_API_KEY` (and optionally `LLM_PROVIDER`, `OPENAI_MODEL`, `ANTHROPIC_MODEL`, `OPENAI_EMBED_MODEL`, `EMBEDDING_DIM`), re-index with `--full` and re-run `eval`. That path is exercised here only against HTTP responses written by hand after the providers' documentation (respx), so no real-model numbers are reported.

## Run with PostgreSQL, Redis and Kafka

```bash
export DATABASE_URL=postgresql://user:password@localhost:5432/graphrag   # placeholder credentials
export REDIS_URL=redis://localhost:6379/10
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092

python -m graphrag_kb migrate
python -m graphrag_kb index --corpus data/corpus
python -m graphrag_kb eval
python -m graphrag_kb worker --role extract       # in one terminal
python -m graphrag_kb worker --role communities   # in another
KG_API_KEYS=dev-key uvicorn graphrag_kb.api:get_app --factory --port 8000
```

With `KAFKA_BOOTSTRAP_SERVERS` set, `POST /documents` returns 202 and the workers do the indexing. `DB_SCHEMA` puts all tables in a separate schema (the tests use one schema per test run).

## Run on Docker and Kubernetes

### Docker

```bash
docker build -t graphrag-knowledge-assistant:local .
docker run --rm -p 8000:8000 graphrag-knowledge-assistant:local
```

A multi-stage build on `python:3.12.8-slim-bookworm`. The build stage installs the pinned requirements and indexes the corpus into `/app/var/graph.json`, so the image answers questions with no services attached. The build stage also runs the evaluation (into a throwaway snapshot) and ships the report as `/app/var/eval_report.json` (`KG_EVAL_REPORT`), which `GET /evaluation` serves to the web UI; it describes the in-memory stand-in run, as its `store` and `generator` fields say. The runtime stage runs as uid 10001 with a health check on `/readyz`.

The web UI has its own image: `docker build -t graphrag-knowledge-assistant-ui:local frontend` (`make ui-docker`).

### docker compose: the whole stack

`docker compose up --build` starts PostgreSQL with pgvector, Redis, Kafka in KRaft mode, a one-off job that creates the four topics, a one-off job that migrates and indexes, the API on port 8000, the extract worker, the community worker and the web UI on port 8501. All services share one environment block (Redis DB 10, `KAFKA_CREATE_TOPICS=false` because the init job creates topics, no snapshot).

### Kubernetes (kustomize)

```text
k8s/base                 API Deployment (migrate init container, probes, restricted security context),
                         Service, HPA, PDB, extract worker (2 replicas), community worker (1 replica,
                         Recreate), NetworkPolicy, ServiceAccount, ConfigMap; Secret graphrag-secrets
                         is referenced, not included; web UI Deployment (2 replicas, /_stcore/health
                         probes, own ServiceAccount), Service, PDB and NetworkPolicy
k8s/overlays/local       kind: Postgres, Redis and Kafka in the namespace, topic and seed Jobs,
                         dev secrets from a secretGenerator, image :local with IfNotPresent
k8s/overlays/aws         EKS: IRSA, ALB ingress, ExternalSecret from AWS Secrets Manager, ECR image,
                         RDS (sslmode=require), ElastiCache rediss://, MSK SCRAM-SHA-512 on 9096;
                         the ALB admits only the source ranges you set
k8s/overlays/azure       AKS: workload identity (client-id annotation, pod label), web app routing
                         ingress, ExternalSecret from Key Vault, ACR image, Flexible Server
                         (sslmode=require), Azure Cache for Redis rediss://...:6380,
                         Event Hubs Kafka endpoint :9093 with SASL_SSL PLAIN; both Ingresses
                         admit only the source ranges you set
k8s/overlays/gcp         GKE: Workload Identity (iam.gke.io/gcp-service-account), gce ingress with a
                         ManagedCertificate, BackendConfigs and a Cloud Armor policy, ExternalSecret from Secret Manager,
                         Artifact Registry image, Cloud SQL by private IP (Auth Proxy patches included,
                         commented out), Memorystore with REDIS_CA_CERT, Managed Kafka
                         bootstrap.<cluster>.<region>.managedkafka.<project>.cloud.goog:9092
```

On kind:

```bash
docker build -t graphrag-knowledge-assistant:local .
docker build -t graphrag-knowledge-assistant-ui:local frontend
kind load docker-image graphrag-knowledge-assistant:local graphrag-knowledge-assistant-ui:local
kubectl apply -k k8s/overlays/local
kubectl -n graphrag-knowledge-assistant port-forward svc/graphrag-api 8000:80
kubectl -n graphrag-knowledge-assistant port-forward svc/graphrag-ui 8501:80   # the web UI
```

In the cloud overlays the ingress sends the API's paths (`/query`, `/documents`, `/index`, `/entities`, `/communities`, `/evaluation`, `/healthz`, `/readyz`, `/metrics`) to the API and everything else to the web UI. A Streamlit session lives on one replica over a WebSocket, so the UI backend gets sticky sessions and long timeouts: ALB target group stickiness and a 300 s idle timeout on AWS, a second Ingress with NGINX cookie affinity on Azure, and a BackendConfig with cookie affinity and a 3600 s timeout on GCP. Patches that select Deployments by label (Azure workload identity, GCP Kafka credentials) leave the UI out.

Reading needs no login, neither on the API nor in the web UI, so every ingress admits only the source ranges you set: `REPLACE_WITH_ALLOWED_CIDRS` on AWS and on both Azure Ingresses, a Cloud Armor policy on both Google Cloud backends. Put your own access control in front before widening them. `FORWARDED_ALLOW_IPS` in each overlay names the proxies whose `X-Forwarded-For` the rate limit may believe (the VPC on AWS, the pod range on Azure, Google's front ends and the load balancer's address on GCP).

The cloud overlays expect the infrastructure from `../../../infra/terraform/` (one directory per cloud). They use its names: namespace and service account `graphrag-knowledge-assistant`, database `graphrag_knowledge_assistant`, and the runtime secret it writes to each cloud's secret store. Values that depend on your account are placeholders such as `<account-id>` and `REPLACE_WITH_IMAGE_TAG`. Three points to check against the Terraform outputs:

- **AWS:** the Terraform MSK cluster defaults to SASL/SCRAM on port 9096, which the overlay uses. TLS-only (9094) is a config change; IAM auth (9098) is not supported by this client (see Limitations).
- **Azure:** Event Hubs exposes Kafka on 9093 with SASL_SSL PLAIN, user `$ConnectionString` and the connection string as the password. The workers create the topics through the Kafka admin API, which needs the Manage right that Terraform gives by default (`eventhubs_allow_topic_admin`). To create them in Terraform instead, set `KAFKA_CREATE_TOPICS=false` there and here `kafka_topics = { "graphrag-knowledge-assistant" = [{ name = "kg.document.ingested", partitions = 3 }, { name = "kg.document.ingested.dlt", partitions = 1 }, { name = "kg.graph.updated", partitions = 1 }, { name = "kg.graph.updated.dlt", partitions = 1 }] }`.
- **GCP:** the Terraform runtime secret sets `KAFKA_SASL_MECHANISM=OAUTHBEARER`, which this client does not implement. The overlay overrides it with SASL_SSL PLAIN and a service account key from the secret `graphrag-kafka-sasl`, which Managed Kafka accepts.

Every overlay renders with `kubectl kustomize` (local 26 objects, aws 19, azure 20, gcp 23); none was applied to a real cluster.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `KG_SNAPSHOT` | `var/graph.json` | JSON snapshot for the memory store (empty: no snapshot) |
| `DATABASE_URL`, `DB_SCHEMA`, `DB_POOL_SIZE` | unset, `public`, 4 | PostgreSQL store; `sslmode` is read from the URL |
| `REDIS_URL`, `REDIS_KEY_PREFIX`, `REDIS_CA_CERT` | unset, `kg:`, unset | Redis caches and rate limit; `rediss://` enables TLS |
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC_PREFIX` | unset, `kg.` | Kafka mode |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CA_LOCATION` | `PLAINTEXT`, unset | Kafka security (PLAIN and SCRAM-SHA-256/512) |
| `KAFKA_MAX_ATTEMPTS`, `KAFKA_RETRY_BACKOFF_MS`, `KAFKA_RETRY_BACKOFF_MAX_MS` | 3, 500, 8000 | worker retries before the dead-letter topic |
| `KAFKA_MODEL_OUTAGE_MAX_S` | 3600 | how long a worker waits for a model provider that is away before a record counts as failed |
| `KAFKA_CREATE_TOPICS`, `KAFKA_REPLICATION_FACTOR`, `KAFKA_DLT_RETENTION_DAYS` | true, 1, 28 | topic creation by the workers |
| `COMMUNITY_DEBOUNCE_S`, `COMMUNITY_MAX_WAIT_S` | 5, 60 | community worker debounce |
| `LLM_PROVIDER` | `anthropic` if its key is set, else `openai` if its key is set, else `standin` | answer, extraction and report model |
| `OPENAI_API_KEY`, `OPENAI_MODEL`, `OPENAI_EMBED_MODEL`, `OPENAI_BASE_URL` | unset, `gpt-4o-mini`, `text-embedding-3-small` | OpenAI |
| `ANTHROPIC_API_KEY`, `ANTHROPIC_MODEL`, `ANTHROPIC_EFFORT`, `ANTHROPIC_BASE_URL` | unset, `claude-sonnet-5-5`, `medium` | Anthropic; effort is how long the model thinks (low to max, empty for a model without the setting) |
| `HTTP_TIMEOUT_S`, `HTTP_MAX_RETRIES` | 180, 3 | one model or embedding call |
| `EMBEDDINGS_PROVIDER`, `EMBEDDING_DIM` | `hashing` (or `openai` with a key), 384 | embeddings; the dimension is also used by the migration |
| `LLM_PRICE_INPUT_PER_MTOK`, `LLM_PRICE_OUTPUT_PER_MTOK` | 0, 0 | cost accounting per million tokens |
| `ROUTER_USE_LLM` | false | LLM routing instead of the heuristic |
| `MIN_SUPPORT`, `LOCAL_MAX_HOPS`, `LOCAL_TOKEN_BUDGET`, `GLOBAL_TOKEN_BUDGET`, `GLOBAL_COMMUNITY_LEVEL`, `NAIVE_TOP_K` | 0.5, 3, 1500, 1800, 0, 5 | query tuning |
| `RESOLUTION_SIMILARITY`, `COMMUNITY_RESOLUTION`, `COMMUNITY_SEED`, `CHUNK_MAX_TOKENS` | 0.88, 1.0, 42, 160 | indexing tuning |
| `KG_EVAL_REPORT` | `var/eval_report.json` | where `eval` writes its report and `GET /evaluation` reads it (empty: none) |
| `KG_API_KEYS`, `RATE_LIMIT_PER_MINUTE`, `ANSWER_CACHE_TTL_S`, `LLM_CACHE_TTL_S` | unset, 120, 600, 604800 | API |
| `FORWARDED_ALLOW_IPS` | `127.0.0.1` | proxies whose `X-Forwarded-For` names the client (read by uvicorn; addresses or CIDRs) |

Configuration parsing, including `sslmode`, `rediss://` and the Kafka security settings, is covered by unit tests.

## Testing

Measured in this repository on 2026-12-29:

```bash
# offline: no services, about 5 seconds
python -m pytest -m "not postgres and not redis and not kafka"
# 227 passed, 32 deselected

# integration: PostgreSQL with pgvector, Redis and Kafka on localhost
DATABASE_URL=postgresql://user:password@localhost:5432/graphrag \
REDIS_URL=redis://localhost:6379/10 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
python -m pytest -m "postgres or redis or kafka"
# 32 passed, 227 deselected (about 30 seconds)

# web UI: Streamlit AppTest pages against a mocked API (respx), about 5 seconds
cd frontend && pip install -r requirements-dev.txt
ruff check . && ruff format --check . && python -m pytest
# 49 passed
```

The offline tests cover configuration, chunking, extraction validation and retry, resolution rules, Louvain determinism and hierarchy, reports, incremental indexing, the router and each query mode, the answer gate and citation checks, the OpenAI and Anthropic adapters against hand-written HTTP responses (respx), caches and metrics, the API with its limits and error answers, runs that stop half way and are completed by the next one, event schemas and both workers against an in-memory broker (retries, outages, dead-lettering, commit order, debounce), the evaluation and the CLI.

The web UI tests use response bodies recorded from this API (`frontend/tests/fixtures/api_bodies.json`). They cover the HTTP client (paths, parameters, the key header on writes only, the 401, 422, 429 and 503 messages, an unreachable API), the graph and table helpers, and every page run with `streamlit.testing.v1.AppTest`: readiness and stand-in notices, one-mode and four-mode answers, refusals, entity search, neighbourhood and two-hop graphs, community navigation, evaluation filters, adding a document and re-indexing with the session key, and the offline states, a slow API, and text from documents that must not be rendered. The pages were also run against the live API (memory store), and `streamlit run` answered `/_stcore/health` with 200.

The integration tests run against real services: migrations (idempotent, edited-migration detection, `sslmode`), PostgreSQL parity with the memory store over all 48 questions in all 4 modes, recursive CTE path parity, vector search, atomic graph replacement, the advisory lock between two stores, concurrent uploads, rebuilds and community runs, the upgrade of a database of the previous version, connections the server closed, the API on PostgreSQL, Redis DB selection, TTLs, a rate limit and caches shared between two instances, and Kafka: topic creation, publisher acknowledgements and keys, both workers end to end, dead-lettering of poison and unknown documents, an outage in mid-stream, and redelivery after a worker dies before committing. Each run uses its own schema, key prefix and topic and group names and removes them afterwards.

The CI workflow (`.github/workflows/genai-graphrag-knowledge-assistant.yml`) runs ruff, compileall, the corpus check, the offline tests and a smoke run with an evaluation gate on Python 3.12 and 3.13; the integration tests against service containers; a `frontend` job that lints, compiles and tests the web UI; and a container job that builds and queries the image, checks `GET /evaluation`, builds the web UI image and runs it against the API image, validates the compose file and renders every overlay.

## Limitations and next steps

- **Stand-in quality.** The offline extractor is pattern based and tuned to the generator's sentences, so the evaluation measures the retrieval structure on near-perfect extraction. The next step is to run the same evaluation with an LLM extractor and report the drop in fact recall and the token cost per document.
- **Answer precision.** Answers include neighbouring evidence; only recall is scored. A precision or faithfulness score (for example sentence-level entailment against the cited chunk) is not implemented.
- **Naive mode** relies on term overlap. The multi-word name guard refuses questions about names that are absent ("the Platform Reliability team"), but a question with a single unknown word and enough overlapping terms can still be answered from a different entity's chunks.
- **Global search** is fixed to one community level; it does not choose a level by question breadth or use dynamic community selection.
- **Kafka authentication** supports PLAIN and SCRAM. AWS MSK IAM and GCP OAUTHBEARER are not implemented, which is why the GCP overlay uses a service account key over PLAIN.
- **Communities** are always recomputed over the whole graph; that is cheap at this size (65 entities) but would need incremental community maintenance at scale.
- **Web UI:** it reads; the only writes are adding a document and re-indexing. There is no sign-in: anyone who can reach the UI can read the graph (as with the API's read endpoints), and writes need an API key.
- **Not verified here:** deployment of any overlay to a cluster, and calls to real model APIs. Both images were built and run together on 2026-12-29, with a question, the evaluation report and both health checks answered.

## Project structure

```text
graphrag_kb/            package: config, chunking, extraction, resolution, community, reports, indexer,
  llm/                  OpenAI and Anthropic adapters (httpx), stand-ins, metered and cached wrappers
  query/                router, naive, local, global, citation checks, engine
  store/                store protocol, memory store with JSON snapshot, PostgreSQL store
  events/               schemas, Kafka config, publisher, in-memory broker, workers
  migrations/           numbered SQL migrations
  api.py, cli.py        FastAPI app and command line
prompts/                versioned prompts (extraction, reports, routing, answers, global map and reduce)
schemas/                JSON Schemas of the Kafka events
data/corpus/            46 generated documents; data/eval/questions.jsonl: 48 labelled questions
scripts/                corpus generator
tests/                  offline and integration tests
frontend/               Knowledge Graph Explorer web UI (Streamlit): app.py, pages/, kg_ui/ (HTTP client,
                        cached reads, graph and table helpers), tests/ (AppTest, respx), Dockerfile
k8s/                    kustomize base and overlays
examples/               HTTP requests and an extra document
docs/diagram-spec.md    specification of the architecture diagram
```

## Built with AI assistance

This project was written with the help of an AI coding assistant; the design, the code and every number in this README were checked by running the code in this repository.

## License

MIT. See [LICENSE](LICENSE).
