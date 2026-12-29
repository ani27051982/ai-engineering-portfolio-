# Architecture diagram specification

This file describes `docs/architecture.png`, which is drawn separately from this spec. The
layout is six horizontal bands, read top to bottom. Each band holds at most five boxes. Each box
has a bold name and two to four short lines. Arrows carry the label given in the arrow lists.

Colours: ingestion and indexing in blue, stores in green, query path in orange, Kafka in purple,
evaluation, sources and operations in grey, Redis and the answer gate in red; the picture has a color key
for boxes and lines. Rounded rectangles for processes, cylinders for stores, a
double-bordered box for each Kafka topic.

## Band 0: Web UI

| Box | Lines |
|-----|-------|
| Knowledge Graph Explorer | Streamlit, httpx, Altair: ask in one mode or all four, entity graphs, community reports, evaluation, documents |
| Session and caching | API key in `st.session_state` only; reads cached 15 s, questions are not |
| Read endpoints added for the UI | GET /entities?q=, GET /communities/{id}, GET /evaluation |

## Band 1: Sources and entry points

| Box | Lines |
|-----|-------|
| Synthetic corpus | 46 Markdown docs, fictional company "Corvane"<br>teams, services, incidents, ADRs, vendors, projects<br>`scripts/generate_corpus.py --check` |
| FastAPI | POST /documents, POST /index, POST /query<br>GET /entities/{id}, GET /communities<br>/healthz, /readyz, /metrics |
| CLI | `python -m graphrag_kb`<br>migrate, index, query, eval, worker, export-graph |
| LLM providers | OpenAI or Anthropic over httpx<br>stand-ins when no key is set<br>model names from env |

## Band 2: Indexing pipeline (left to right)

| Box | Lines |
|-----|-------|
| Chunk | section-aware, 160-token budget<br>content hash per document<br>unchanged documents skipped |
| Extract | versioned prompt `extract_graph.v2`<br>strict pydantic models, one retry then skip<br>pattern stand-in offline |
| Resolve | union-find on names, aliases, tokens<br>name-embedding cosine >= 0.88<br>never merges different numbers |
| Communities | hand-written Louvain, seeded<br>hierarchical levels L0, L1, L2<br>connectivity split |
| Reports | one report per community<br>extractive or LLM with fallback<br>reused when input hash unchanged |

## Band 3: Stores and caches

| Box | Lines |
|-----|-------|
| In-memory store | default, no services<br>JSON snapshot (`KG_SNAPSHOT`) |
| PostgreSQL + pgvector | documents, chunks, entities, relations<br>mentions, claims, communities, reports<br>extraction_runs with tokens and cost<br>HNSW cosine indexes, numbered migrations |
| Redis (DB 10, prefix `kg:`) | LLM cache: model, prompt version, prompt hash<br>answer cache keyed by graph revision<br>rate limit per valid API key or client; in-memory fallbacks |

## Band 4: Query path

| Box | Lines |
|-----|-------|
| Router | auto: heuristic (or LLM if enabled)<br>names an entity -> local<br>thematic cue -> global, else naive |
| Naive | vector top-k over chunks<br>baseline for comparison |
| Local | seeds from the name index<br>paths up to 3 hops (recursive CTE in Postgres)<br>chunk packing within a token budget |
| Global | map over community reports<br>reduce to cited points |
| Answer gate | support >= MIN_SUPPORT 0.5<br>identifier and name guards<br>every sentence cites a chunk, else "Not found in the documents." |

## Band 5: Event-driven indexing and evaluation

| Box | Lines |
|-----|-------|
| `kg.document.ingested` | key = doc_id, 3 partitions<br>JSON Schema validated |
| Extract worker (group `kg-extract`) | extract, resolve, write graph<br>commit after the DB write<br>waits while a store is away; other errors: retries with backoff, then `.dlt` with error headers |
| `kg.graph.updated` | key = "graph", 1 partition |
| Community worker (group `kg-communities`) | debounced rebuild<br>skips when community revision is current |
| Evaluation | 48 labelled questions, 4 question types<br>fact recall, evidence recall, citation validity<br>refusal correctness, tokens, latency |

## Arrows

- Synthetic corpus -> CLI: "index --corpus"
- FastAPI -> Chunk: "sync mode: index on upload"
- FastAPI -> `kg.document.ingested`: "Kafka mode: publish, 202"
- Chunk -> Extract -> Resolve -> Communities -> Reports: "chunks", "entities, relations, claims", "graph", "communities"
- Extract -> LLM providers: "JSON extraction (cached in Redis)"
- Reports -> PostgreSQL + pgvector / In-memory store: "replace graph atomically, bump revision"
- `kg.document.ingested` -> Extract worker: "consume"
- Extract worker -> PostgreSQL + pgvector: "write, then commit offset"
- Extract worker -> `kg.graph.updated`: "graph revision"
- `kg.graph.updated` -> Community worker: "debounce, rebuild communities and reports"
- Community worker -> PostgreSQL + pgvector: joins the line of the extract worker
- FastAPI -> Redis: "answer cache lookup"
- Web UI -> FastAPI: "HTTP (API_BASE_URL)"
- FastAPI -> Router: "POST /query (cache miss)"
- Router -> Naive, Local, Global: "mode"
- Naive, Local, Global -> Answer gate: "numbered context"
- Local -> PostgreSQL + pgvector: "recursive CTE paths"
- Global -> PostgreSQL + pgvector: "community reports"
- Evaluation -> Router: "every question in every mode"

## Footer

Measured here with the offline stand-ins (pattern extractor, hashing embeddings, extractive
generator), 48 questions: auto mode fact recall 1.000, refusal correctness 1.000, citation
validity 1.000. The same numbers on the in-memory store and on
PostgreSQL. Stand-in numbers show retrieval structure, not LLM quality.
