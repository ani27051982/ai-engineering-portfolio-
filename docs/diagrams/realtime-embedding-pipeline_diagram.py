# Draws the architecture diagram PNG for the real-time embedding pipeline in Go.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
# Architecture of projects/go/realtime-embedding-pipeline: the web UI, the change stream,
# the pipeline stages, the outputs, the query path and the stores.
g=D(1800,1740,"Real-time Embedding Pipeline","Go • franz-go Kafka consumer group • LLM enrichment • batched embeddings • PostgreSQL + pgvector • Redis • React UI • lag SLOs")

def box(x0,y0,x1,y1,name,lines,k='gray',w=3,step=None,topic=False):
    for l in lines: assert g.d.textlength(l,font=_f(19))<=x1-x0-30,(name,l)
    assert g.d.textlength(name,font=_f(23,True))<=x1-x0-(70 if step else 30),name
    g.box(x0,y0,x1,y1,name,lines,k,w=w,step=step)
    if topic: g.d.rounded_rectangle((x0+6,y0+6,x1-6,y1-6),radius=12,outline=(124,58,237),width=1)

X=[(40,356),(400,716),(760,1076),(1120,1436),(1480,1760)]
X4=[(40,420),(470,850),(900,1280),(1330,1760)]

# ---- web UI ------------------------------------------------------------------------------
g.band("Web UI (frontend/): React app on unprivileged nginx; one origin, so the API needs no CORS",140,320,1)
Y0,Y1=172,305
box(40,Y0,620,Y1,"Fieldnote Index Console",["React 19, Vite, TanStack Query: live","dashboard (polls /v1/stats every 2 s),","search, ticket detail, dead letters"],'blue',w=4)
box(680,Y0,1180,Y1,"nginx (UI container)",["serves the build with SPA fallback","and a strict CSP; proxies /api/ to","the API (API_UPSTREAM)"],'gray')
box(1240,Y0,1760,Y1,"Ticket detail",["similar tickets, suggested articles","with a cited answer ([n] links),","version history with lag per version"],'gray')
g.arrow([(620,238),(678,238)],"/api",(626,206))

# ---- band 1: sources and entry points ----------------------------------------------------
g.band("Change stream and entry points",340,560,0)
Y0,Y1=372,545
box(X4[0][0],Y0,X4[0][1],Y1,"Synthetic help desk",["embedpipe generate: tickets and","KB articles, c/u/d events with","duplicates, stale and poison;","deterministic for a seed"],'gray',w=4)
box(X4[1][0],Y0,X4[1][1],Y1,"emb.cdc.events",["Debezium-like envelope;","key tenant/entity_id,","6 partitions, 7 days,","per-entity order"],'purp',w=4,topic=True)
box(X4[2][0],Y0,X4[2][1],Y1,"Query API (net/http)",["X-API-Key selects the tenant;","/v1/search, /v1/tickets/{id}/...,","/v1/stats, /v1/dlq, /metrics;","Lua token bucket per tenant"],'gray',w=4)
box(X4[3][0],Y0,X4[3][1],Y1,"embedpipe CLI",["serve, pipeline, generate,","replay, migrate, topics,","bench (lag and throughput),","eval (labelled stream)"],'gray')
g.arrow([(X4[0][1],458),(X4[1][0]-2,458)])

# ---- band 2: pipeline --------------------------------------------------------------------
g.band("Pipeline: consumer group emb-indexer; lanes by partition, bounded channels between stages",580,780,1)
Y0,Y1=612,765
box(X[0][0],Y0,X[0][1],Y1,"Decode",["JSON Schema v1, key","must match the body;","poison: dead letter"],'teal',step=1)
box(X[1][0],Y0,X[1][1],Y1,"Dedup and order",["event id window (Redis),","newer version wins;","stale and dupes skipped"],'teal',step=2)
box(X[2][0],Y0,X[2][1],Y1,"LLM enrichment",["summary, category,","sentiment as strict JSON;","PII redacted first"],'amber',w=4,step=3)
box(X[3][0],Y0,X[3][1],Y1,"Chunk",["sentence-aware chunks,","120 tokens, overlap 20;","content hash per chunk"],'teal',step=4)
box(X[4][0],Y0,X[4][1],Y1,"Batch embed",["64 texts or 10 ms linger;","token bucket per minute;","cache skips known text"],'amber',w=4,step=5)
for i in range(4): g.arrow([(X[i][1],688),(X[i+1][0]-2,688)])

# ---- band 3: sink and outputs ------------------------------------------------------------
g.band("Index write, outputs and offsets",800,1020,0)
Y0,Y1=852,1005
box(X[0][0],Y0,X[0][1],Y1,"Stats and metrics",["lag p50/p95/p99, rates,","failure rate; Redis","snapshot + Prometheus"],'gray')
box(X[1][0],Y0,X[1][1],Y1,"Dead-letter topic",["emb.cdc.events.dlt:","dlt-* error headers,","copy in dead_letters"],'purp',topic=True,step=7)
box(X[2][0],Y0,X[2][1],Y1,"Offset commit",["contiguous prefix of","finished records only;","drain on SIGTERM"],'purp',w=4,step=8)
box(X[3][0],Y0,X[3][1],Y1,"emb.index.updated",["one event per write:","entity, version, op,","chunks, lag_ms"],'purp',topic=True)
box(X[4][0],Y0,X[4][1],Y1,"Upsert",["idempotent by id and","version; deletes drop","the vectors"],'teal',w=4,step=6)
g.arrow([(X[4][0],928),(X[3][1]+2,928)])
g.arrow([(X[3][0],928),(X[2][1]+2,928)])
g.arrow([(X[1][1],928),(X[2][0]-2,928)])

# ---- band 4: query path ------------------------------------------------------------------
g.band("Query path (read only against the index)",1040,1240,1)
Y0,Y1=1072,1225
box(X[0][0],Y0,X[0][1],Y1,"Search",["redact, embed (cache),","HNSW over chunks with","kind/category/date filters"],'blue',w=4,step=9)
box(X[1][0],Y0,X[1][1],Y1,"Similar tickets",["entity vector = mean","of its chunks; nearest","other tickets"],'blue')
box(X[2][0],Y0,X[2][1],Y1,"Suggested articles",["nearest KB articles","above a score floor;","cited RAG answer"],'blue',w=4)
box(X[3][0],Y0,X[3][1],Y1,"Answerer",["extractive stand-in or","OpenAI / Anthropic; JSON","checked, citations valid"],'amber')
box(X[4][0],Y0,X[4][1],Y1,"History and DLQ",["every applied version","with its lag; dead","letters per tenant"],'blue')
g.arrow([(X[2][1],1148),(X[3][0]-2,1148)])

# ---- band 5: stores and deployment -------------------------------------------------------
g.band("Stores and deployment",1260,1460,0)
Y0,Y1=1292,1445
box(X4[0][0],Y0,X4[0][1],Y1,"Kubernetes",["API (HPA 2 to 6), pipeline,","UI, migrate init, PDBs;","kind, EKS, AKS, GKE"],'gray')
box(X4[1][0],Y0,X4[1][1],Y1,"Redis",["emb:ec:<sha256(model, text)>,","emb:dedup:<event id>,","emb:rl:<tenant>, emb:stats:*"],'red')
box(X4[2][0],Y0,X4[2][1],Y1,"In-memory store",["exact cosine, same","contract; JSON snapshot;","tests, replay, bench"],'green')
box(X4[3][0],Y0,X4[3][1],Y1,"PostgreSQL + pgvector",["entities, entity_chunks","(HNSW), entity_versions,","dead_letters; migrations"],'green',w=4)

g.foot(1480,"UI over HTTPS /api  •  1 decode  •  2 dedup  •  3 enrich  •  4 chunk  •  5 embed  •  6 upsert  •  7 dead letter  •  8 commit  •  9 search",
       "Each partition maps to one lane, so an entity's events stay in order while partitions run concurrently; an offset is committed only after its record is done",
       "Measured: lag p50 11.6 ms, p95 13.3 ms at 200 events/s; similar-ticket hit@5 1.000, article hit@1 0.988",
       "In memory with offline stand-ins on 4 CPUs; the same quality on PostgreSQL + pgvector through Kafka (scripts/ci-kafka-e2e.sh). Tests: see README.")
# cross-band arrows
g.arrow([(930,305),(930,330),(1090,330),(1090,370)],"HTTPS /api",(1102,336))
g.arrow([(660,545),(660,566),(28,566),(28,688),(38,688)],"fetch",(440,544))
g.arrow([(1620,765),(1620,850)],"vectors",(1632,790))
g.arrow([(558,765),(558,850)],"poison or retries exhausted",(570,790))
g.arrow([(1760,980),(1772,980),(1772,1255),(1545,1255),(1545,1290)],"rows, HNSW",(1600,1262))
g.arrow([(1100,545),(1100,1032),(558,1032),(558,1070)],"queries",(880,1036))
g.save(sys.argv[1])
