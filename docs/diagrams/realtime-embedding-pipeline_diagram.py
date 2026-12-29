# Draws the architecture diagram PNG for the real-time embedding pipeline in Go.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
# Architecture of projects/go/realtime-embedding-pipeline: the web UI, the change stream,
# the pipeline stages, the outputs, the query path and the stores.
g=D(1800,1880,"Real-time Embedding Pipeline","Go • franz-go Kafka consumer group • LLM enrichment • batched embeddings • PostgreSQL + pgvector • Redis • React UI • lag SLOs")

def box(x0,y0,x1,y1,name,lines,k='gray',w=3,step=None,topic=False):
    for l in lines: assert g.d.textlength(l,font=_f(19))<=x1-x0-30,(name,l)
    assert g.d.textlength(name,font=_f(23,True))<=x1-x0-(70 if step else 30),name
    g.box(x0,y0,x1,y1,name,lines,k,w=w,step=step)
    if topic: g.d.rounded_rectangle((x0+6,y0+6,x1-6,y1-6),radius=12,outline=(124,58,237),width=1)

X=[(40,356),(400,716),(760,1076),(1120,1436),(1480,1760)]
X4=[(40,420),(470,850),(900,1280),(1330,1760)]

# ---- web UI ------------------------------------------------------------------------------
g.band("Web UI (frontend/): React app on unprivileged nginx; one origin, so the API needs no CORS",140,328,1)
Y0,Y1=172,313
box(40,Y0,620,Y1,"Fieldnote Index Console",["React 19, Vite, TanStack Query: live","dashboard (polls /v1/stats every 2 s),","search, ticket detail, dead letters"],'blue',w=4)
box(680,Y0,1180,Y1,"nginx (UI container)",["serves the build with SPA fallback","and a strict CSP; proxies /api/v1/","to the API (API_UPSTREAM)"],'gray')
box(1240,Y0,1760,Y1,"Ticket detail",["similar tickets, suggested articles","with a cited answer ([n] links),","version history with lag per version"],'gray')
g.arrow([(620,238),(678,238)],"/api",(626,206))
g.arrow([(1240,238),(1182,238)],"/api",(1196,206))

# ---- band 1: sources and entry points ----------------------------------------------------
g.band("Change stream and entry points",398,618,0)
Y0,Y1=430,603
box(X4[0][0],Y0,X4[0][1],Y1,"Synthetic help desk",["embedpipe generate: tickets and","KB articles, c/u/d events with","duplicates, stale and poison;","deterministic for a seed"],'gray',w=4)
box(X4[1][0],Y0,X4[1][1],Y1,"emb.cdc.events",["Debezium-like envelope;","key tenant/entity_id,","6 partitions, 7 days,","per-entity order"],'purp',w=4,topic=True)
box(X4[2][0],Y0,X4[2][1],Y1,"Query API (net/http)",["X-API-Key selects the tenant;","/v1/search, /v1/tickets/{id}/...,","/v1/stats, /v1/dlq, /metrics;","Lua token bucket per tenant"],'gray',w=4)
box(X4[3][0],Y0,X4[3][1],Y1,"embedpipe CLI",["serve, pipeline, generate,","replay, migrate, topics,","bench (lag and throughput),","eval (labelled stream)"],'gray')
g.arrow([(X4[0][1],516),(X4[1][0]-2,516)])

# ---- band 2: pipeline --------------------------------------------------------------------
g.band("Pipeline: consumer group emb-indexer; lanes by partition, bounded channels between stages",650,850,1)
Y0,Y1=682,835
box(X[0][0],Y0,X[0][1],Y1,"Decode",["JSON Schema v1, key","must match the body;","poison: dead letter"],'teal',step=1)
box(X[1][0],Y0,X[1][1],Y1,"Dedup and order",["event id window (Redis),","newer version wins;","stale and dupes skipped"],'teal',step=2)
box(X[2][0],Y0,X[2][1],Y1,"LLM enrichment",["summary, category,","sentiment as strict JSON;","PII redacted first"],'amber',w=4,step=3)
box(X[3][0],Y0,X[3][1],Y1,"Chunk",["sentence-aware chunks,","120 tokens, overlap 20;","content hash per entity"],'teal',step=4)
box(X[4][0],Y0,X[4][1],Y1,"Batch embed",["64 texts or 10 ms linger;","token bucket per minute;","cache skips known text"],'amber',w=4,step=5)
for i in range(4): g.arrow([(X[i][1],758),(X[i+1][0]-2,758)])

# ---- band 3: sink and outputs ------------------------------------------------------------
g.band("Index write, outputs and offsets",884,1092,0)
Y0,Y1=924,1077
box(X[0][0],Y0,X[0][1],Y1,"Stats and metrics",["lag p50/p95/p99, rates,","failure rate; Redis","snapshot + Prometheus"],'gray')
box(X[1][0],Y0,X[1][1],Y1,"Dead-letter topic",["emb.cdc.events.dlt:","dlt-* error headers,","copy in dead_letters"],'purp',topic=True,step=7)
box(X[2][0],Y0,X[2][1],Y1,"Offset commit",["contiguous prefix of","finished records only;","drain on SIGTERM"],'purp',w=4,step=8)
box(X[3][0],Y0,X[3][1],Y1,"emb.index.updated",["one event per write:","entity, version, op,","chunks, lag_ms"],'purp',topic=True)
box(X[4][0],Y0,X[4][1],Y1,"Upsert",["idempotent by id and","version; deletes drop","the vectors"],'teal',w=4,step=6)
g.arrow([(X[4][0],1000),(X[3][1]+2,1000)])
g.arrow([(X[3][0],1000),(X[2][1]+2,1000)])
g.arrow([(X[1][1],1000),(X[2][0]-2,1000)])

# ---- band 4: query path ------------------------------------------------------------------
g.band("Query path (read only against the index)",1150,1384,1)
Y0,Y1=1216,1369
box(X[0][0],Y0,X[0][1],Y1,"Search",["redact, embed (cache),","HNSW over chunks with","kind/category/date filters"],'blue',w=4,step=9)
box(X[1][0],Y0,X[1][1],Y1,"Similar tickets",["entity vector = mean","of its chunks; nearest","other tickets"],'blue')
box(X[2][0],Y0,X[2][1],Y1,"Suggested articles",["nearest KB articles","above a score floor;","cited RAG answer"],'blue',w=4)
box(X[3][0],Y0,X[3][1],Y1,"Answerer",["extractive stand-in or","OpenAI / Anthropic; JSON","checked, citations valid"],'amber')
box(X[4][0],Y0,X[4][1],Y1,"History and DLQ",["every applied version","with its lag; dead","letters per tenant"],'blue')
g.arrow([(X[2][1],1292),(X[3][0]-2,1292)])

# ---- band 5: stores and deployment -------------------------------------------------------
g.band("Stores and deployment",1436,1636,0)
Y0,Y1=1468,1621
box(X4[0][0],Y0,X4[0][1],Y1,"Kubernetes",["API (HPA 2 to 6), pipeline,","UI, migrate init, PDBs;","kind, EKS, AKS, GKE"],'gray')
box(X4[1][0],Y0,X4[1][1],Y1,"Redis",["emb:ec:<sha256(model, text)>,","emb:dedup:<entity>:<event id>,","emb:rl:<tenant>, emb:stats:*"],'red')
box(X4[2][0],Y0,X4[2][1],Y1,"In-memory store",["exact cosine, same","contract; JSON snapshot;","tests, replay, bench"],'green')
box(X4[3][0],Y0,X4[3][1],Y1,"PostgreSQL + pgvector",["entities, entity_chunks","(HNSW), entity_versions,","announcements, dead_letters"],'green',w=4)

g.foot(1656,"UI over HTTPS /api  •  1 decode  •  2 dedup  •  3 enrich  •  4 chunk  •  5 embed  •  6 upsert  •  7 dead letter  •  8 commit  •  9 search",
       "Each partition maps to one lane, so an entity's events stay in order while partitions run concurrently; an offset is committed only after its record is done",
       "Measured: lag p50 11.6 ms, p95 13.3 ms at 200 events/s; similar-ticket hit@5 1.000, article hit@1 0.994",
       "In memory with offline stand-ins on 4 CPUs; the same quality on PostgreSQL + pgvector through Kafka (scripts/ci-kafka-e2e.sh). Tests: see README.")
# ---- lines between the bands, drawn after every band so no band covers them ---------------
line=lambda p: g.d.line(p,fill=(120,130,145),width=4,joint='curve')
g.arrow([(930,313),(930,338),(1090,338),(1090,428)],"HTTPS /api",(1102,344))
g.arrow([(1545,430),(1545,386),(660,386),(660,428)],"generate --kafka",(1380,362))
g.arrow([(660,603),(660,628),(28,628),(28,730),(38,730)],"fetch",(604,606))
# Kubernetes runs the pipeline, the API and the UI (k8s/base)
g.arrow([(40,1545),(10,1545),(10,362),(875,362),(875,516),(898,516)],"runs",(24,366),dash=True)
g.arrow([(800,362),(800,315)],dash=True)
g.arrow([(10,790),(38,790)],dash=True)
g.arrow([(1620,835),(1620,922)],"vectors",(1632,860))
# poison and refused texts; a value PostgreSQL refuses goes there from step 6 (rare, not drawn)
line([(1520,835),(1520,872),(198,872),(198,835)])
g.arrow([(540,872),(540,922)])
g.d.text((214,846),"poison",font=_f(18),fill=(75,85,99))
g.d.text((1204,846),"refused, or retries exhausted",font=_f(18),fill=(75,85,99))
# Redis: the dedup window and the stats snapshots
g.arrow([(680,835),(680,852),(738,852),(738,1466)],"event ids",(750,846))
line([(280,1077),(280,1130),(738,1130)])
g.d.text((400,1133),"stats snapshots",font=_f(18),fill=(75,85,99))
# upsert, dead letters and commits report counts and lag
for x in (1620,918,540): line([(x,1077),(x,1104)])
g.arrow([(1622,1104),(140,1104),(140,1079)],"counts, lag",(152,1108))
# one API call per box of the query path
g.arrow([(1098,603),(1098,1186),(198,1186),(198,1214)],"queries",(1110,1160))
g.arrow([(558,1186),(558,1214)]); g.arrow([(918,1186),(918,1214)])
g.arrow([(1098,1186),(1620,1186),(1620,1214)])
# the query path reads the store
for x in (198,558,918,1620): line([(x,1369),(x,1400)])
line([(196,1400),(1622,1400)])
g.arrow([(1450,1400),(1450,1466)],"read",(1462,1406))
g.arrow([(1000,1400),(1000,1466)],"when DATABASE_URL is unset",(1012,1406),dash=True)
g.arrow([(1760,1040),(1790,1040),(1790,1545),(1762,1545)],"rows, HNSW",(1672,1410))
g.key([('gray','Entry points, nginx, UI page, metrics and Kubernetes'),('blue','Web app and the query path'),('purp','Kafka topics (double outline) and the offset commit'),
       ('teal','Pipeline steps in plain code'),('amber','Steps that call a model'),('green','Stores'),('red','Redis'),('band','A layer')],
      [('solid','A call or data, in the direction of the arrow'),('dash','Kubernetes runs it, or the store used when no database is set')])
g.save(sys.argv[1])
