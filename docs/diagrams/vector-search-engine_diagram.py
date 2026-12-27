# Draws the architecture diagram PNG for the Rust vector search engine, web UI
# band included.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
# Drawn from projects/rust/vector-search-engine/docs/diagram-spec.md, plus the web UI band on top.
# Boxes within a band are ordered for short arrows; the bands follow the spec.
g=D(1800,1940,"Vector Search Engine","Rust • axum + tokio • own HNSW index • PostgreSQL + pgvector • Redis • Kafka • React UI • RAG answers with checked citations")

def box(x0,y0,x1,y1,name,lines,k='gray',w=3,topic=False):
    for l in lines: assert g.d.textlength(l,font=_f(19))<=x1-x0-30,(name,l)
    assert g.d.textlength(name,font=_f(23,True))<=x1-x0-30,name
    g.box(x0,y0,x1,y1,name,lines,k,w=w)
    if topic: g.d.rounded_rectangle((x0+6,y0+6,x1-6,y1-6),radius=12,outline=(124,58,237),width=1)

X=[(40,356),(400,716),(760,1076),(1120,1436),(1480,1760)]
X4=[(40,420),(470,850),(900,1280),(1330,1760)]

# ---- web UI ------------------------------------------------------------------------------
g.band("Web UI (frontend/): React app served by unprivileged nginx; one origin, so the API needs no CORS",140,328,1)
Y0,Y1=172,313
box(40,Y0,620,Y1,"Vector Console",["React 19, Vite, TanStack Query: overview,","collections, index stats and upserts,","search playground, ask with citations"],'blue',w=4)
box(680,Y0,1180,Y1,"nginx (UI container)",["serves the build with SPA fallback and","a strict CSP; proxies /api/ to the API","(API_UPSTREAM) with buffering off"],'gray')
box(1240,Y0,1760,Y1,"Not in the UI",["vse bench and vse eval are CLI","commands that write JSON; they have","no HTTP endpoint, so no screen"],'gray')
g.arrow([(620,238),(678,238)],"/api",(626,206))

# ---- band 1: clients and entry points ----------------------------------------------------
g.band("Clients and entry points",376,596,0)
Y0,Y1=408,581
box(X4[0][0],Y0,X4[0][1],Y1,"Auth and rate limit",["every /v1 request; keys kept","as SHA-256 digests; token","bucket per key in Redis (Lua),","local bucket if Redis is down"],'red')
box(X4[1][0],Y0,X4[1][1],Y1,"HTTP API (axum 0.8)",["/v1/collections CRUD,","documents, vectors, search,","ask, ask/stream (SSE);","/healthz, /readyz, /metrics"],'gray',w=4)
box(X4[2][0],Y0,X4[2][1],Y1,"CLI vse",["serve, migrate, ask, search,","eval, bench; ingest --via","direct or --via kafka"],'gray')
box(X4[3][0],Y0,X4[3][1],Y1,"Model adapters (reqwest)",["OpenAI embeddings and chat;","Anthropic messages; offline","stand-ins: hashing embedder,","extractive answerer"],'amber')
g.arrow([(X4[1][0],494),(X4[0][1]+2,494)])

# ---- band 2: engine ----------------------------------------------------------------------
g.band("Engine (one per replica)",668,868,1)
Y0,Y1=700,853
box(X[0][0],Y0,X[0][1],Y1,"Filtered search",["selectivity estimated","from a sample; wider ef,","cost-based exact scan"],'blue')
box(X[1][0],Y0,X[1][1],Y1,"HNSW index",["own code; M, ef_search;","cosine, dot, L2; RwLock","reads, tombstones, rebuild"],'blue',w=4)
box(X[2][0],Y0,X[2][1],Y1,"Write path",["per-collection lock;","chunk, hash, skip if","unchanged; store, then index"],'blue',w=4)
box(X[3][0],Y0,X[3][1],Y1,"Snapshots",["versioned binary, CRC32;","loaded if version matches,","else rebuilt from chunks"],'blue')
box(X[4][0],Y0,X[4][1],Y1,"Brute force",["exact top-k: ground","truth for recall tests,","eval and bench"],'gray')
g.arrow([(X[2][0],758),(X[1][1]+2,758)])
g.arrow([(X[1][0],776),(X[0][1]+2,776)])

# ---- band 3: stores and caches -----------------------------------------------------------
g.band("Stores and caches",940,1140,0)
Y0,Y1=972,1125
box(40,Y0,356,Y1,"Redis (DB 9)",["prefix vse:; search and","ask results, key has the","collection version; buckets"],'red')
box(760,Y0,1436,Y1,"PostgreSQL + pgvector",["collections, documents, chunks (vector column),","index_snapshots, schema_migrations; the version","is bumped inside the write transaction"],'green',w=4)
box(1480,Y0,1760,Y1,"In-memory store",["when DATABASE_URL is","unset; same Store trait,","same tests"],'green')

# ---- band 4: query and answer path -------------------------------------------------------
g.band("Query and answer path",1180,1452,1)
Y0,Y1=1226,1400
box(X[0][0],Y0,X[0][1],Y1,"Search",["embed text or take a","vector; k, filter, ef;","result cache"],'amber',w=4)
box(X[1][0],Y0,X[1][1],Y1,"Retrieve for ask",["top answer_k chunks;","numbered sources","[1]..[n]"],'amber')
box(X[2][0],Y0,X[2][1],Y1,"Generate",["extractive stand-in,","OpenAI or Anthropic;","prompt asks for [n]","after every sentence"],'amber',w=4)
box(X[3][0],Y0,X[3][1],Y1,"Citation check",["drops sentences with no","or invalid [n]; support:","idf-weighted question","terms; refuse below 0.5"],'red',w=4)
box(X[4][0],Y0,X[4][1],Y1,"SSE stream",["retrieval, then each","checked sentence,","then done"],'gray')
for i in range(1,4): g.arrow([(X[i][1],1340),(X[i+1][0]-2,1340)])

# ---- band 5: kafka -----------------------------------------------------------------------
g.band("Kafka",1496,1696,0)
Y0,Y1=1528,1681
box(X[0][0],Y0,X[0][1],Y1,"vse.vectors.upsert",["key collection/id,","3 partitions; JSON","Schema v1, text or vector"],'purp',topic=True)
box(X[1][0],Y0,X[1][1],Y1,"Ingest consumer",["group vse-ingest; commit","after the store write;","5 attempts with backoff"],'purp',w=4)
box(X[2][0],Y0,X[2][1],Y1,"Dead-letter topic",["vse.vectors.upsert.dlt,","1 partition; headers: reason,","error, attempts, offset"],'purp',topic=True)
box(X[3][0],Y0,X[3][1],Y1,"Change events",["vse.collection.changed,","key collection, 3 part.;","idempotent, acks=all"],'purp',topic=True)
box(X[4][0],Y0,X[4][1],Y1,"Replica sync",["group per instance; skips","own and old events;","reloads into HNSW"],'purp',w=4)
for i in (0,1,3): g.arrow([(X[i][1],1604),(X[i+1][0]-2,1604)])

g.foot(1716,"UI: React over HTTPS /api  •  store first (one transaction, version + 1), then index  •  snapshots saved every 60 s and at shutdown, loaded at start",
       "Each write batch publishes one change event; replica sync on the other replicas reloads those documents into HNSW. Generate and the write path call the adapters.",
       "50,000 vectors, dim 128, M 16, ef_construction 200: recall@10 0.976 at ef_search 64, p50 99 us (exact scan p50 1,078 us)",
       "Bundled corpus, offline stand-ins: recall@5 1.000; 35 of 40 answerable answered, 7 of 8 unanswerable refused. 134 offline, 22 integration and 43 UI tests.")

# ---- cross-band arrows, drawn after every band so no band covers them or their labels ----
g.arrow([(930,313),(930,344),(660,344),(660,406)],"HTTPS /api",(942,324))
# bench and eval are CLI commands; both take their ground truth from the exact search
g.arrow([(1160,408),(1160,352),(1500,352),(1500,315)],"bench, eval",(1172,357))
g.arrow([(1230,581),(1230,618),(1620,618),(1620,698)],"bench, eval: exact top-k",(1270,594))
g.arrow([(800,581),(800,698)],"writes",(812,620))
g.arrow([(960,581),(960,698)],"ingest --via direct",(972,594))
g.arrow([(1040,700),(1040,650),(1540,650),(1540,583)],"embed chunks",(1270,626))
g.arrow([(520,581),(520,618),(12,618),(12,1313),(38,1313)],"POST search",(24,1144))
g.arrow([(12,1313),(12,1426),(558,1426),(558,1402)],"POST ask, ask/stream",(60,1430))
g.arrow([(918,853),(918,970)],"one transaction, version + 1",(930,920))
g.arrow([(1280,853),(1280,970)],"save, load",(1292,920),both=True)
# the store is in memory when DATABASE_URL is unset; every write batch publishes one change event
g.arrow([(980,853),(980,912),(1620,912),(1620,970)],"without a database",(1470,888),dash=True)
g.arrow([(1040,853),(1040,884),(1458,884),(1458,1480),(1380,1480),(1380,1526)],"one event per batch",(1052,860))
g.arrow([(296,1226),(296,1127)],"cache lookup",(172,1144))
g.arrow([(336,1226),(336,1166),(558,1166),(558,855)],"k, ef, filter",(570,1040))
g.arrow([(558,1528),(558,1474),(738,1474),(738,812),(758,812)],"apply",(750,1150))
g.key([('gray','Entry points, nginx, SSE, and what only the CLI runs'),('blue','Web app and the index engine'),('amber','Query path and the model adapters'),('red','Checks that can refuse, and Redis'),
       ('green','Stores'),('purp','Kafka topics (double outline) and consumers'),('band','A layer')],
      [('solid','A call or data, in the direction of the arrow'),('both','Saved and loaded'),('dash','Used instead when DATABASE_URL is unset')])

g.save(sys.argv[1])
