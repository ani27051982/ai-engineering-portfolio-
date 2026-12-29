# Draws the architecture diagram PNG for the streaming RAG service, web UI band
# included.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
# Drawn from projects/go/streaming-rag-service/docs/diagram-spec.md, plus the web UI band on top.
g=D(1800,1856,"Streaming RAG Service","Go • net/http with Server-Sent Events • hybrid BM25 + vector retrieval • PostgreSQL + pgvector • Redis • Kafka • React UI • guarded, cited answers")

def box(x0,y0,x1,y1,name,lines,k='gray',w=3,step=None,topic=False):
    for l in lines: assert g.d.textlength(l,font=_f(19))<=x1-x0-30,(name,l)
    assert g.d.textlength(name,font=_f(23,True))<=x1-x0-(70 if step else 30),name
    g.box(x0,y0,x1,y1,name,lines,k,w=w,step=step)
    if topic: g.d.rounded_rectangle((x0+6,y0+6,x1-6,y1-6),radius=12,outline=(124,58,237),width=1)

X=[(40,356),(400,716),(760,1076),(1120,1436),(1480,1760)]
X4=[(40,420),(470,850),(900,1280),(1330,1760)]

# ---- web UI ------------------------------------------------------------------------------
g.band("Web UI (frontend/): React app served by unprivileged nginx; one origin, so the API needs no CORS",140,328,1)
Y0,Y1=172,313
box(40,Y0,620,Y1,"Knowledge Chat",["React 19, Vite, TanStack Query: chat with","streamed tokens and clickable citations,","documents, retrieval explorer, overview"],'blue',w=4)
box(680,Y0,1180,Y1,"nginx (UI container)",["serves the build with SPA fallback and","a strict CSP; proxies /api/v1/ to the API","(API_UPSTREAM) with buffering off"],'gray')
box(1240,Y0,1760,Y1,"Stream reader",["fetch + an incremental SSE parser","(EventSource cannot POST); Stop","aborts and cancels the model call"],'gray')
g.arrow([(620,238),(678,238)],"/api",(626,206))
g.arrow([(1180,238),(1238,238)],"SSE",(1192,206))

# ---- band 1: entry points ----------------------------------------------------------------
g.band("Entry points",384,604,0)
Y0,Y1=416,589
box(X4[0][0],Y0,X4[0][1],Y1,"HTTP API (net/http)",["X-API-Key selects the tenant;","/v1/documents, /v1/search,","/v1/ask, /v1/ask/stream (SSE),","/healthz, /readyz, /metrics"],'gray',w=4)
box(X4[1][0],Y0,X4[1][1],Y1,"Rate limiter",["token bucket per tenant:","one Lua script in Redis;","429 with Retry-After,","fails open"],'red')
box(X4[2][0],Y0,X4[2][1],Y1,"ragsvc CLI",["ingest, ask, eval,","migrate, topics,","serve, worker, healthcheck"],'gray')
box(X4[3][0],Y0,X4[3][1],Y1,"Evaluation",["51 labelled questions;","R@k, MRR, nDCG per config;","answers, refusals, citations","through the same pipeline"],'gray')
g.arrow([(X4[0][1],502),(X4[1][0]-2,502)])
g.arrow([(X4[2][1],502),(X4[3][0]-2,502)],"eval",(1286,470))

# ---- band 2: ingestion -------------------------------------------------------------------
g.band("Ingestion",676,892,1)
Y0,Y1=724,877
box(X[0][0],Y0,X[0][1],Y1,"Submit",["validate, SHA-256 hash;","same content: no-op;","kafka mode: 202"],'teal',step=1)
box(X[1][0],Y0,X[1][1],Y1,"document.submitted",["key = tenant/doc_id,","3 partitions, schema","v1, acks=all"],'purp',topic=True)
box(X[2][0],Y0,X[2][1],Y1,"Indexing worker",["group rag-indexer: index,","publish, then commit;","waits out outages"],'purp',w=4,step=2)
box(X[3][0],Y0,X[3][1],Y1,"IndexDocument",["heading-aware chunks","(180 tokens, overlap 30),","batched embeddings"],'teal',w=4,step=3)
box(X[4][0],Y0,X[4][1],Y1,"indexed and .dlt",["rag.document.indexed;","submitted.dlt: 1 part.,","28 days, error headers"],'purp',topic=True)
for i in range(3): g.arrow([(X[i][1],800),(X[i+1][0]-2,800)])

# ---- band 3: answer pipeline -------------------------------------------------------------
g.band("Answer pipeline",936,1144,0)
Y0,Y1=976,1129
box(X[0][0],Y0,X[0][1],Y1,"Semantic cache",["tenant + revision;","cosine >= 0.95 and the","same question: replay"],'blue',step=4)
box(X[1][0],Y0,X[1][1],Y1,"Query rewrite",["optional: glossary","stand-in or LLM;","retrieval query only"],'blue')
box(X[2][0],Y0,X[2][1],Y1,"Hybrid retrieval",["BM25 or ts_rank_cd +","vector, 40 each, RRF","(k 60), optional MMR"],'blue',w=4,step=5)
box(X[3][0],Y0,X[3][1],Y1,"Prompt",["sources in <source>","elements; budget 2000","tokens"],'blue')
box(X[4][0],Y0,X[4][1],Y1,"Generator",["extractive stand-in,","OpenAI or Anthropic;","plain HTTP + SSE"],'amber',w=4,step=6)
for i in range(4): g.arrow([(X[i][1],1052),(X[i+1][0]-2,1052)])
g.d.text((361,1022),"miss",font=_f(16),fill=(75,85,99))

# ---- band 4: guardrails ------------------------------------------------------------------
g.band("Guardrails",1176,1376,1)
Y0,Y1=1208,1361
box(X[0][0],Y0,X[0][1],Y1,"Injection scan",["8 patterns; quote or","drop untrusted sources","(INJECTION_POLICY)"],'red',step=7)
box(X[1][0],Y0,X[1][1],Y1,"Support gate",["idf-weighted coverage;","below 0.45: refuse,","before any model call"],'red',w=4,step=8)
box(X[2][0],Y0,X[2][1],Y1,"SSE stream",["retrieval, token...,","citations, done; error","event; disconnect cancels"],'gray',w=4)
box(X[3][0],Y0,X[3][1],Y1,"Citation gate",["holds each sentence","until complete; releases","it only with a valid [n]"],'red',w=4,step=9)
g.arrow([(X[0][1],1284),(X[1][0]-2,1284)])
g.arrow([(X[1][1],1284),(X[2][0]-2,1284)])
g.arrow([(X[3][0],1284),(X[2][1]+2,1284)])

# ---- band 5: stores and deployment -------------------------------------------------------
g.band("Stores and deployment",1412,1612,0)
Y0,Y1=1444,1597
box(X4[0][0],Y0,X4[0][1],Y1,"Kubernetes",["API (HPA 2 to 6), worker,","migrate init, PDBs;","kind, EKS, AKS, GKE"],'gray')
box(X4[1][0],Y0,X4[1][1],Y1,"Redis",["rag:cache:<tenant>:r<rev>","answer lists;","rag:rl:<tenant> buckets"],'red')
box(X4[2][0],Y0,X4[2][1],Y1,"In-memory store",["BM25 + exact cosine;","optional JSON snapshot;","tests, evaluation, demos"],'green')
box(X4[3][0],Y0,X4[3][1],Y1,"PostgreSQL + pgvector",["tenants, documents, chunks;","HNSW, tsvector and metadata","GIN; embedded migrations"],'green',w=4)
# the API's ask path enters at the semantic cache (left edge)

g.foot(1632,"UI: React over HTTPS /api  •  1 submit  •  2 worker  •  3 index  •  4 cache  •  5 retrieval  •  6 generator  •  7 scan  •  8 support  •  9 citations",
       "POST /v1/ask and /v1/ask/stream enter at the semantic cache (left edge); the support gate refuses before the model; the evaluation runs this pipeline",
       "Offline stand-ins, 35 documents: hybrid R@5 0.977, MRR@10 0.942 (0.977 and 0.891 on pgvector)",
       "40 of 43 answerable questions answered, 8 of 8 unanswerable refused, citation validity 1.000. 184 offline and 26 integration tests, 44 UI tests.")
# cross-band arrows, drawn after every band so no band covers them or their labels
g.arrow([(930,313),(930,364),(230,364),(230,414)],"HTTPS /api",(942,340))
# Kubernetes runs the UI, the API and the worker (k8s/base)
g.arrow([(40,1520),(10,1520),(10,338),(760,338),(760,315)],"runs",(24,342),dash=True)
g.arrow([(10,500),(38,500)],dash=True)
g.arrow([(10,660),(860,660),(860,722)],"runs",(560,636),dash=True)
g.arrow([(1000,724),(1000,702),(1620,702),(1620,722)],"publish, then commit",(1200,678))
g.arrow([(150,589),(150,722)],"documents",(162,632))
g.arrow([(1090,589),(1090,614),(320,614),(320,722)],"ingest",(1022,592))
# the evaluation asks every question through the same service, without the cache
g.arrow([(1545,589),(1545,632),(1098,632),(1098,938),(1000,938),(1000,974)],"every question, cache bypassed",(1240,608))
g.arrow([(198,877),(198,904),(1278,904),(1278,879)],"INGEST_MODE=sync",(500,908))
g.arrow([(1620,1129),(1620,1284),(1438,1284)],"tokens",(1632,1200))
g.arrow([(860,1129),(860,1160),(198,1160),(198,1206)],"top k sources",(420,1164))
g.arrow([(356,1104),(378,1104),(378,1390),(600,1390),(600,1442)],"LRANGE, LPUSH",(388,1396))
# every API replica shares the tenant's bucket
g.arrow([(738,589),(738,1442)],"token buckets",(750,1396))
g.arrow([(1040,1129),(1040,1160),(1098,1160),(1098,1442)],"keyword + vector",(1110,1396))
g.arrow([(1098,1390),(1500,1390),(1500,1442)])
g.arrow([(1400,877),(1400,904),(1458,904),(1458,1442)],"chunks, revision + 1",(1470,908))
g.arrow([(40,560),(28,560),(28,1052),(38,1052)])
g.key([('gray','Entry points, nginx, SSE, evaluation and Kubernetes'),('blue','Web app and the answer pipeline'),('teal','Ingestion steps'),('purp','Kafka topics (double outline) and worker'),
       ('red','Guardrails, rate limiter and Redis'),('amber','Model that writes the answer'),('green','Stores'),('band','A layer')],
      [('solid','A call or data, in the direction of the arrow'),('dash','Kubernetes runs it')])
g.save(sys.argv[1])
