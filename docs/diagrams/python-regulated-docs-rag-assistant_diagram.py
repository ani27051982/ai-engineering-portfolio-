# Draws the architecture diagram PNG for the regulated documents RAG assistant (Python).
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
g=D(1800,2130,"Regulated documents RAG assistant: hybrid search, citations, refusals, eval gate","Python • FastAPI • PostgreSQL + pgvector • Redis • Kafka • offline in memory • Streamlit • Docker • Kubernetes; LLM optional")
_f=__import__('dlib').f
g.band("Ingestion: python -m regrag ingest or POST /v1/ingest (add or replace the folder's versions, or upload one; the others stay)",140,330,0)
g.band("Data stores: in memory by default; Postgres is the system of record when DATABASE_URL is set; Redis fails open",350,590,1)
g.band("",610,1030,0); g.d.text((80,618),"Ask: POST /v1/ask {question, as_of}; search: POST /v1/search {query, k, mode, as_of}",font=_f(18,True),fill=(75,85,99))
g.band("",1050,1290,1); g.d.text((80,1058),"Audit and events: the audit row and its event commit together; Kafka only moves what Postgres already holds",font=_f(18,True),fill=(75,85,99))
g.band("Evaluation: python -m regrag eval run / eval gate (CI: the good configuration passes, the degraded one fails)",1310,1490,0)
g.band("Web UI: Streamlit (frontend/, a separate image; talks to the API over HTTP only)",1510,1690,1)
g.band("Deployment (images built and smoke tested; the compose stack and a cluster were not run). No login: cloud overlays admit allow-listed addresses",1755,1870,0)

# ingestion
Y0,Y1=172,315
g.box(40,Y0,330,Y1,"Policy Markdown",["front matter: doc_id,","version, effective_date,","supersedes; § numbers"],'gray',step=1)
g.box(390,Y0,700,Y1,"Parse and version",["8 documents, 9 files;","v1.0 superseded by","v2.0 on 2025-01-15"],'blue',step=2)
g.box(760,Y0,1070,Y1,"Section chunker",["max 160 words, 1","sentence overlap, never","across sections"],'blue',step=3)
g.box(1130,Y0,1400,Y1,"Embed",["stand-in: FNV-1a","hashing, 384 dims;","or OpenAI / Voyage"],'purp',step=4)
g.box(1460,Y0,1760,Y1,"Store",["one transaction under","an advisory lock; event","in the outbox"],'amber',w=4)
g.arrow([(330,243),(388,243)]); g.arrow([(700,243),(758,243)]); g.arrow([(1070,243),(1128,243)]); g.arrow([(1400,243),(1458,243)])

# data stores
Y0,Y1=382,575
g.box(40,Y0,500,Y1,"Redis 7 (REDIS_URL)",["answer cache: corpus version","+ sha256(question, date, mode, settings)","query embedding cache","rate limit per key or address","down: no cache, no limit, still ready"],'red')
g.box(1460,Y0,1760,Y1,"In memory (default)",["offline, no services;","own BM25 + numpy","cosine; same API"],'amber')
g.box(560,Y0,1400,Y1,"PostgreSQL 16 + pgvector: system of record",["documents (body kept), chunks: vector(384) HNSW cosine","terms tsvector GIN ('simple' config over the project's own tokens)","audit_log, outbox, processed_events, document_stats, refusal_stats","corpus_state.updated_at: replicas reload within 2 s of a change","numbered SQL migrations, advisory lock; psycopg pool"],'blue',w=4)
g.arrow([(1500,315),(1500,340),(1300,340),(1300,380)],"DATABASE_URL set",(1316,352))
g.arrow([(1738,315),(1738,380)],"DATABASE_URL unset",(1522,352),dash=True)

# ask
g.box(40,660,330,790,"Question",["as_of picks the","versions in force"],'gray')
g.box(390,640,760,770,"Guard",["personal data: refuse,","never echo; legal advice,","customer decisions, scope"],'red',step=5)
g.d.text((395,782),"refusals: PII_DETECTED, OUT_OF_SCOPE,",font=_f(17),fill=(75,85,99))
g.d.text((395,804),"REQUIRES_PROFESSIONAL_ADVICE",font=_f(17),fill=(75,85,99))
g.box(820,640,1180,725,"BM25 (own)",["k1 1.2, b 0.75; or ts_rank_cd in SQL"],'blue',step=6)
g.box(820,745,1180,830,"Dense (cosine)",["numpy, or pgvector HNSW in SQL"],'teal',step=6)
g.box(1240,670,1460,800,"Fuse (RRF)",["1 / (60 + rank),","top 50 of each,","ties by chunk id"],'blue',w=4,step=7)
g.box(1500,670,1760,800,"Evidence gate",["best support of","top 3 below 0.5:","NO_EVIDENCE"],'red',step=8)
g.arrow([(330,725),(388,725)])
g.arrow([(60,577),(60,658)],"rate limit, cached answers",(76,589),both=True)
g.arrow([(1000,575),(1000,638)],"chunks, or rankings in SQL",(1016,592))
g.arrow([(760,683),(818,683)]); g.arrow([(760,750),(790,750),(790,787),(818,787)])
g.arrow([(1180,683),(1210,683),(1210,725),(1238,725)]); g.arrow([(1180,787),(1210,787),(1210,745),(1238,745)])
g.arrow([(1460,735),(1498,735)])
Y0,Y1=910,1015
g.box(40,Y0,520,Y1,"Generate",["extractive stand-in, or a model with a cite","or refuse prompt and a JSON schema"],'purp',step=9)
g.box(580,Y0,1100,Y1,"Citation check",["keeps sentences and markers with word overlap","at least 0.6; the rest never leaves the service"],'red',step=10)
g.box(1160,Y0,1760,Y1,"Response",["answer with [doc_id §section], citations with quotes,","or refused + reason (UNSUPPORTED_ANSWER if none left)"],'green',w=4)
g.arrow([(1630,800),(1630,860),(280,860),(280,908)],"passes: the top chunks",(1380,830))
g.arrow([(520,962),(578,962)]); g.arrow([(1100,962),(1158,962)])

# audit and events
Y0,Y1=1085,1225
g.box(40,Y0,400,Y1,"Audit + outbox",["one transaction: question","(PII redacted), chunk ids,","answer, reason, event row"],'amber',w=4)
g.box(460,Y0,820,Y1,"Outbox relay",["idempotent producer,","acks=all; marks rows","published after delivery"],'gray')
g.box(880,Y0,1240,Y1,"regrag-py.answers.v1",["3 partitions, key =","request_id; JSON Schema","checked on both sides"],'teal',w=4)
g.box(1300,Y0,1760,Y1,"Stats consumer",["commit after the DB write; event_id","dedupe; waits out a DB outage; bad","records to regrag-py.answers.v1.dlt"],'blue',w=4)
g.arrow([(1460,1015),(1460,1040),(60,1040),(60,1083)],"every answer or refusal",(1216,1019))
g.arrow([(1700,1085),(1700,1064),(1790,1064),(1790,600),(1320,600),(1320,577)],"answer and refusal counts",(1450,1047))
g.arrow([(400,1155),(458,1155)]); g.arrow([(820,1155),(878,1155)]); g.arrow([(1240,1155),(1298,1155)],"poll",(1250,1122))
g.d.text((40,1240),"regrag-py.corpus.v1 (key = doc_id) records each indexed or uploaded document version  •  without Kafka the stats apply in process",font=_f(17),fill=(75,85,99))
g.d.text((40,1264),"document_stats and refusal_stats feed GET /v1/stats; GET /v1/audit/{request_id} replays any answer",font=_f(17),fill=(75,85,99))

# evaluation
Y0,Y1=1342,1478
g.box(40,Y0,400,Y1,"Golden set",["79 questions: 62 with","relevant chunk ids and","key facts, 17 refusals"],'gray')
g.box(460,Y0,860,Y1,"Eval runner",["bm25, dense and hybrid;","then ask every question","(memory or Postgres)"],'teal')
g.box(920,Y0,1300,Y1,"Metrics",["recall@1/3/5/10, MRR, nDCG,","citation precision, refusals,","hallucination, key facts"],'blue')
g.box(1360,Y0,1760,Y1,"Gate vs baseline",["recall@5, key facts -0.02;","hallucination, false refusals","+0.02; refusal recall no drop"],'red',w=4)
g.arrow([(400,1410),(458,1410)]); g.arrow([(860,1410),(918,1410)]); g.arrow([(1300,1410),(1358,1410)])

# the API and the eval runner both go through the ask steps; one line up the left margin
g.arrow([(1560,1542),(1560,1504),(10,1504),(10,725),(38,725)],"the eval runner and the API both run the ask steps 5 to 10",(676,1482))
g.d.line([(660,1478),(660,1504)],fill=(120,130,145),width=4)

# web UI
Y0,Y1=1542,1678
g.box(40,Y0,330,Y1,"Browser",["Ask, Search,","Evaluation,","Documents"],'gray')
g.box(390,Y0,860,Y1,"Streamlit, port 8501",["citation chips open the cited","section; refusals with reason;","BM25 vs dense vs fused ranks"],'teal',w=4)
g.box(920,Y0,1300,Y1,"API client (httpx)",["API_BASE_URL, optional","X-API-Key: audit, eval;","tests mock it (respx)"],'gray')
g.box(1360,Y0,1760,Y1,"FastAPI (regrag.api)",["/v1/ask, /v1/search,","/v1/eval/run, /metrics,","/healthz, /readyz"],'green')
g.arrow([(330,1610),(388,1610)]); g.arrow([(860,1610),(918,1610)]); g.arrow([(1300,1610),(1358,1610)])

# deployment: compose and Kubernetes both start the containers, joined by one line below the web UI
Y0,Y1=1787,1860
g.box(40,Y0,560,Y1,"compose",[],'gray')
g.d.text((182,Y0+18),"pgvector, redis, kafka, relay, stats, ui",font=_f(19),fill=(75,85,99))
g.box(660,Y0,1160,Y1,"Docker",[],'gray')
g.d.text((780,Y0+18),"multi-stage, non-root, HEALTHCHECK",font=_f(19),fill=(75,85,99))
g.box(1280,Y0,1760,Y1,"Kubernetes",[],'gray')
g.d.text((1458,Y0+18),"base + local, aws, azure, gcp",font=_f(19),fill=(75,85,99))
g.arrow([(660,1824),(562,1824)],"images",(588,1797)); g.arrow([(1160,1824),(1278,1824)],"images",(1186,1797))
g.arrow([(40,1824),(10,1824),(10,1728),(620,1728),(620,1680)]); g.arrow([(1560,1787),(1560,1680)])
g.d.line([(618,1728),(1560,1728)],fill=(120,130,145),width=4)
g.arrow([(1560,1728),(1790,1728),(1790,1155),(1762,1155)])
g.d.text((636,1701),"compose and Kubernetes each run the UI, the API and two workers (outbox relay, stats consumer)",font=_f(18),fill=(75,85,99))

g.foot(1885,"1 Markdown  •  2 versions  •  3 chunk  •  4 embed and store  •  5 guard  •  6 keyword and vector search  •  7 fuse  •  8 evidence gate  •  9 generate  •  10 check citations",
       "Every answer sentence cites [doc_id §section] of a retrieved chunk or is removed  •  Postgres, Redis and Kafka are off by default (in memory, no cache)",
       "Answers come from the version in force on as_of, with citations, or a refusal with a reason code",
       "Synthetic policies of a fictional firm; runs offline with no API key or server. 288 offline tests (282 unit, 6 regression); 25 integration tests (Postgres 19, Redis 3, Kafka 3) pass locally; 23 web UI tests.")
g.key([('gray','inputs, API client, outbox relay, deployment'),('blue','parse and chunk, keyword search, fusion, metrics, consumer, Postgres'),
       ('purp','embedding, generation'),('amber','store step, in-memory store, audit rows'),('red','guards, checks and gates; Redis'),
       ('teal','vector search, topic, eval runner, UI'),('green','response, API'),('band','one layer')],
      [('solid','call or data (from deployment: what it builds or runs), in the arrow\'s direction'),('both','read and write'),('dash','only when DATABASE_URL is unset')])
g.save(sys.argv[1])
