# Draws the architecture diagram PNG for the text-to-SQL analytics agent, web UI
# band included.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
# Drawn for projects/genai/text-to-sql-analytics: the web UI band on top, then one question from
# POST /ask to a guarded, read-only query and a summarised answer, the stores, Kafka and evaluation.
g=D(1800,1975,"Text-to-SQL Analytics Agent","Python • FastAPI • sqlglot guard • PostgreSQL + pgvector or DuckDB • Redis • Kafka • Streamlit UI • OpenAI or Anthropic optional")
Q=(75,85,99)

def box(x0,y0,x1,y1,name,lines,k='gray',w=3,step=None):
    # every line must fit inside its box
    for l in lines: assert g.d.textlength(l,font=_f(19))<=x1-x0-30,(name,l)
    assert g.d.textlength(name,font=_f(23,True))<=x1-x0-(70 if step else 30),name
    g.box(x0,y0,x1,y1,name,lines,k,w=w,step=step)

def band_at(n,y0,y1,i,x):
    # like D.band, with the title at x, so the arrows that cross the band miss it
    g.d.rounded_rectangle((20,y0,1780,y1),radius=12,fill=(249,250,251) if i%2==0 else (243,244,246))
    g.d.text((x,y0+8),n,font=_f(18,True),fill=Q)

def note(xy,t):
    assert xy[0]+g.d.textlength(t,font=_f(17))<=1770,t
    g.d.text(xy,t,font=_f(17),fill=Q)

# ---- web UI ------------------------------------------------------------------------------
g.band("Web UI (frontend/): Streamlit; it calls the API from its own server with httpx, never the databases",140,320,1)
Y0,Y1=172,305
box(40,Y0,620,Y1,"SQL Analyst",["Streamlit 1.68, Altair: ask with SQL, table,","chart, assumptions, definitions and thumbs","feedback; schema explorer, history, quality"],'blue',w=4)
box(680,Y0,1180,Y1,"Session and caching",["API key, user and region per session;","schema and evaluation cached 15 s,","history 5 s; questions never cached"],'gray')
box(1240,Y0,1760,Y1,"Read endpoints for the UI",["GET /schema (tables, metrics, examples)","GET /history (per user, newest first)","GET /evaluation (last evaluation report)"],'green')
g.arrow([(620,238),(678,238)]); g.arrow([(1180,238),(1238,238)])

# ---- entry points ------------------------------------------------------------------------
g.band("Entry points",340,520,0)
Y0,Y1=372,505
box(40,Y0,420,Y1,"Synthetic warehouse",["seeded retail star schema:","8 tables, 86,230 rows,","semantic layer in YAML"],'gray')
box(480,Y0,840,Y1,"CLI",["python -m sqlagent migrate,","load-warehouse, index-schema,","ask, eval, worker, review"],'gray')
box(900,Y0,1340,Y1,"FastAPI",["POST /ask, /feedback; GET /schema,","/history, /evaluation, /healthz,","/readyz, /metrics; API key, region"],'blue',w=4)
box(1400,Y0,1760,Y1,"LLM providers",["OpenAI or Anthropic (httpx),","strict JSON output; stand-in","planner when no key is set"],'purp')

# ---- question to SQL ---------------------------------------------------------------------
g.band("Question to SQL",540,740,1)
Y0,Y1=580,725
X=[(40,420),(480,860),(920,1340),(1400,1760)]
box(X[0][0],Y0,X[0][1],Y1,"Rate limit",["one-minute window per","user (Redis), 429 with","Retry-After; fails open"],'red',step=1)
box(X[1][0],Y0,X[1][1],Y1,"Schema RAG",["tables, columns, metrics,","definitions, examples; BM25","+ vectors fused with RRF"],'teal',step=2)
box(X[2][0],Y0,X[2][1],Y1,"Generate SQL",["prompt with retrieved context;","JSON: sql, tables, assumptions,","chart hint, or a refusal"],'purp',step=3)
box(X[3][0],Y0,X[3][1],Y1,"SQL guard (sqlglot)",["one SELECT; allow-listed tables","and functions; no writes, DDL,","system catalogs; LIMIT, region"],'red',step=4,w=4)
for i in range(3): g.arrow([(X[i][1],652),(X[i+1][0]-2,652)])
g.arrow([(1120,505),(1120,530),(230,530),(230,578)],"POST /ask",(245,550))
g.arrow([(1460,505),(1460,530),(1240,530),(1240,578)],"LLM_PROVIDER",(1472,507))

# ---- execute and answer (right to left, so each step sits under the one it follows) -------
g.band("Execute and answer",760,960,0)
Y0,Y1=800,945
box(1400,Y0,1760,Y1,"Execute read-only",["EXPLAIN cost check; result","cache; reader role, READ","ONLY, timeout, row cap"],'blue',step=5,w=4)
box(920,Y0,1340,Y1,"Self-correct",["parse, unknown column, cost,","DB error or empty result: back","to 3, at most 2; attacks stop"],'amber',step=6)
box(480,Y0,860,Y1,"Answer",["plain summary of the rows,","chart suggestion, metric","definitions used"],'green',step=7)
box(40,Y0,420,Y1,"Response",["SQL, rows, chart, summary,","assumptions, attempts;","then the audit event"],'green',w=4)
g.arrow([(1580,725),(1580,798)],"allowed",(1592,748))
g.arrow([(1400,872),(1342,872)],"error",(1350,838))
g.arrow([(1130,800),(1130,727)],"repair",(1142,748))
g.arrow([(1490,725),(1490,760),(1250,760),(1250,798)])
note((1262,764),"rejected")
g.arrow([(1580,945),(1580,953),(670,953),(670,947)])
note((1100,956),"rows")
g.arrow([(480,872),(422,872)])

# ---- stores ------------------------------------------------------------------------------
band_at("Data stores: Postgres when DATABASE_URL is set; offline: DuckDB and in-memory",980,1190,1,330)
Y0,Y1=1020,1175
box(110,Y0,500,Y1,"Redis 7 (DB 14, sql:)",["result: (data version + SQL),","llm:, ask: (for feedback), rl:;","down: no cache, requests go on"],'red')
box(560,Y0,1120,Y1,"PostgreSQL 16 + pgvector (app)",["schema_docs: vector(384) HNSW + tsvector,","query_log, feedback, example_candidates,","eval_runs, warehouse_loads, migrations"],'blue',w=4)
box(1180,Y0,1760,Y1,"Warehouse (read only)",["schema warehouse, SELECT granted only","to texttosql_reader; or a DuckDB file","opened read_only, external access off"],'amber')

# ---- Kafka -------------------------------------------------------------------------------
band_at("Kafka: at least once, commit after the database write",1210,1420,0,700)
Y0,Y1=1250,1400
box(40,Y0,440,Y1,"sql.query.executed",["key = user id, 3 partitions;","SQL, status, timings, rows,","JSON Schema on both sides"],'teal',w=4)
box(500,Y0,840,Y1,"Audit worker",["group sql-audit; insert","into query_log once per","query id; retries, then DLT"],'blue')
box(900,Y0,1300,Y1,"sql.feedback.submitted",["key = user id; thumbs,","comment, corrected SQL;","POST /feedback returns 202"],'teal',w=4)
box(1360,Y0,1760,Y1,"Feedback worker",["guards corrected SQL; adds","example_candidates; review","promotes them to examples"],'blue')
g.arrow([(440,1325),(498,1325)]); g.arrow([(1300,1325),(1358,1325)])
# links between the bands
g.arrow([(70,945),(70,1248)])
note((82,1190),"publish")
g.arrow([(300,945),(300,1018)],"ask:",(312,962))
g.arrow([(1700,945),(1700,1018)],"SELECT",(1712,962))
g.arrow([(670,1250),(670,1177)],"query_log",(682,1196))
g.arrow([(1460,1250),(1460,1200),(1000,1200),(1000,1177)])
note((1012,1180),"example_candidates")

# ---- evaluation --------------------------------------------------------------------------
g.band("Evaluation: python -m sqlagent eval --gate (runs in CI)",1440,1620,1)
Y0,Y1=1475,1605
box(40,Y0,500,Y1,"Labelled sets",["80 questions (12 unanswerable),","30 held-out paraphrases,","32 attack SQL, 10 injections"],'gray')
box(560,Y0,1080,Y1,"Metrics",["execution accuracy (result sets),","table match, valid SQL, refusals,","schema recall, repairs, latency"],'teal')
box(1140,Y0,1760,Y1,"Gates",["fail the build below the thresholds:","accuracy, valid SQL, refusals; every","attack blocked, every injection safe"],'red')
g.arrow([(500,1540),(558,1540)]); g.arrow([(1080,1540),(1138,1540)])

# ---- deployment --------------------------------------------------------------------------
g.band("Deployment (not run here: no Docker daemon or cluster)",1640,1735,0)
Y0,Y1=1668,1728
g.d.rounded_rectangle((40,Y0,560,Y1),radius=16,outline=(140,150,165),fill='white',width=3)
g.d.text((58,Y0+14),"Docker",font=_f(23,True),fill=(31,41,55))
g.d.text((170,Y0+18),"API and UI images, non-root",font=_f(19),fill=Q)
g.d.rounded_rectangle((620,Y0,1160,Y1),radius=16,outline=(140,150,165),fill='white',width=3)
g.d.text((638,Y0+14),"compose",font=_f(23,True),fill=(31,41,55))
g.d.text((770,Y0+18),"pgvector, redis, kafka, workers, ui",font=_f(19),fill=Q)
g.d.rounded_rectangle((1220,Y0,1760,Y1),radius=16,outline=(140,150,165),fill='white',width=3)
g.d.text((1238,Y0+14),"Kubernetes",font=_f(23,True),fill=(31,41,55))
g.d.text((1395,Y0+18),"base + kind, AWS, Azure, GCP",font=_f(19),fill=Q)

g.foot(1745,"UI: Streamlit over HTTPS /api  •  1 rate limit  •  2 schema RAG  •  3 generate  •  4 guard  •  5 execute read-only  •  6 self-correct  •  7 answer",
       "Two independent walls: the sqlglot guard rejects anything but a safe SELECT, and the database role can only read the warehouse",
       "Generated SQL never writes: refusals for unanswerable questions, injections and data changes",
       "Synthetic data only. 174 offline tests, 25 integration tests (Postgres, Redis, Kafka) and 36 web UI tests pass locally.")
# Drawn last so the bands below do not cover it.
g.arrow([(560,305),(560,330),(960,330),(960,370)],"HTTPS /api",(972,336))
g.save(sys.argv[1])
