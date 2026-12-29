# Draws the architecture diagram PNG for the LLM guardrail proxy: console,
# guardrails and audit path.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
# Architecture of projects/rust/llm-guardrail-proxy: the Guard Console on top, then the
# request path left to right through the input guardrails, the upstream call and the
# output guardrails, and the audit path through Kafka into PostgreSQL at the bottom.
g=D(1800,1930,"LLM Guardrail Proxy","Rust • axum + tokio • OpenAI and Anthropic APIs • PII tokenisation • injection scorer • streaming output scan • Redis • Kafka • PostgreSQL • React UI")

def box(x0,y0,x1,y1,name,lines,k='gray',w=3,topic=False):
    for l in lines: assert g.d.textlength(l,font=_f(19))<=x1-x0-30,(name,l)
    assert g.d.textlength(name,font=_f(23,True))<=x1-x0-30,name
    assert 52+26*(len(lines)-1)+24<=y1-y0,(name,'too many lines')
    g.box(x0,y0,x1,y1,name,lines,k,w=w)
    if topic: g.d.rounded_rectangle((x0+6,y0+6,x1-6,y1-6),radius=12,outline=(124,58,237),width=1)

X=[(40,356),(400,716),(760,1076),(1120,1436),(1480,1760)]
X4=[(40,420),(470,850),(900,1280),(1330,1760)]

# ---- web UI ------------------------------------------------------------------------------
g.band("Web UI (frontend/): Guard Console, React build served by unprivileged nginx; one origin, so no CORS",140,328,1)
Y0,Y1=172,313
box(40,Y0,620,Y1,"Guard Console",["React 19, Vite, TanStack Query: dashboard,","policy playground (dry run), decision log","with filters, budgets, policies"],'blue',w=4)
box(680,Y0,1180,Y1,"nginx (UI container)",["serves the build with SPA fallback and","a strict CSP; proxies /api/ to the proxy","(API_UPSTREAM) with buffering off"],'gray')
box(1240,Y0,1760,Y1,"Admin key",["Authorization: Bearer, kept in the","tab's sessionStorage only; the console","reads /admin/* and never sees prompts"],'gray')
g.arrow([(620,238),(678,238)],"/api",(626,206))

# ---- band 1: clients and entry -----------------------------------------------------------
g.band("Clients and entry points",384,604,0)
Y0,Y1=416,589
box(X4[0][0],Y0,X4[0][1],Y1,"Client apps",["OpenAI or Anthropic SDKs,","base URL pointed at the","proxy; tenant API key"],'gray')
box(X4[1][0],Y0,X4[1][1],Y1,"HTTP API (axum 0.8)",["/v1/chat/completions (SSE),","/v1/messages; /admin/*;","/healthz, /readyz, /metrics"],'gray',w=4)
box(X4[2][0],Y0,X4[2][1],Y1,"Auth, rate, budget",["key SHA-256 to tenant;","token bucket and day/month","budgets in Redis (Lua),","in process if Redis is down"],'red')
box(X4[3][0],Y0,X4[3][1],Y1,"Policy store",["examples/policies.yaml,","validated as a whole; reload","on SIGHUP or file change,","bad file keeps the old one"],'teal')
g.arrow([(X4[0][1],502),(X4[1][0]-2,502)])
g.arrow([(X4[1][1],502),(X4[2][0]-2,502)])

# ---- band 2: input guardrails ------------------------------------------------------------
g.band("Input guardrails (before any provider call)",660,880,1)
Y0,Y1=692,866
box(X[0][0],Y0,X[0][1],Y1,"PII detectors",["email, phone, card (Luhn),","IBAN (mod 97), PAN,","Aadhaar (Verhoeff), SSN,","IP, secrets; normalised"],'blue',w=4)
box(X[1][0],Y0,X[1][1],Y1,"Tokenise",["values become [EMAIL_1];","vault per request, never","logged; card and secret","block by policy"],'blue',w=4)
box(X[2][0],Y0,X[2][1],Y1,"Injection scorer",["14 features, logistic","regression trained offline","on synthetic data; weights","in model/, block >= t"],'blue')
box(X[3][0],Y0,X[3][1],Y1,"Topics and size",["deny-lists: patterns plus","keyword hits; max input","tokens (estimator)"],'blue')
box(X[4][0],Y0,X[4][1],Y1,"Reserve budget",["input estimate plus","max_tokens, day and","month at once or 429"],'red')
for i in range(4): g.arrow([(X[i][1],778),(X[i+1][0]-2,778)])

# ---- band 3: upstream and output ---------------------------------------------------------
g.band("Upstream call and output guardrails (before any byte reaches the client)",926,1186,0)
Y0,Y1=958,1171
box(X[0][0],Y0,X[0][1],Y1,"Upstreams",["OpenAI, Anthropic, or the","labelled offline stand-in;","timeouts, retries with","backoff, circuit breaker,","fallback, same protocol"],'amber',w=4)
box(X[1][0],Y0,X[1][1],Y1,"SSE parser",["incremental frames for","both protocols; usage","from the last chunk"],'amber')
box(X[2][0],Y0,X[2][1],Y1,"Stream scanner",["sliding window; unfinished","values are held; masks or","ends the stream with a","refusal before release"],'red',w=4)
box(X[3][0],Y0,X[3][1],Y1,"Structured mode",["JSON Schema added to the","request; reply validated,","one repair call, else","withheld"],'red')
box(X[4][0],Y0,X[4][1],Y1,"Reply",["placeholders restored","(or not, per policy);","settle actual tokens;","x-guard-* headers"],'gray')
for i in range(4): g.arrow([(X[i][1],1062),(X[i+1][0]-2,1062)])

# ---- band 4: audit -----------------------------------------------------------------------
g.band("Audit path (prompt hashes only; raw prompts only with GUARD_LOG_PROMPTS)",1226,1446,1)
Y0,Y1=1258,1431
box(X[0][0],Y0,X[0][1],Y1,"Recorder",["bounded queue, background","task; never blocks the","request; memory ring for","the admin API"],'gray')
box(X[1][0],Y0,X[1][1],Y1,"guard.decisions",["key tenant, 3 partitions;","JSON Schema v1;","idempotent producer"],'purp',topic=True)
box(X[2][0],Y0,X[2][1],Y1,"Analytics consumer",["guard consume; insert","once by id, then commit;","waits while the DB is down"],'purp',w=4)
box(X[3][0],Y0,X[3][1],Y1,"guard.decisions.dlt",["poison (invalid) or","rejected by Postgres;","headers: reason, origin"],'purp',topic=True)
box(X[4][0],Y0,X[4][1],Y1,"Admin API",["policies, dry run,","decisions, stats, daily,","budgets, upstreams"],'gray',w=4)
for i in range(3): g.arrow([(X[i][1],1344),(X[i+1][0]-2,1344)])

# ---- band 5: stores ----------------------------------------------------------------------
g.band("Stores",1496,1684,0)
Y0,Y1=1528,1669
box(X4[3][0],Y0,X4[3][1],Y1,"Redis (DB 13)",["prefix guard:; rl:{tenant},","budget:{tenant}:d / :m","with expiry"],'red')
box(X4[1][0],Y0,X4[2][1],Y1,"PostgreSQL (guardproxy)",["decisions (one row per request, findings by kind, scores,","usage, cost, prompt_sha256); decision_daily aggregates;","numbered migrations under an advisory lock"],'green',w=4)
box(X4[0][0],Y0,X4[0][1],Y1,"Without services",["decisions in memory only,","limits in process: same","code paths, offline tests"],'green')

g.foot(1704,"UI: React over HTTPS /api  •  request path left to right: tokenise, score, call, scan, restore  •  every decision recorded once, keyed by tenant",
       "Without DATABASE_URL, REDIS_URL or Kafka the proxy keeps decisions in memory and limits in process; with Postgres but no Kafka it writes decisions directly.",
       "Measured here: eval gate pass (injection F1 0.898 at 0.5, AUC 0.93); added p50 0.95 ms chat, 0.92 ms messages, 1.89 ms stream",
       "Tests: 188 unit, 24 API, 4 on every detector, 8 CLI, 21 against Postgres, Redis and Kafka, 62 UI. Synthetic data only; numbers from guard eval and guard bench on a shared 4-CPU machine.")

# ---- cross-band arrows, drawn after every band so no band covers them or their labels ----
line=lambda p: g.d.line(p,fill=(120,130,145),width=4)
g.arrow([(880,313),(880,340),(600,340),(600,414)],"HTTPS /api",(892,318))
g.arrow([(1500,313),(1500,364),(740,364),(740,414)],"Authorization header on /admin calls",(1140,340))
g.arrow([(1230,589),(1230,614),(1545,614),(1545,591)],"policy",(1300,592))
g.arrow([(560,589),(560,630),(12,630),(12,778),(38,778)],"request",(300,608))
# the rate limit, the budget reservation and its settlement after the reply are Lua scripts in Redis
g.arrow([(1130,589),(1130,640),(1790,640),(1790,1600),(1762,1600)],"rate limit, budgets",(1570,616))
line([(1760,820),(1790,820)]); line([(1760,1100),(1790,1100)])
g.arrow([(1620,866),(1620,904),(12,904),(12,1062),(38,1062)],"redacted request",(1300,881))
g.arrow([(1620,1171),(1620,1206),(12,1206),(12,1344),(38,1344)],"decision",(1300,1184))
g.arrow([(198,1431),(198,1526)],"no services set: memory only",(210,1468),dash=True)
g.arrow([(918,1431),(918,1526)],"insert, upsert daily",(930,1468))
g.arrow([(1580,1431),(1580,1472),(1200,1472),(1200,1526)],"read",(1340,1450))
g.key([('gray','Client, entry points, reply, recorder and admin API'),('blue','Web app and the input guardrails'),('teal','Policy file'),('red','Limits, output guardrails and Redis'),
       ('amber','The provider call'),('purp','Kafka topics (double outline) and consumer'),('green','Where decisions are kept'),('band','A layer')],
      [('solid','A call or data, in the direction of the arrow'),('dash','Used instead when no database, Redis or Kafka is set')])

g.save(sys.argv[1])
