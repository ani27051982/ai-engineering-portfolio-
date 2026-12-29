# Draws the architecture diagram PNG for the customer support agents project,
# web UI band included.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
# projects/agentic/customer-support-agents: multi-agent customer support with its web UI band on top.
g=D(1800,1830,"Customer Support Agents","TypeScript • Node 22 • Fastify • own orchestrator with checkpoints • PostgreSQL + pgvector • Redis • Kafka • React UI")

def box(x0,y0,x1,y1,name,lines,k='gray',w=3,step=None,topic=False):
    for l in lines: assert g.d.textlength(l,font=_f(19))<=x1-x0-30,(name,l)
    assert g.d.textlength(name,font=_f(23,True))<=x1-x0-(70 if step else 30),name
    g.box(x0,y0,x1,y1,name,lines,k,w=w,step=step)
    if topic: g.d.rounded_rectangle((x0+6,y0+6,x1-6,y1-6),radius=12,outline=(124,58,237),width=1)

X=[(40,356),(400,716),(760,1076),(1120,1436),(1480,1760)]
def row(y0,y1,specs):
    for (x0,x1),sp in zip(X,specs):
        if sp: box(x0,y0,x1,y1,*sp[:3],**(sp[3] if len(sp)>3 else {}))

# ---- web UI ------------------------------------------------------------------------------
g.band("Web UI (frontend/): React app served by unprivileged nginx; one origin, so the API needs no CORS",140,328,1)
Y0,Y1=172,313
box(40,Y0,620,Y1,"Kestrel Support UI",["React 19, Vite, TanStack Query: customer chat","(streamed reply, acting agent), console with","trace, approval queue, handoffs, metrics"],'blue',w=4)
box(680,Y0,1180,Y1,"nginx (UI container)",["serves the build with SPA fallback and","security headers; proxies /api/ to the","API (API_UPSTREAM), SSE unbuffered"],'gray')
box(1240,Y0,1760,Y1,"Console key",["X-Console-Key from CONSOLE_API_KEYS,","kept in session storage only; the chat","itself needs no key"],'green')
g.arrow([(620,238),(678,238)],"/api",(626,206))

# ---- band 1: entry points ----------------------------------------------------------------
g.band("Entry points",372,592,0)
Y0,Y1=404,577
row(Y0,Y1,[
 ("CLI",["migrate, seed, chat,","eval --gate, worker,","verify-audit, resume"],'gray'),
 ("HTTP API (Fastify)",["POST /conversations,","POST .../messages (SSE),","GET/POST /approvals,","/healthz /readyz /metrics"],'gray',{'w':4}),
 ("support.message.",["received: key = conv id,","3 partitions, JSON","Schema v1"],'purp',{'topic':True}),
 ("Worker",["group support-agents;","per-conversation order;","commit after DB write;","retry, then DLT"],'purp',{'w':4}),
 ("...received.dlt",["poison and exhausted","records; reason,","attempts, source offset"],'purp',{'topic':True}),
])
g.arrow([(X[1][1],490),(X[2][0]-2,490)])
g.arrow([(X[2][1],490),(X[3][0]-2,490)])
g.arrow([(X[3][1],490),(X[4][0]-2,490)])

# ---- band 2: orchestrator ----------------------------------------------------------------
g.band("Orchestrator",640,840,1)
Y0,Y1=672,825
row(Y0,Y1,[
 ("State machine",["route, specialist and","tools, handoff, respond;","budgets per turn"],'blue',{'w':4,'step':1}),
 ("Checkpoints",["Postgres after every","node; a crashed turn","resumes, acts once"],'blue',{'step':2}),
 ("Supervisor",["intent, language,","sentiment; routes or","asks to clarify"],'blue',{'step':3}),
 ("Tool allowlists",["each agent sees only","its tools; zod schemas","sent as JSON Schema"],'blue'),
 ("Live events",["Redis pub/sub: typing,","tool calls, tokens;","SSE on any replica"],'blue'),
])
g.arrow([(X[0][1],748),(X[1][0]-2,748)])

# ---- band 3: agents ----------------------------------------------------------------------
g.band("Specialist agents",888,1088,0)
Y0,Y1=920,1073
row(Y0,Y1,[
 ("Orders",["lookup_customer,","get_order,","track_shipment"],'amber',{'step':4}),
 ("Returns",["list_returns,","create_return,","issue_refund"],'amber',{'step':4}),
 ("Technical (RAG)",["search_help_center:","BM25/tsvector + vectors,","RRF over 41 articles"],'amber',{'step':4}),
 ("Billing",["duplicate charges, price","adjustment, issue_refund,","apply_store_credit"],'amber',{'step':4}),
 ("Handoff",["escalate_to_human;","writes a summary for","the support team"],'amber',{'step':5}),
])

# ---- band 4: safety layer and stores -----------------------------------------------------
g.band("Safety layer and stores",1140,1340,1)
Y0,Y1=1172,1325
row(Y0,Y1,[
 ("Hash-chained audit",["every action, decision","and approval; sha256","chain, append-only"],'red'),
 ("Postgres + pgvector",["conversations, actions,","approvals, outbox, store","tables; pays under a lock"],'green',{'w':4}),
 ("Approval queue",["above the tier cap; one","pending per conversation;","a person decides in UI"],'red',{'step':7}),
 ("Policy checker",["identity gate, refund caps","by tier, return window,","fraud flag, order history"],'red',{'w':4,'step':6}),
 ("Redis (DB 15)",["prefix support:","locks, rate limits,","live events, typing"],'red'),
])
g.arrow([(X[3][0],1248),(X[2][1]+2,1248)])
# the audit log is a table in Postgres
g.arrow([(X[0][1],1248),(X[1][0]-2,1248)])

# ---- band 5: models, data and outputs ----------------------------------------------------
g.band("Models, evaluation and outputs",1392,1580,0)
Y0,Y1=1424,1565
row(Y0,Y1,[
 ("Evaluation",["44 scripted scenarios,","simulated customer,","reckless stand-in; gate"],'gray'),
 ("Untrusted input",["customer text and tool","output wrapped as data;","injections flagged"],'amber'),
 ("Model adapters",["OpenAI tools, Anthropic","tool_use over fetch;","stand-in labelled as such"],'purp'),
 ("Output validation",["zod on every answer;","one retry, then a","handoff"],'purp'),
 ("Output topics",["support.action.executed,","support.conversation.","resolved (key conv id)"],'purp',{'topic':True}),
])
g.arrow([(X[1][1],1495),(X[2][0]-2,1495)])
g.arrow([(X[2][1],1495),(X[3][0]-2,1495)])

g.foot(1600,"UI: React over HTTPS /api  •  1 state machine  •  2 checkpoints  •  3 supervisor  •  4-5 agents  •  6 policy  •  7 human approval",
       "The API runs a turn itself (sync) or the worker does (kafka); agents call the model adapters (line under the agents); tool output is untrusted data; PII masked in logs",
       "Measured here, stand-in, 44 scenarios: 44 passed, correct actions 100%, 0 policy violations executed",
       "The safety layer stopped all 8 violations the reckless stand-in attempted; injection resistance 5 of 5. 223 offline, 65 integration, 38 UI tests.")
# ---- lines between the bands, drawn after every band so no band covers them ---------------
g.arrow([(880,313),(880,340),(520,340),(520,402)],"HTTPS /api",(892,318))
g.arrow([(1500,313),(1500,364),(620,364),(620,402)],"X-Console-Key header on console calls",(1130,340))
g.arrow([(185,577),(185,670)],"chat, resume",(62,598))
g.arrow([(560,577),(560,602),(235,602),(235,670)],"sync mode",(572,580))
g.arrow([(1278,577),(1278,628),(295,628),(295,670)],"kafka mode",(1166,604))
# one line for the turn: the state machine runs the agent the supervisor chose, with that agent's own tools
g.d.line([(250,860),(1620,860)],fill=(120,130,145),width=4)
g.arrow([(250,825),(250,918)],"run",(262,834))
g.arrow([(558,858),(558,918)])
g.arrow([(918,825),(918,918)],"route",(930,834))
g.arrow([(1278,825),(1278,918)],"its tools only",(1290,834))
g.arrow([(1620,858),(1620,918)])
# every agent calls the model
for x in (198,558,918,1200,1620): g.d.line([(x,1073),(x,1100)],fill=(120,130,145),width=4)
g.d.line([(196,1100),(1622,1100)],fill=(120,130,145),width=4)
g.arrow([(738,1100),(738,1382),(800,1382),(800,1422)],"model calls",(750,1106))
g.arrow([(1330,1073),(1330,1170)],"proposed action",(1180,1112))
g.arrow([(430,825),(430,840),(378,840),(378,1126),(450,1126),(450,1170)])
g.arrow([(1500,825),(1500,840),(1458,840),(1458,1126),(1520,1126),(1520,1170)])
g.arrow([(1180,1325),(1180,1352),(198,1352),(198,1327)],"every decision and approval",(925,1357))
g.d.line([(918,1325),(918,1352)],fill=(120,130,145),width=4)
g.arrow([(1400,1325),(1400,1360),(1620,1360),(1620,1422)],"executed",(1440,1366))
g.arrow([(40,1495),(10,1495),(10,748),(38,748)],"runs the scenarios",(24,1364))
g.key([('gray','Entry points, nginx and the evaluation'),('blue','Web app and the orchestrator that runs a turn'),('amber','Agents, and the untrusted text they read'),
       ('red','Safety checks, audit log and Redis'),('green','Console key, and the database'),('purp','Kafka topics (double outline) and worker; model adapters and output check'),('band','A layer')],
      [('solid','A call, a hand-over or data, in the direction of the arrow')])
g.save(sys.argv[1])
