# Draws the architecture diagram PNG for the customer support agents project,
# web UI band included.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
# projects/agentic/customer-support-agents: multi-agent customer support with its web UI band on top.
g=D(1800,1720,"Customer Support Agents","TypeScript • Node 22 • Fastify • own orchestrator with checkpoints • PostgreSQL + pgvector • Redis • Kafka • React UI")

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
g.band("Web UI (frontend/): React app served by unprivileged nginx; one origin, so the API needs no CORS",140,320,1)
Y0,Y1=172,305
box(40,Y0,620,Y1,"Kestrel Support UI",["React 19, Vite, TanStack Query: customer chat","(streamed reply, acting agent), console with","trace, approval queue, handoffs, metrics"],'blue',w=4)
box(680,Y0,1180,Y1,"nginx (UI container)",["serves the build with SPA fallback and","security headers; proxies /api/ to the","API (API_UPSTREAM), SSE unbuffered"],'gray')
box(1240,Y0,1760,Y1,"Console key",["X-Console-Key from CONSOLE_API_KEYS,","kept in session storage only; the chat","itself needs no key"],'green')
g.arrow([(620,238),(678,238)],"/api",(626,206))

# ---- band 1: entry points ----------------------------------------------------------------
g.band("Entry points",340,560,0)
Y0,Y1=372,545
row(Y0,Y1,[
 ("CLI",["migrate, seed, chat,","eval --gate, worker,","verify-audit, resume"],'gray'),
 ("HTTP API (Fastify)",["POST /conversations,","POST .../messages (SSE),","GET/POST /approvals,","/healthz /readyz /metrics"],'gray',{'w':4}),
 ("support.message.",["received: key = conv id,","3 partitions, JSON","Schema v1"],'purp',{'topic':True}),
 ("Worker",["group support-agents;","per-conversation order;","commit after DB write;","retry, then DLT"],'purp',{'w':4}),
 ("...received.dlt",["poison and exhausted","records; reason,","attempts, source offset"],'purp',{'topic':True}),
])
g.arrow([(X[1][1],430),(X[2][0]-2,430)])
g.arrow([(X[2][1],458),(X[3][0]-2,458)])
g.arrow([(X[3][1],458),(X[4][0]-2,458)])

# ---- band 2: orchestrator ----------------------------------------------------------------
g.band("Orchestrator",580,780,1)
Y0,Y1=612,765
row(Y0,Y1,[
 ("State machine",["route, specialist and","tools, handoff, respond;","budgets per turn"],'blue',{'w':4,'step':1}),
 ("Checkpoints",["Postgres after every","node; a crashed turn","resumes, acts once"],'blue',{'step':2}),
 ("Supervisor",["intent, language,","sentiment; routes or","asks to clarify"],'blue',{'step':3}),
 ("Tool allowlists",["each agent sees only","its tools; zod schemas","sent as JSON Schema"],'blue'),
 ("Live events",["Redis pub/sub: typing,","tool calls, tokens;","SSE on any replica"],'blue'),
])
g.arrow([(X[0][1],688),(X[1][0]-2,688)])
g.arrow([(560,545),(560,564),(290,564),(290,610)],"sync mode",(574,546))
g.arrow([(1278,545),(1278,574),(326,574),(326,610)],"kafka mode",(1110,552))

# ---- band 3: agents ----------------------------------------------------------------------
g.band("Specialist agents",800,1000,0)
Y0,Y1=832,985
row(Y0,Y1,[
 ("Orders",["lookup_customer,","get_order,","track_shipment"],'amber',{'step':4}),
 ("Returns",["list_returns,","create_return,","issue_refund"],'amber',{'step':4}),
 ("Technical (RAG)",["search_help_center:","BM25/tsvector + vectors,","RRF over 41 articles"],'amber',{'step':4}),
 ("Billing",["duplicate charges, price","adjustment, issue_refund,","apply_store_credit"],'amber',{'step':4}),
 ("Handoff",["escalate_to_human;","writes a summary for","the support team"],'amber',{'step':5}),
])
g.arrow([(250,765),(250,830)],"run",(262,780))
g.arrow([(918,765),(918,830)],"route",(930,780))

# ---- band 4: safety layer and stores -----------------------------------------------------
g.band("Safety layer and stores",1020,1220,1)
Y0,Y1=1052,1205
row(Y0,Y1,[
 ("Hash-chained audit",["every action, decision","and approval; sha256","chain, append-only"],'red'),
 ("Postgres + pgvector",["conversations, actions,","approvals, commerce","schema, help chunks"],'green',{'w':4}),
 ("Approval queue",["above the tier cap; one","pending per conversation;","a person decides in UI"],'red',{'step':7}),
 ("Policy checker",["identity gate, refund caps","by tier, return window,","fraud flags, idempotency"],'red',{'w':4,'step':6}),
 ("Redis (DB 15)",["prefix support:","sessions, locks, rate","limits, idempotency"],'red'),
])
g.arrow([(1278,985),(1278,1050)],"proposed action",(1290,1000))
g.arrow([(X[3][0],1128),(X[2][1]+2,1128)])
g.arrow([(430,765),(430,788),(378,788),(378,1012),(450,1012),(450,1050)])
g.arrow([(1500,765),(1500,788),(1458,788),(1458,1012),(1520,1012),(1520,1050)])

# ---- band 5: models, data and outputs ----------------------------------------------------
g.band("Models, evaluation and outputs",1240,1420,0)
Y0,Y1=1272,1405
row(Y0,Y1,[
 ("Model adapters",["OpenAI tools, Anthropic","tool_use over fetch;","stand-in labelled as such"],'purp'),
 ("Output validation",["zod on every answer;","one retry, then a","handoff"],'purp'),
 ("Evaluation",["42 scripted scenarios,","simulated customer,","reckless stand-in; gate"],'gray'),
 ("Untrusted input",["customer text and tool","output wrapped as data;","injections flagged"],'amber'),
 ("Output topics",["support.action.executed,","support.conversation.","resolved (key conv id)"],'purp',{'topic':True}),
])
g.arrow([(X[0][1],1338),(X[1][0]-2,1338)])
g.arrow([(1400,1205),(1400,1236),(1620,1236),(1620,1270)],"executed",(1440,1244))
g.arrow([(40,908),(12,908),(12,1338),(38,1338)],None)

g.foot(1440,"UI: React over HTTPS /api  •  1 state machine  •  2 checkpoints  •  3 supervisor  •  4-5 agents  •  6 policy  •  7 human approval",
       "The API runs a turn itself (sync) or the worker does (kafka); agents call the model adapters (left edge); tool output is untrusted data; PII masked in logs",
       "Measured here, stand-in, 42 scenarios: 42 passed, correct actions 100%, 0 policy violations executed",
       "The reckless stand-in attempted 8 policy violations and all 8 were blocked; injection resistance 5 of 5. 119 offline, 29 integration, 31 UI tests pass.")
g.arrow([(930,305),(930,330),(580,330),(580,370)],"HTTPS /api",(940,322))
g.save(sys.argv[1])
