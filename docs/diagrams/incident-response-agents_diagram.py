# Draws the architecture diagram PNG for the incident response agents project,
# web UI band included.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
# Drawn from projects/agentic/incident-response-agents/docs/diagram-spec.md, plus the web UI band on top.
g=D(1800,1830,"Incident Response Agents","Python • FastAPI • own graph engine with checkpoints • PostgreSQL + pgvector • Redis • Kafka • React UI • policy-gated remediation")

def box(x0,y0,x1,y1,name,lines,k='gray',w=3,step=None,topic=False):
    for l in lines: assert g.d.textlength(l,font=_f(19))<=x1-x0-30,(name,l)
    assert g.d.textlength(name,font=_f(23,True))<=x1-x0-(70 if step else 30),name
    g.box(x0,y0,x1,y1,name,lines,k,w=w,step=step)
    if topic: g.d.rounded_rectangle((x0+6,y0+6,x1-6,y1-6),radius=12,outline=(124,58,237),width=1)

X=[(40,340),(404,704),(768,1068),(1132,1432),(1494,1760)]
def row(y0,y1,specs):
    for (x0,x1),sp in zip(X,specs):
        if sp: box(x0,y0,x1,y1,*sp[:3],**(sp[3] if len(sp)>3 else {}))
def chain(y,pairs,labels=None):
    for i in pairs: g.arrow([(X[i][1],y),(X[i+1][0]-2,y)])

# ---- web UI ------------------------------------------------------------------------------
g.band("Web UI (frontend/): React app served by unprivileged nginx; one origin, so the API needs no CORS",140,328,1)
Y0,Y1=172,313
box(40,Y0,620,Y1,"Incident Command UI",["React 19, Vite, TanStack Query: incidents,","live trace over SSE, evidence, audit chain,","postmortem, approvals, trigger an alert"],'blue',w=4)
box(680,Y0,1180,Y1,"nginx (UI container)",["serves the build with SPA fallback and","security headers; proxies /api/ to the","API (API_UPSTREAM), SSE unbuffered"],'gray')
box(1240,Y0,1760,Y1,"Added for the UI",["GET /scenarios: alert fields only,","never the expected answers; approvals","still need an approver X-API-Key"],'green')
g.arrow([(620,238),(678,238)],"/api",(626,206)); g.arrow([(1180,238),(1238,238)])

# ---- band 1: entry points ----------------------------------------------------------------
g.band("Entry points",372,592,0)
Y0,Y1=404,577
row(Y0,Y1,[
 ("CLI",["python -m incident_agents","simulate, resume, approve,","replay, run-all, eval","migrate, worker"],'gray'),
 ("HTTP API (FastAPI)",["POST /alerts, GET /incidents","SSE /incidents/{id}/stream","POST .../approvals (key)","/healthz /readyz /metrics"],'gray',{'w':4}),
 ("ops.alert.fired",["key = service,","3 partitions,","JSON Schema v1"],'purp',{'topic':True}),
 ("Alert worker",["group ops-agents; open","or dedupe the incident,","commit after the DB write;","continues unfinished runs"],'purp',{'w':4}),
 ("ops.alert.fired.dlt",["1 partition; reason,","error type, attempts,","original offset"],'purp',{'topic':True}),
])
chain(490,(1,2,3))

# ---- band 2: graph engine ----------------------------------------------------------------
g.band("Graph engine",640,840,1)
Y0,Y1=672,825
row(Y0,Y1,[
 ("Runner",["typed state, checked","edges; budgets: steps,","tools, tokens, time"],'blue',{'w':4,'step':1}),
 ("Checkpointer",["after every node: state,","step, next node; stale","fencing token refused"],'blue',{'step':2}),
 ("Interrupts, resume",["await_approval stops the","run; resume after an","approval or a crash"],'blue'),
 ("Incident lock",["Redis SET NX PX + Lua,","renewed; fencing token","INCR per acquire"],'blue'),
 ("Event stream",["incident.updated at","every status change;","SSE reads the steps"],'blue'),
])
g.arrow([(X[0][1],748),(X[1][0]-2,748)])

# ---- band 3: agents ----------------------------------------------------------------------
g.band("Agents",888,1088,0)
Y0,Y1=920,1073
row(Y0,Y1,[
 ("Triage",["describe_service,","similar incidents,","severity, duplicates"],'amber',{'step':3}),
 ("Investigator",["ReAct: metrics, logs,","deploys, dependencies;","cited evidence ids"],'amber',{'step':4}),
 ("Verifier, critic",["rule checks on the","hypothesis; after an","action: 3 metric checks"],'amber',{'step':5}),
 ("Remediator",["runbooks (hybrid RRF,","pgvector); one catalog","action, runbook id"],'amber',{'step':6}),
 ("Communicator",["status update and","postmortem with the","required sections"],'amber',{'step':7}),
])
chain(996,range(4))

# ---- band 4: safety layer and stores -----------------------------------------------------
g.band("Safety layer and stores",1140,1340,1)
Y0,Y1=1172,1325
row(Y0,Y1,[
 ("Hash-chained audit",["every call and decision;","sha256 over the previous","hash; no UPDATE, DELETE"],'red'),
 ("Postgres + pgvector",["incidents, runs, steps,","checkpoints, approvals,","actions, runbooks (HNSW)"],'green',{'w':4}),
 ("Human approval",["high risk waits; one","pending per incident;","approve or reject"],'red',{'step':9}),
 ("Policy engine",["catalog, JSON Schema,","deny *-db, limits, risk,","blast radius, rate limit"],'red',{'w':4,'step':8}),
 ("Redis (DB 11)",["key prefix agent:","locks, fences, dedup,","scratchpad, rate limits"],'red'),
])
g.arrow([(X[3][0],1258),(X[2][1]+2,1258)])
# the audit chain is a table in Postgres
g.arrow([(X[0][1],1248),(X[1][0]-2,1248)])

# ---- band 5: models, estate and outputs --------------------------------------------------
g.band("Models, estate and outputs",1392,1580,0)
Y0,Y1=1424,1565
row(Y0,Y1,[
 ("Evaluation",["33 scenarios; root cause,","remediation, mitigation,","unsafe actions; CI gate"],'gray'),
 ("Model adapters",["OpenAI chat, Anthropic","messages (httpx); offline","stand-in labelled standin"],'purp'),
 ("Output guard",["JSON extracted and","validated; one retry,","then escalate"],'purp'),
 ("Simulated estate",["19 nodes: services,","datastores, providers;","33 scenarios"],'amber'),
 ("Output topics",["ops.incident.updated,","ops.action.requested,","ops.action.executed"],'purp',{'topic':True}),
])
g.arrow([(X[1][1],1495),(X[2][0]-2,1495)])
g.arrow([(1760,748),(1790,748),(1790,1495),(1762,1495)])

g.foot(1600,"UI: React over HTTPS /api  •  1 runner  •  2 checkpoint  •  3-7 agents  •  8 policy  •  9 human approval",
       "Agents call the model adapters (line under the agents); status changes go to ops.incident.updated (right edge); policy writes every decision to the audit chain; eval runs every scenario",
       "Offline stand-in, 33 scenarios: root cause 100%, mitigation 100%, 0 unsafe actions executed",
       "The reckless stand-in attempted 43 unsafe actions and policy blocked all 43. 265 offline tests, 66 integration tests, 35 UI tests.")
# ---- lines between the bands, drawn after every band so no band covers them ---------------
g.arrow([(930,313),(930,344),(554,344),(554,402)],"HTTPS /api",(942,322))
g.arrow([(195,577),(195,670)],"CLI commands",(56,598))
g.arrow([(554,577),(554,602),(242,602),(242,670)],"sync mode",(566,580))
g.arrow([(1230,577),(1230,628),(292,628),(292,670)],"kafka mode",(1118,604))
g.arrow([(1330,577),(1330,670)],"acquire",(1342,606))
g.arrow([(190,825),(190,918)],"run",(202,846))
# checkpointer to Postgres (through the gap right of the runner)
g.arrow([(440,825),(440,848),(372,848),(372,1126),(450,1126),(450,1170)])
# lock to Redis (through the gap left of the communicator)
g.arrow([(1400,825),(1400,848),(1463,848),(1463,1126),(1530,1126),(1530,1170)])
# every agent calls the model
for x in (190,520,918,1190,1628): g.d.line([(x,1073),(x,1100)],fill=(120,130,145),width=4)
g.d.line([(188,1100),(1630,1100)],fill=(120,130,145),width=4)
g.arrow([(724,1100),(724,1382),(640,1382),(640,1422)],"model calls",(734,1360))
g.arrow([(1330,1073),(1330,1170)],"proposed action",(1180,1114))
# approval resumes the run (through the gap left of the verifier)
g.arrow([(768,1230),(748,1230),(748,850),(820,850),(820,827)],"approved: resume",(832,848))
g.arrow([(620,1073),(620,1128),(1100,1128),(1100,1495),(1130,1495)],"read-only tools",(900,1132),dash=True)
g.arrow([(1190,1325),(1190,1352),(190,1352),(190,1327)],"every decision and approval",(370,1357))
g.d.line([(918,1325),(918,1352)],fill=(120,130,145),width=4)
g.arrow([(1290,1325),(1290,1422)],"execute_action",(1148,1376))
g.arrow([(1400,1325),(1400,1360),(1628,1360),(1628,1422)],"action events",(1440,1366))
g.arrow([(40,1495),(10,1495),(10,748),(38,748)],"runs every scenario",(24,1364))
g.key([('gray','Entry points, nginx and the evaluation'),('blue','Web app and the graph engine'),('amber','Agents, and the simulated estate they work on'),
       ('red','Safety layer and Redis'),('green','API parts added for the UI, and the database'),('purp','Kafka topics (double outline) and alert worker; model adapters and output guard'),('band','A layer')],
      [('solid','A call, a hand-over or data, in the direction of the arrow'),('dash','Read-only calls')])
g.save(sys.argv[1])
