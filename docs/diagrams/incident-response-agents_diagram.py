# Draws the architecture diagram PNG for the incident response agents project,
# web UI band included.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
# Drawn from projects/agentic/incident-response-agents/docs/diagram-spec.md, plus the web UI band on top.
g=D(1800,1700,"Incident Response Agents","Python • FastAPI • own graph engine with checkpoints • PostgreSQL + pgvector • Redis • Kafka • React UI • policy-gated remediation")

def box(x0,y0,x1,y1,name,lines,k='gray',w=3,step=None,topic=False):
    for l in lines: assert g.d.textlength(l,font=_f(19))<=x1-x0-30,(name,l)
    assert g.d.textlength(name,font=_f(23,True))<=x1-x0-(70 if step else 30),name
    g.box(x0,y0,x1,y1,name,lines,k,w=w,step=step)
    if topic: g.d.rounded_rectangle((x0+6,y0+6,x1-6,y1-6),radius=12,outline=(124,58,237),width=1)

X=[(40,356),(400,716),(760,1076),(1120,1436),(1480,1760)]
def row(y0,y1,specs):
    for (x0,x1),sp in zip(X,specs):
        if sp: box(x0,y0,x1,y1,*sp[:3],**(sp[3] if len(sp)>3 else {}))
def chain(y,pairs,labels=None):
    for i in pairs: g.arrow([(X[i][1],y),(X[i+1][0]-2,y)])

# ---- web UI ------------------------------------------------------------------------------
g.band("Web UI (frontend/): React app served by unprivileged nginx; one origin, so the API needs no CORS",140,320,1)
Y0,Y1=172,305
box(40,Y0,620,Y1,"Incident Command UI",["React 19, Vite, TanStack Query: incidents,","live trace over SSE, evidence, audit chain,","postmortem, approvals, trigger an alert"],'blue',w=4)
box(680,Y0,1180,Y1,"nginx (UI container)",["serves the build with SPA fallback and","security headers; proxies /api/ to the","API (API_UPSTREAM), SSE unbuffered"],'gray')
box(1240,Y0,1760,Y1,"Added for the UI",["GET /scenarios: alert fields only,","never the expected answers; approvals","still need an approver X-API-Key"],'green')
g.arrow([(620,238),(678,238)],"/api",(626,206)); g.arrow([(1180,238),(1238,238)])

# ---- band 1: entry points ----------------------------------------------------------------
g.band("Entry points",340,560,0)
Y0,Y1=372,545
row(Y0,Y1,[
 ("CLI",["python -m incident_agents","simulate, resume, approve,","replay, run-all, eval","migrate, worker"],'gray'),
 ("HTTP API (FastAPI)",["POST /alerts, GET /incidents","SSE /incidents/{id}/stream","POST .../approvals (key)","/healthz /readyz /metrics"],'gray',{'w':4}),
 ("ops.alert.fired",["key = service,","3 partitions,","JSON Schema v1"],'purp',{'topic':True}),
 ("Alert worker",["group ops-agents; open","or dedupe the incident,","commit after the DB write,","retry, then DLT"],'purp',{'w':4}),
 ("ops.alert.fired.dlt",["1 partition; reason,","error type, attempts,","original offset"],'purp',{'topic':True}),
])
g.arrow([(X[1][1],430),(X[2][0]-2,430)])
g.arrow([(X[2][1],458),(X[3][0]-2,458)])
g.arrow([(X[3][1],458),(X[4][0]-2,458)])

# ---- band 2: graph engine ----------------------------------------------------------------
g.band("Graph engine",580,780,1)
Y0,Y1=612,765
row(Y0,Y1,[
 ("Runner",["typed state, checked","edges; budgets: steps,","tools, tokens, time"],'blue',{'w':4,'step':1}),
 ("Checkpointer",["after every node: state,","step, next node; stale","fencing token refused"],'blue',{'step':2}),
 ("Interrupts, resume",["await_approval stops","the run; resume from the","latest checkpoint"],'blue'),
 ("Incident lock",["Redis SET NX PX + Lua,","renewed; fencing token","INCR per acquire"],'blue'),
 ("Event stream",["incident.updated at","every status change;","SSE reads the steps"],'blue'),
])
g.arrow([(X[0][1],688),(X[1][0]-2,688)])
g.arrow([(560,545),(560,568),(198,568),(198,610)],"sync mode",(212,546))
g.arrow([(1278,545),(1278,610)],"acquire",(1290,566))

# ---- band 3: agents ----------------------------------------------------------------------
g.band("Agents",800,1000,0)
Y0,Y1=832,985
row(Y0,Y1,[
 ("Triage",["describe_service,","similar incidents,","severity, duplicates"],'amber',{'step':3}),
 ("Investigator",["ReAct: metrics, logs,","deploys, dependencies;","cited evidence ids"],'amber',{'step':4}),
 ("Verifier, critic",["rule checks on the","hypothesis; after an","action: 3 metric checks"],'amber',{'step':5}),
 ("Remediator",["runbooks (hybrid RRF,","pgvector); one catalog","action with rollback"],'amber',{'step':6}),
 ("Communicator",["status update and","postmortem with the","required sections"],'amber',{'step':7}),
])
chain(908,range(4))
g.arrow([(198,765),(198,830)],"run",(210,780))

# ---- band 4: safety layer and stores -----------------------------------------------------
g.band("Safety layer and stores",1020,1220,1)
Y0,Y1=1052,1205
row(Y0,Y1,[
 ("Hash-chained audit",["every call and decision;","sha256 over the previous","hash; no UPDATE, DELETE"],'red'),
 ("Postgres + pgvector",["incidents, runs, steps,","checkpoints, approvals,","actions, runbooks (HNSW)"],'green',{'w':4}),
 ("Human approval",["high risk waits; one","pending per incident;","approve or reject"],'red',{'step':9}),
 ("Policy engine",["catalog, JSON Schema,","deny *-db, limits, risk,","blast radius, rate limit"],'red',{'w':4,'step':8}),
 ("Redis (DB 11)",["key prefix agent:","locks, fences, dedup,","scratchpad, rate limits"],'red'),
])
g.arrow([(1278,985),(1278,1050)],"proposed action",(1290,1000))
g.arrow([(X[3][0],1128),(X[2][1]+2,1128)])
# approval resumes the run (through the gap left of the verifier)
g.arrow([(760,1100),(738,1100),(738,792),(800,792),(800,767)],"approved: resume",(560,1028))
# checkpointer to Postgres (through the gap right of the runner)
g.arrow([(430,765),(430,788),(378,788),(378,1012),(450,1012),(450,1050)])
# lock to Redis (through the gap left of the communicator)
g.arrow([(1400,765),(1400,788),(1458,788),(1458,1012),(1520,1012),(1520,1050)])
# policy writes every decision to the audit chain

# ---- band 5: models, estate and outputs --------------------------------------------------
g.band("Models, estate and outputs",1240,1420,0)
Y0,Y1=1272,1405
row(Y0,Y1,[
 ("Model adapters",["OpenAI chat, Anthropic","messages (httpx); offline","stand-in labelled standin"],'purp'),
 ("Output guard",["JSON extracted and","validated; one retry,","then escalate"],'purp'),
 ("Evaluation",["33 scenarios; root cause,","remediation, mitigation,","unsafe actions; CI gate"],'gray'),
 ("Simulated estate",["19 nodes: services,","datastores, providers;","33 scenarios"],'amber'),
 ("Output topics",["ops.incident.updated,","ops.action.requested,","ops.action.executed"],'purp',{'topic':True}),
])
g.arrow([(X[0][1],1338),(X[1][0]-2,1338)])
g.arrow([(1278,1205),(1278,1270)],"execute_action",(1136,1236))
g.arrow([(1400,1205),(1400,1236),(1620,1236),(1620,1270)],"action events",(1440,1244))
g.arrow([(600,985),(600,1010),(1098,1010),(1098,1338),(1118,1338)],"read-only tools",(860,987),dash=True)
g.arrow([(40,908),(12,908),(12,1338),(38,1338)],None)
g.arrow([(1760,688),(1790,688),(1790,1338),(1762,1338)])

g.foot(1440,"UI: React over HTTPS /api  •  1 runner  •  2 checkpoint  •  3-7 agents  •  8 policy  •  9 human approval",
       "Agents call the model adapters (left edge); status changes go to ops.incident.updated (right edge); policy writes every decision to the audit chain; eval runs every scenario",
       "Offline stand-in, 33 scenarios: root cause 100%, mitigation 100%, 0 unsafe actions executed",
       "The reckless stand-in attempted 43 unsafe actions and policy blocked all 43. 147 offline tests, 31 UI tests; all pass locally.")
g.arrow([(930,305),(930,330),(580,330),(580,370)],"HTTPS /api",(940,322))
g.save(sys.argv[1])
