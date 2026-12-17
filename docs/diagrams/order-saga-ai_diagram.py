# Draws the architecture diagram PNG for the order saga with a guarded AI issue
# agent.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
g=D(1800,1850,"Order Saga with a Guarded AI Issue Agent","TypeScript • Fastify • Postgres • Redis • Kafka (kafkajs) • OpenTelemetry • zod • React UI • one order from POST /orders to shipment or compensation")

# The web UI band sits on top; every band of the original drawing moves down by O.
O=200
class _Down:
    """Draws on g with every y coordinate moved down by o."""
    def __init__(s,g,o): s.g,s.o=g,o
    def band(s,n,y0,y1,i): s.g.band(n,y0+s.o,y1+s.o,i)
    def box(s,x0,y0,x1,y1,*a,**k): s.g.box(x0,y0+s.o,x1,y1+s.o,*a,**k)
    def arrow(s,pts,label=None,lp=None,**k): s.g.arrow([(x,y+s.o) for x,y in pts],label,(lp[0],lp[1]+s.o) if lp else None,**k)
    def text(s,xy,*a,**k): s.g.d.text((xy[0],xy[1]+s.o),*a,**k)
    def foot(s,y,*a): s.g.foot(y+s.o,*a)
h=_Down(g,O)

g.band("Web UI (frontend/): React app served by unprivileged nginx; one origin, so the API needs no CORS",140,320,1)
Y0,Y1=170,305
g.box(40,Y0,520,Y1,"Order Operations UI",["React 19, Vite, TanStack Query; orders,","saga timeline with compensations, place","order, issue agent, reviews, dead letters"],'blue',w=4)
g.box(580,Y0,1040,Y1,"nginx (UI container)",["serves the build with SPA fallback","and security headers; proxies /api/","to the API (API_UPSTREAM)"],'gray')
g.box(1100,Y0,1760,Y1,"Read-only listings added for the UI",["GET /orders, /agent/decisions, /catalog,","beside /orders/:id, /reviews, /dead-letters,","/messaging/stats; the UI never reads a database"],'green')
g.arrow([(520,237),(578,237)],"/api",(527,205))
g.arrow([(1040,237),(1098,237)])

h.band("API process (PROCESS_ROLE=api): orders and the outbox",140,320,0)
h.band("Kafka transport (database queue offline)",340,560,1)
h.band("Worker processes (PROCESS_ROLE=worker)",580,780,0)
h.band("Order issue agent",800,1005,1)
h.band("Data stores: Postgres is the system of record when DATABASE_URL is set; Redis is optional and falls back to it",1025,1225,0)
h.band("Deployment (not run here: no Docker daemon or cluster)",1245,1360,1)

Y0,Y1=170,305
h.box(40,Y0,310,Y1,"Client",["POST /orders with","Idempotency-Key (the","UI sends one too)"],'gray')
h.box(370,Y0,800,Y1,"Orders service",["key reserved in Redis (SET NX EX);","order, saga state and first command","in one Postgres transaction"],'blue',w=4,step=1)
h.box(860,Y0,1230,Y1,"Outbox table",["messaging.outbox: unpublished","events, each with the W3C","traceparent of its span"],'amber',step=2)
h.box(1290,Y0,1760,Y1,"Outbox relay (workers)",["SELECT ... FOR UPDATE SKIP LOCKED,","schema check, idempotent producer","(acks=all), mark rows after the ack"],'amber',step=3)
h.arrow([(310,237),(368,237)]); h.arrow([(800,237),(858,237)]); h.arrow([(1230,237),(1288,237)])

Y0,Y1=380,535
h.box(40,Y0,560,Y1,"Consumer groups",["one per service, auto-commit off; offset","committed after the database tx (state,","processed_messages, outbox rows)"],'teal',w=4,step=5)
h.box(620,Y0,1100,Y1,"Kafka topics",["*.commands and saga.replies, 3","partitions, key = order id, headers:","message id, type, schema, traceparent"],'blue',step=4)
h.box(1160,Y0,1760,Y1,"Retry and dead-letter topics",["<consumer>.retry with attempt and backoff;","dead-letters with error and origin; poison","goes straight there; the saga is told"],'red')
h.arrow([(1525,305),(1525,350),(860,350),(860,378)],"publish",(1380,318))
h.arrow([(620,457),(562,457)]); h.arrow([(1158,457),(1102,457)],"retry",(1108,425),both=True)

Y0,Y1=615,765
h.box(40,Y0,410,Y1,"Inventory",["stock rows locked in SKU","order; reserve all or","nothing, release on cancel"],'gray')
h.box(470,Y0,840,Y1,"Payments",["authorize, void;","simulated card processor"],'gray')
h.box(900,Y0,1270,Y1,"Shipping",["address check, label","and tracking number"],'gray')
h.box(1330,Y0,1760,Y1,"Saga orchestrator",["saga row locked per message; on","cancel compensates in reverse,","then bumps the order's cache version"],'blue',w=4,step=6)
h.arrow([(520,535),(520,613)],"deliver",(532,548))
h.arrow([(1270,690),(1328,690)])

Y0,Y1=835,990
h.box(40,Y0,410,Y1,"Issue opened",["payment declined, stock","shortage, bad address","or a customer note"],'amber',step=7)
h.box(470,Y0,840,Y1,"LLM call",["offline rule-based stand-in,","or OpenAI or Anthropic;","once per issue id"],'purp',step=8)
h.box(900,Y0,1270,Y1,"Guardrails in code",["zod schema, action allowlist,","refund and substitution","limits, confidence 0.7"],'red',w=4,step=9)
h.box(1330,Y0,1760,Y1,"Decision or review",["agent.decisions, then Redis;","escalations wait in","GET /reviews for a person"],'green',step=10)
h.arrow([(1430,765),(1430,790),(300,790),(300,833)],"ResolveIssue",(560,762))
h.arrow([(410,912),(468,912)]); h.arrow([(840,912),(898,912)]); h.arrow([(1270,912),(1328,912)])
h.arrow([(1660,835),(1660,767)],"action",(1574,795))

Y0,Y1=1062,1210
h.box(40,Y0,620,Y1,"Postgres (node-pg-migrate)",["schemas orders, inventory, payments, shipping,","agent, messaging; jsonb, CHECK constraints,","partial indexes on open and unpublished rows"],'blue',w=4)
h.box(680,Y0,1220,Y1,"Redis (optional)",["saga:idem:<key>  reservation, then outcome","saga:order:<id>:v / :view:<v>  30 s views","saga:decision:<issue>  agent decisions"],'red')
h.box(1280,Y0,1760,Y1,"SQLite (offline default)",["node:sqlite, same repository","interfaces; unit tests, npm run","demo and a plain npm start"],'gray')

Y0,Y1=1282,1345
h.box(40,Y0,560,Y1,"Docker",[],'gray')
h.text((190,Y0+18),"API and UI images, non-root",font=_f(19),fill=(75,85,99))
h.box(620,Y0,1200,Y1,"compose",[],'gray')
h.text((775,Y0+18),"api, 2 workers, ui, postgres, redis, kafka",font=_f(19),fill=(75,85,99))
h.box(1260,Y0,1760,Y1,"Kubernetes",[],'gray')
h.text((1448,Y0+18),"base (api, worker, ui), kind",font=_f(19),fill=(75,85,99))

h.foot(1380,"1 order + saga  •  2 outbox  •  3 relay  •  4 Kafka topics  •  5 consumer groups  •  6 saga step  •  7 issue  •  8 LLM  •  9 guardrails  •  10 decision",
       "One trace per order through traceparent headers  •  replies go through the outbox too  •  MESSAGE_TRANSPORT=queue runs the same code on a database queue",
       "Malformed or out-of-policy agent output becomes escalate_to_human; the saga only runs the action the guardrails allow",
       "Synthetic catalog of a fictional outdoor shop. 82 offline tests and 16 integration tests (Postgres 7, Redis 5, Kafka 3, all three 1); 38 UI tests; all pass locally.")
# Drawn last so the bands below do not cover it.
g.arrow([(700,305),(700,368)],"HTTPS /api",(712,318))
g.save(sys.argv[1])
