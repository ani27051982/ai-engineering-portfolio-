# Draws the architecture diagram PNG for the order saga with a guarded AI issue
# agent.
#
# Author: Animesh Kumar Dubey

import sys; from PIL import Image, ImageDraw; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
g=D(1800,1889,"Order Saga with a Guarded AI Issue Agent","TypeScript • Fastify • Postgres • Redis • Kafka (kafkajs) • OpenTelemetry • zod • React UI • one order from POST /orders to shipment or compensation")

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
h.band("",580,780,0); h.text((638,588),"Worker processes (PROCESS_ROLE=worker)",font=_f(18,True),fill=(75,85,99))
h.band("Order issue agent",800,1005,1)
h.band("Data stores: Postgres is the system of record when DATABASE_URL is set; Redis is optional and falls back to it",1050,1250,0)
h.band("Deployment (not run here: no Docker daemon or cluster)",1290,1432,1)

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
h.box(900,Y0,1270,Y1,"Shipping",["address check, label and","tracking number; cancels a","label that comes too late"],'gray')
h.box(1330,Y0,1760,Y1,"Saga orchestrator",["saga row locked per message; on","cancel compensates in reverse,","then bumps the order's cache version"],'blue',w=4,step=6)
# Every service has its own consumer group, so a delivery goes to each of them.
h.arrow([(520,535),(520,570),(225,570),(225,613)],"deliver",(532,543))
h.arrow([(520,570),(1545,570),(1545,613)])
for x in (600,1110): h.arrow([(x,570),(x,613)])
h.arrow([(1270,690),(1328,690)])

Y0,Y1=835,990
h.box(40,Y0,410,Y1,"Issue opened",["payment declined, stock","shortage, bad address","or a customer note"],'amber',step=7)
h.box(470,Y0,840,Y1,"LLM call",["offline rule-based stand-in,","or OpenAI or Anthropic;","once per issue id"],'purp',step=8)
h.box(900,Y0,1270,Y1,"Guardrails in code",["zod schema, action allowlist,","refund and substitution","limits, confidence 0.7"],'red',w=4,step=9)
h.box(1330,Y0,1760,Y1,"Decision or review",["agent.decisions, then Redis;","escalations wait in","GET /reviews for a person"],'green',step=10)
h.arrow([(1430,765),(1430,790),(300,790),(300,833)],"ResolveIssue",(560,795))
h.arrow([(410,912),(468,912)]); h.arrow([(840,912),(898,912)]); h.arrow([(1270,912),(1328,912)])
h.arrow([(1660,835),(1660,767)],"action",(1574,795))

Y0,Y1=1087,1235
h.box(40,Y0,620,Y1,"Postgres (node-pg-migrate)",["schemas orders, inventory, payments, shipping,","agent, messaging; jsonb, CHECK constraints,","partial indexes on open and unpublished rows"],'blue',w=4)
h.box(680,Y0,1220,Y1,"Redis (optional)",["saga:idem:<key>  reservation, then outcome","saga:order:<id>:v / :view:<v>  30 s views","saga:decision:<issue>  agent decisions"],'red')
h.box(1280,Y0,1760,Y1,"SQLite (offline default)",["node:sqlite, same repository","interfaces; unit tests, npm run","demo and a plain npm start"],'gray')

# Who uses the stores: the services write their own rows; decisions go to Postgres, then Redis.
h.arrow([(40,690),(12,690),(12,1161),(38,1161)],"stock rows",(24,781))
h.arrow([(1390,990),(1390,1028),(12,1028),(12,1161),(38,1161)],"decisions, reviews",(420,1003))
h.arrow([(1190,1028),(1190,1085)],"decision cache",(1202,1034))
h.arrow([(1490,990),(1490,1085)],"when DATABASE_URL is unset",(1502,1018),dash=True)

Y0,Y1=1327,1390
h.box(40,Y0,560,Y1,"Docker",[],'gray')
h.text((190,Y0+18),"API and UI images, non-root",font=_f(19),fill=(75,85,99))
h.box(620,Y0,1200,Y1,"compose",[],'gray')
h.text((775,Y0+18),"api, 2 workers, ui, postgres, redis, kafka",font=_f(19),fill=(75,85,99))
h.box(1260,Y0,1760,Y1,"Kubernetes",[],'gray')
h.text((1448,Y0+18),"base (api, worker, ui), kind",font=_f(19),fill=(75,85,99))

h.arrow([(560,1358),(618,1358)],dash=True); h.text((566,1332),"images",font=_f(14),fill=(75,85,99))
h.arrow([(300,1390),(300,1415),(1500,1415),(1500,1392)],dash=True); h.text((1512,1398),"images",font=_f(17),fill=(75,85,99))
h.arrow([(900,1327),(900,1270),(330,1270),(330,1237)],"runs",(912,1267),dash=True)
h.arrow([(900,1270),(900,1237)],dash=True)

h.foot(1450,"1 order + saga  •  2 outbox  •  3 relay  •  4 Kafka topics  •  5 consumer groups  •  6 saga step  •  7 issue  •  8 LLM  •  9 guardrails  •  10 decision",
       "One trace per order through traceparent headers  •  replies go through the outbox too  •  MESSAGE_TRANSPORT=queue runs the same code on a database queue",
       "Malformed or out-of-policy agent output becomes escalate_to_human; the saga only runs the action the guardrails allow",
       "Synthetic catalog of a fictional outdoor shop. 166 offline tests and 66 integration tests (Postgres 55, Redis 5, Kafka 5, all three 1) pass locally; 48 UI tests.")
# Drawn last so the bands below do not cover it.
g.arrow([(700,305),(700,368)],"HTTP /api",(712,318))
g.key([('blue',"main steps of the order flow: UI, orders, Kafka topics, saga, Postgres"),('amber',"outbox and issues"),
       ('teal',"Kafka consumers"),('red',"retries, guardrails, Redis"),('purp',"LLM"),('green',"read-only listings and the agent's decision"),
       ('gray',"clients, nginx, step services, SQLite, deployment"),('band',"layer")],
      [('solid',"request, message or data"),('both',"messages both ways"),('dash',"deployment (images, what it runs), or the offline default")])
# The Kubernetes base runs the API, the workers and the UI: lines in added white space on the right.
im=Image.new('RGB',(g.img.width+80,g.img.height),'white'); im.paste(g.img,(0,0)); g.img=im; g.d=ImageDraw.Draw(im)
g.arrow([(1760,1558),(1812,1558),(1812,230),(1782,230)],"runs",(1822,1330),dash=True)
for y in (430,890,1112): g.arrow([(1812,y),(1782,y)],dash=True)
g.save(sys.argv[1])
