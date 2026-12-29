# Draws the architecture diagram PNG for the Python payments ledger project.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
_f=__import__('dlib').f; Q=(75,85,99)
g=D(1860,2125,"Payments Ledger (Python): double-entry journal with idempotent payments","Python 3.13 • FastAPI • psycopg 3 • PostgreSQL 16 • Redis 7 • Kafka (KRaft) • Streamlit • Keycloak sign-in • Kubernetes")

# The way in sits on top; every band of the original drawing moves down by O.
O=425
class _Down:
    """Draws on g with every y coordinate moved down by o."""
    def __init__(s,g,o): s.g,s.o=g,o
    def band(s,t,y0,y1,i=0): s.g.band(t,y0+s.o,y1+s.o,i)
    def box(s,x0,y0,x1,y1,*a,**k): s.g.box(x0,y0+s.o,x1,y1+s.o,*a,**k)
    def text(s,p,*a,**k): s.g.d.text((p[0],p[1]+s.o),*a,**k)
    def arrow(s,pts,label=None,lab=None,**k): s.g.arrow([(x,y+s.o) for x,y in pts],label,lab and (lab[0],lab[1]+s.o),**k)
    def foot(s,y,*a): s.g.foot(y+s.o,*a)
h=_Down(g,O)

g.band("Way in: people sign in with Keycloak; the gateway keeps their token and the browser holds only a cookie",140,543,1)
Y0,Y1=170,305
g.box(40,Y0,520,Y1,"Ledger Console",["payments, accounts, trial balance,","reconciliation; shows what the person's","role may do and who took each step"],'blue',w=4)
g.box(620,Y0,1130,Y1,"Sign-in gateway",["Java, Spring Cloud Gateway; sessions","sealed in Redis, limits per caller,","circuit breaker, anti-forgery check"],'green',w=4)
g.box(1230,Y0,1760,Y1,"Keycloak",["realm payments-ledger-python; roles auditor,","payments-operator, finance, admin, and","merchant for the merchants' own systems"],'green')
g.arrow([(520,237),(618,237)],"cookie",(536,205))
g.arrow([(1130,237),(1228,237)],"sign-in",(1146,205),both=True)
Y0,Y1=390,525
g.box(40,Y0,460,Y1,"Streamlit server",["draws the pages; what it read for","one person is never shown to another"],'gray')
g.box(620,Y0,960,Y1,"A merchant's system",["its own client and token,","which names the merchant","it belongs to"],'gray')
g.box(1060,Y0,1760,Y1,"Token and role check (ledger/auth.py)",["every route has a line in permissions.json, one table for the","Java and the Python ledger; each payment step and settlement","file keeps who did it"],'green',w=4)
g.arrow([(720,305),(720,362),(250,362),(250,388)],"pages; it asks the API for the person",(270,336),both=True)
g.arrow([(860,390),(860,307)],"own token",(872,346))
g.arrow([(1095,305),(1095,388)],"/api, with the caller's token",(1107,350))
g.arrow([(1640,305),(1640,388)],"public keys",(1530,350))

h.band("",140,330,0); h.text((330,148),"Request path: POST /v1/payments, /capture, /void, /refunds (Idempotency-Key required)",font=_f(18,True),fill=Q)
h.band("One Postgres transaction per request",350,580,1)
h.band("",600,810,0); h.text((78,608),"Data stores (DATABASE_URL, REDIS_URL); otherwise in memory",font=_f(18,True),fill=Q)
h.band("Kafka (or an in-process projection)",830,1050,1)
h.band("Reconciliation: POST /v1/reconciliations (CSV, idempotent by file hash)",1070,1230,0)
h.band("Deployment (docs/deployment.png shows it in a cloud)",1290,1400,1)

# request path
Y0,Y1=180,315
h.box(40,Y0,300,Y1,"Ownership",["for a merchant's system,","another merchant's","payment does not exist"],'green')
h.box(360,Y0,640,Y1,"REST API",["FastAPI, strict pydantic,","problem+json errors"],'blue',step=1)
h.box(700,Y0,1060,Y1,"Idempotency",["Redis fast path, then","idempotency_keys row:","replay, 422 reuse, 409 busy"],'teal',step=2)
h.box(1120,Y0,1420,Y1,"State machine",["CREATED, AUTHORIZED,","CAPTURED, SETTLED, ...;","illegal move: 409"],'purp',step=3)
h.box(1480,Y0,1760,Y1,"Processor",["simulated stand-in:","declines by rule,","no network call"],'gray')
for a,b in [(300,358),(640,698),(1060,1118)]: h.arrow([(a,247),(b,247)])
h.arrow([(1420,247),(1478,247)],None,both=True)

# one transaction
Y0,Y1=390,565
h.box(1120,Y0,1760,Y1,"Journal",["postings: debits = credits per currency","(code and a deferred DB trigger);","balance rows locked in account id order;","append-only: corrections are reversals"],'amber',w=4,step=4)
h.box(580,Y0,1060,Y1,"Payment event + outbox",["payment_events row and outbox row","(topic ledger-py.payment-events.v1,","key payment_id) in the same commit"],'amber',w=4,step=5)
h.box(40,Y0,520,Y1,"Response stored",["idempotency row completed in the","same commit; 4xx stored and replayed,","5xx releases the key"],'green',w=4,step=6)
h.arrow([(1270,315),(1270,388)],"authorize, capture, void, refund",(1290,330))
for a,b in [(1120,1062),(580,522)]: h.arrow([(a,477),(b,477)])

# data stores
Y0,Y1=640,795
h.box(40,Y0,520,Y1,"In memory (default)",["no services needed; same","API, same tests, same goldens"],'gray')
h.box(580,Y0,1180,Y1,"PostgreSQL 16 (ledger_py)",["accounts, balances, transactions, postings,","payments, events, outbox, idempotency_keys,","reconciliations, statements, processed_events"],'blue',w=4)
h.box(1240,Y0,1760,Y1,"Redis 7, DB 11",["prefix ledger-py:","completed responses, up to 24 h;","down: falls back to Postgres"],'red')
h.arrow([(820,565),(820,638)])
h.arrow([(58,565),(58,638)],"when DATABASE_URL is unset",(74,576),dash=True)
h.arrow([(1030,315),(1030,366),(1090,366),(1090,603),(1500,603),(1500,638)],"get and store completed responses",(1112,577),both=True)

# kafka
Y0,Y1=870,1035
h.box(40,Y0,520,Y1,"Outbox relay",["thread in each API replica;","advisory lock: one active;","idempotent producer, acks=all"],'purp',step=7)
h.box(580,Y0,1180,Y1,"ledger-py.payment-events.v1",["6 partitions, keyed by payment_id;","poison and exhausted records go to","ledger-py.payment-events.v1.dlt"],'purp',w=4)
h.box(1240,Y0,1760,Y1,"Statements consumer",["group ledger-py.merchant-statements;","daily merchant statements, dedup by","processed_events; commit after write"],'purp',step=8)
h.arrow([(640,795),(640,820),(470,820),(470,868)],"unpublished outbox rows",(240,797))
h.arrow([(520,952),(578,952)]); h.arrow([(1180,952),(1238,952)])
h.arrow([(1500,868),(1500,820),(1222,820),(1222,745),(1182,745)],"daily statements, event ids",(1518,826))

# reconciliation
Y0,Y1=1105,1215
h.box(40,Y0,520,Y1,"Settlement file",["processor_ref, payment_id, amount,","currency, status, settled_at"],'gray')
h.box(580,Y0,1180,Y1,"Reconciler",["matched rows settle: debit bank:settlement,","credit cash:clearing; same file: same report"],'teal',step=9)
h.box(1240,Y0,1760,Y1,"Report",["matched, amount / currency mismatch,","missing either side, duplicate, already settled"],'green')
h.arrow([(520,1160),(578,1160)]); h.arrow([(1180,1160),(1238,1160)])
h.arrow([(1100,1105),(1100,1060),(1200,1060),(1200,820),(1100,820),(1100,797)],"settles payments, stores the report",(1216,1050))

# deployment: compose and Kubernetes both start the containers, joined by one line that runs up both margins
Y0,Y1=1325,1390
h.box(40,Y0,500,Y1,"compose",[],'gray')
h.text((182,Y0+18),"gateway, 2 APIs, consumer, UI",font=_f(17),fill=Q)
h.box(670,Y0,1130,Y1,"Docker",[],'gray')
h.text((790,Y0+18),"API and UI images, non-root",font=_f(19),fill=Q)
h.box(1280,Y0,1760,Y1,"Kubernetes",[],'gray')
h.text((1458,Y0+18),"kustomize base + 4 overlays",font=_f(19),fill=Q)
h.arrow([(670,1357),(502,1357)],"images",(560,1330)); h.arrow([(1130,1357),(1278,1357)],"images",(1172,1330))
h.arrow([(40,1357),(10,1357),(10,247),(38,247)]); h.arrow([(10,952),(38,952)])
h.arrow([(1760,1357),(1790,1357),(1790,952),(1762,952)])
g.d.line([(10,1264+O),(1790,1264+O)],fill=(120,130,145),width=4)
h.text((40,1239),"compose and Kubernetes each run the Ledger Console, the API (steps 1 to 7 and 9) and the statements consumer (step 8)",font=_f(18),fill=Q)

h.foot(1420,"1 validate  •  2 idempotency  •  3 transition  •  4 post balanced journal  •  5 event + outbox  •  6 store response  •  7 relay  •  8 statements  •  9 settle",
       "Money is integer minor units (USD, EUR, INR, GBP); fee = round-half-even(amount x bps / 10000) + fixed, kept on capture, not returned on refund",
       "20 concurrent identical requests: one payment, one transaction (memory and Postgres)",
       "Synthetic data only. 368 offline tests (320 unit, 6 regression, 42 UI), 27 integration tests and 12 browser tests pass.")

# compose and Kubernetes also run the gateway, the page's server and Keycloak; the gateway keeps its sessions in Redis.
g.arrow([(10,247+O),(10,457),(38,457)]); g.arrow([(10,457),(10,330),(640,330),(640,307)])
g.arrow([(1790,952+O),(1790,237),(1762,237)])
g.arrow([(1130,280),(1180,280),(1180,335),(1826,335),(1826,717+O),(1762,717+O)],"sessions",(1690,640+O-24),both=True)
g.arrow([(1410,525),(1410,556),(170,556),(170,178+O)],"allowed calls only",(1240,559))
g.key([('blue','UI, API and Postgres'),('teal','idempotency check, reconciler'),('purp','state machine, Kafka relay, topic and consumer'),
       ('amber','rows written for the payment'),('green','sign-in, stored response, report'),('red','Redis'),
       ('gray','processor stand-in, merchants\' systems, the page\'s server, in-memory store, settlement file, deployment'),('band','one layer')],
      [('solid','call or data (from deployment: what it builds or runs), in the arrow\'s direction'),('both','request and answer'),('dash','only when DATABASE_URL is unset')])
g.save(sys.argv[1])
