# Draws the architecture diagram PNG for the real-time fraud decisioning
# project.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
_f=__import__('dlib').f; Q=(75,85,99)
g=D(1800,2060,"Real-time Fraud Decisioning: transaction to decision to Kafka","Java 21 • Spring Boot 4.2 • PostgreSQL 16 • Redis 7 • Kafka (KRaft) • Angular • Keycloak • Python • Kubernetes")
# A band with the way in stands above the original layout: every y from 150 on moves down by DY. The unshifted
# functions draw that band; they move whatever is below it down by E.
DY,E=200,120
# The training and deployment bands sit a little further down still, to leave room for the connecting lines.
def sy(y): return y if y<150 else y+DY if y<1236 else y+DY+20 if y<1415 else y+DY+60
_box,_arrow,_band,_foot=g.box,g.arrow,g.band,g.foot
g.box=lambda x0,y0,x1,y1,*a,**k: _box(x0,sy(y0),x1,sy(y1),*a,**k)
g.band=lambda n,y0,y1,i: _band(n,sy(y0),sy(y1),i)
g.foot=lambda y,*a: _foot(sy(y),*a)
def _shift_arrow(pts,label=None,lp=None,**k):
    return _arrow([(x,sy(y)) for x,y in pts],label,(lp[0],sy(lp[1])) if lp else None,**k)
g.arrow=_shift_arrow
def ab(y): return y if y<250 else y+E
def _abs(pts,label=None,lp=None,**k):
    return _arrow([(x,ab(y)) for x,y in pts],label,(lp[0],ab(lp[1])) if lp else None,**k)
_band("Way in: people and the card switch sign in, and only the gateway reaches the UI and the API",140,322,1)
_band("",330,sy(320),0); g.d.text((620,338),"Request path: POST /v1/transactions/score (API process)",font=_f(18,True),fill=Q)
g.band("Decision path",340,560,1)
g.band("",580,805,0); g.d.text((80,sy(588)),"Data stores (DATABASE_URL, REDIS_URL); otherwise in memory",font=_f(18,True),fill=Q)
g.band("Kafka (KAFKA_BOOTSTRAP_SERVERS)",820,1235,1)
g.band("Offline training (Python)",1236,1400,0)
g.band("Deployment",1420,1530,1)

# request path
for x0,x1,n,t,c in [(40,400,"Fraud Operations",["Angular UI: pages by role"],'blue'),(520,900,"Sign-in gateway",["session, limits, token"],'purp'),
                    (1020,1320,"Card switch",["sends payments only"],'gray'),(1440,1760,"Keycloak",["accounts, four roles"],'purp')]:
    _box(x0,172,x1,258,n,t,c,w=4 if n=="Sign-in gateway" else 3)
_arrow([(400,215),(518,215)],"/api",(430,189)); _arrow([(1020,215),(902,215)],"/api",(936,189))
_arrow([(840,258),(840,300),(1600,300),(1600,260)],"sign-in, renewal",(1150,275))
_arrow([(580,258),(580,352),(175,352),(175,368)],"calls + the caller's token",(200,327))
Y0,Y1=170,305
g.box(40,Y0,310,Y1,"Sign-in check",["token, then the role","for this route:","401 or 403"],'red')
g.box(370,Y0,680,Y1,"REST API",["validates the request,","400 on bad input"],'blue',step=1)
g.box(740,Y0,1064,Y1,"Idempotency",["in-flight map, then","Redis SET NX EX 24 h,","then Postgres key"],'teal',step=2)
g.box(1110,Y0,1420,Y1,"Feature store",["velocity 1h and 24h,","device and country;","Redis or memory"],'purp',step=3)
g.box(1480,Y0,1735,Y1,"Model scorer",["logistic regression,","50 ms time budget"],'blue',w=4,step=4)
for a,b in [(310,368),(680,738),(1064,1108),(1420,1478)]: g.arrow([(a,237),(b,237)])

# decision path
Y0,Y1=380,535
g.box(1480,Y0,1735,Y1,"Rules engine",["hard rules: blocked","country, over 10,000;","then score bands"],'red',step=5)
g.box(1080,Y0,1420,Y1,"Decision",["APPROVE, REVIEW or","DECLINE, with reason codes"],'blue',w=4,step=6)
g.box(560,Y0,990,Y1,"Store",["one Postgres transaction:","decision, review case if","REVIEW, outbox event"],'amber',w=4,step=7)
g.box(40,Y0,500,Y1,"Response",["decision, score, reasons,","model version, latency,","fallbackUsed"],'green',w=4)
g.arrow([(1615,305),(1615,378)],"score + reasons",(1462,322))
for a,b in [(1480,1422),(1080,992),(560,502)]: g.arrow([(a,457),(b,457)])
g.arrow([(820,305),(820,345),(270,345),(270,378)],"seen before: same decision returned, no new scoring",(330,318))

# data stores
Y0,Y1=615,790
g.box(40,Y0,500,Y1,"In memory (default)",["no services needed: event log,","review queue, features, stats;","replay reads the event log;","same API, same tests"],'gray')
g.box(560,Y0,990,Y1,"PostgreSQL 16",["decisions, review_cases, outbox,","processed_events, case_notifications;","Flyway V1 to V4; replay reads it;","down: 503, not ready"],'blue',w=4)
g.box(1080,Y0,1420,Y1,"Redis 7, DB 2",["prefix fraud:","acct:<id>:* TTL 7 days","idem, snap:<tx> TTL 24 h","down: 503, not ready"],'red')
g.box(1480,Y0,1735,Y1,"Rules fallback",["review: over 2,000;","over 5 an hour; new","device and country;","fallbackUsed = true"],'gray')
g.arrow([(1735,280),(1759,280),(1759,700),(1737,700)],"model error or timeout",(1500,586),dash=True)
g.arrow([(1480,700),(1446,700),(1446,560),(1235,560),(1235,537)],None)
g.arrow([(775,535),(775,613)])
g.arrow([(990,660),(1014,660),(1014,356),(1265,356),(1265,307)],"replay",(1281,318),dash=True)
_abs([(1044,387),(1044,760),(1078,760)],"seen ids",(960,392),both=True)
_abs([(1044,413),(1135,413),(1135,387)],"features",(1150,392))
_abs([(600,615),(600,648),(60,648),(60,693)],"when DATABASE_URL is unset",(76,624),dash=True)

# kafka
Y0,Y1=875,1015
g.box(40,Y0,400,Y1,"Outbox relay",["advisory lock: one relay;","rows in id order; acks=all,","idempotent producer"],'amber',step=8)
g.box(460,Y0,800,Y1,"fraud.decisions",["3 partitions, key accountId;","headers: event id, type,","schema version, tx id"],'teal',w=4)
g.box(860,Y0,1260,Y1,"fraud-review-notifier",["manual ack after commit;","3 retries, backoff 200 ms x2;","processed_events dedupe"],'blue',w=4)
g.box(1320,Y0,1760,Y1,"Case projection",["REVIEW opens a case,","REVIEW_RESOLVED closes it;","GET /v1/cases"],'green')
g.arrow([(700,790),(700,858),(220,858),(220,873)],"unpublished rows",(714,816))
g.arrow([(400,945),(458,945)]); g.arrow([(800,945),(858,945)]); g.arrow([(1260,945),(1318,945)])
Y0,Y1=1055,1195
g.box(40,Y0,400,Y1,"fraud.review-resolutions",["analyst verdicts,","key transactionId,","JSON Schema v1"],'teal')
g.box(460,Y0,800,Y1,"Resolutions consumer",["group fraud-review-resolutions;","resolves the review, adds","its event to the outbox"],'blue')
g.box(860,Y0,1260,Y1,"*.DLT topics",["same partition number;","schema breaks, bad JSON,","conflicts; error headers"],'red')
g.box(1320,Y0,1760,Y1,"Broker down",["scoring unaffected; events","wait in the outbox; relay","retries; lag 0 after drain"],'gray')
g.arrow([(400,1125),(458,1125)]); g.arrow([(800,1125),(858,1125)])
g.arrow([(1060,1015),(1060,1053)],"after retries, or at once",(1074,1022))
_abs([(40,1062),(30,1062),(30,1303),(1540,1303),(1540,1277)],"broker unreachable",(1345,1280),dash=True)

# training
Y0,Y1=1270,1385
g.box(40,Y0,500,Y1,"Synthetic data",["seeded generator,","no real customer data"],'gray')
g.box(560,Y0,990,Y1,"Train and compare",["logistic regression,","gradient boosting compared"],'purp')
g.box(1050,Y0,1420,Y1,"fraud_model.json",["weights, scaling, threshold,","parity samples"],'purp',w=4)
g.box(1480,Y0,1735,Y1,"Service startup",["loads the model,","parity checked"],'gray')
for a,b in [(500,558),(990,1048),(1420,1478)]: g.arrow([(a,1327),(b,1327)])
_abs([(1735,1427),(1790,1427),(1790,290),(1737,290)],"model loaded at startup",(1566,1344))

# deployment: compose and Kubernetes both start the containers, joined by one line that runs up the left margin
Y0,Y1=1452,1520
g.box(40,Y0,560,Y1,"compose",[],'gray')
g.d.text((182,sy(Y0)+18),"way in, UI, API, worker, data stores",font=_f(19),fill=Q)
g.box(690,Y0,1150,Y1,"Docker",[],'gray')
g.d.text((810,sy(Y0)+18),"4 images, none runs as root",font=_f(19),fill=Q)
g.box(1262,Y0,1760,Y1,"Kubernetes",[],'gray')
g.d.text((1440,sy(Y0)+18),"kustomize: kind, EKS, AKS, GKE",font=_f(19),fill=Q)
_abs([(690,1626),(562,1626)],"images",(600,1599)); _abs([(1150,1626),(1260,1626)],"images",(1174,1599))
_abs([(40,1626),(10,1626),(10,216),(38,216)]); _abs([(10,1012),(38,1012)])
_abs([(530,1536),(530,1326),(630,1326),(630,1277)])
g.d.line([(10,1536+E),(1520,1536+E),(1520,1592+E)],fill=(120,130,145),width=4,joint='curve')
g.d.text((546,1511+E),"compose and Kubernetes run the way in, the UI, the API (steps 1 to 8) and the worker (both consumers)",font=_f(18),fill=Q)

g.foot(1550,"1 validate  •  2 idempotency  •  3 features  •  4 score  •  5 rules  •  6 decide  •  7 store decision and outbox event  •  8 relay to Kafka",
       "One image, two processes: the API (scoring, reviews, cases, outbox relay) and the worker (both consumer groups)  •  fault injection off by default",
       "A decision and its event commit together; Kafka gets each event at least once, in order per account",
       "Synthetic data only. 231 offline tests (164 Java, 13 Python, 54 web UI), 37 with Postgres, Redis and Kafka, 12 in a browser.")
g.arrow=_arrow
g.key([('blue','UI, API steps, Postgres, Kafka consumers'),('teal','idempotency check, Kafka topics'),('purp','gateway, Keycloak, feature store, model training'),
       ('red','sign-in check, rules engine, Redis, dead-letter topics'),('amber','decision store step, outbox relay'),('green','response, case projection'),
       ('gray','card switch, in-memory store, fallbacks, training data, startup, deployment'),('band','one layer')],
      [('solid','call or data (from deployment: what it builds or runs), in the arrow\'s direction'),('both','read and write'),
       ('dash','only in the case named beside it')])
g.save(sys.argv[1])
