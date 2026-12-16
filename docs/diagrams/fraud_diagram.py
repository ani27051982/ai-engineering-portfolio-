import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
_f=__import__('dlib').f; Q=(75,85,99)
g=D(1800,1800,"Real-time Fraud Decisioning: transaction to decision to Kafka","Java 21 • Spring Boot 3.4 • PostgreSQL 16 • Redis 7 • Kafka (KRaft) • Python training • Docker • Kubernetes")
g.band("Request path: POST /v1/transactions/score (API process)",140,320,0)
g.band("Decision path",340,560,1)
g.band("Data stores (DATABASE_URL, REDIS_URL); otherwise in memory",580,805,0)
g.band("Kafka (KAFKA_BOOTSTRAP_SERVERS)",820,1215,1)
g.band("Offline training (Python)",1235,1400,0)
g.band("Deployment (not run here: no Docker daemon or cluster)",1420,1530,1)

# request path
Y0,Y1=170,305
g.box(40,Y0,310,Y1,"Client",["POST /v1/transactions/","score"],'gray')
g.box(370,Y0,680,Y1,"REST API",["validates the request,","400 on bad input"],'blue',step=1)
g.box(740,Y0,1050,Y1,"Idempotency",["in-flight map, then","Redis SET NX EX 24 h,","then Postgres key"],'teal',step=2)
g.box(1110,Y0,1420,Y1,"Feature store",["velocity 1h and 24h,","device and country;","Redis or memory"],'purp',step=3)
g.box(1480,Y0,1750,Y1,"Model scorer",["logistic regression,","50 ms time budget"],'blue',w=4,step=4)
for a,b in [(310,368),(680,738),(1050,1108),(1420,1478)]: g.arrow([(a,237),(b,237)])

# decision path
Y0,Y1=380,535
g.box(1480,Y0,1750,Y1,"Rules engine",["hard rules: blocked","country, over 10,000;","then score bands"],'red',step=5)
g.box(1050,Y0,1420,Y1,"Decision",["APPROVE, REVIEW or","DECLINE, with reason codes"],'blue',w=4,step=6)
g.box(560,Y0,990,Y1,"Store",["one Postgres transaction:","decision, review case if","REVIEW, outbox event"],'amber',w=4,step=7)
g.box(40,Y0,500,Y1,"Response",["decision, score, reasons,","model version, latency,","fallbackUsed"],'green',w=4)
g.arrow([(1615,305),(1615,378)],"score + reasons",(1462,322))
for a,b in [(1480,1422),(1050,992),(560,502)]: g.arrow([(a,457),(b,457)])
g.arrow([(820,305),(820,345),(270,345),(270,378)],"seen before: same decision returned, no new scoring",(330,318))

# data stores
Y0,Y1=615,790
g.box(40,Y0,500,Y1,"In memory (default)",["no services needed: event log,","review queue, features, stats;","replay reads the event log;","same API, same tests"],'gray')
g.box(560,Y0,990,Y1,"PostgreSQL 16",["decisions, review_cases, outbox,","processed_events, case_notifications;","Flyway V1 and V2; replay reads it;","down: 503, not ready"],'blue',w=4)
g.box(1050,Y0,1420,Y1,"Redis 7, DB 2",["prefix fraud:","acct:<id>:* TTL 7 days","idem:<tx> TTL 24 h","down: 503, not ready"],'red')
g.box(1480,Y0,1750,Y1,"Rules fallback",["review over 2,000 or","more than 5 an hour;","fallbackUsed = true"],'gray')
g.arrow([(1750,280),(1772,280),(1772,700),(1752,700)],"model error or timeout",(1500,586),dash=True)
g.arrow([(1480,700),(1446,700),(1446,560),(1235,560),(1235,537)],None)
g.arrow([(775,535),(775,613)])
g.arrow([(990,660),(1020,660),(1020,330),(1265,330),(1265,307)],"replay",(1100,307),dash=True)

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

# training
Y0,Y1=1270,1385
g.box(40,Y0,500,Y1,"Synthetic data",["seeded generator,","no real customer data"],'gray')
g.box(560,Y0,990,Y1,"Train and compare",["logistic regression,","gradient boosting compared"],'purp')
g.box(1050,Y0,1420,Y1,"fraud_model.json",["weights, scaling, threshold,","parity samples"],'purp',w=4)
g.box(1480,Y0,1750,Y1,"Service startup",["loads the model,","parity checked"],'gray')
for a,b in [(500,558),(990,1048),(1420,1478)]: g.arrow([(a,1327),(b,1327)])

# deployment
Y0,Y1=1452,1520
g.box(40,Y0,560,Y1,"Docker",[],'gray')
g.d.text((180,Y0+18),"multi-stage, non-root, HEALTHCHECK",font=_f(19),fill=Q)
g.box(620,Y0,1160,Y1,"compose",[],'gray')
g.d.text((770,Y0+18),"API, worker, pgvector, redis, kafka",font=_f(19),fill=Q)
g.box(1220,Y0,1760,Y1,"Kubernetes",[],'gray')
g.d.text((1400,Y0+18),"kustomize base + kind overlay",font=_f(19),fill=Q)

g.foot(1550,"1 validate  •  2 idempotency  •  3 features  •  4 score  •  5 rules  •  6 decide  •  7 store decision and outbox event  •  8 relay to Kafka",
       "One image, two processes: the API (scoring, reviews, cases, outbox relay) and the worker (both consumer groups)  •  fault injection off by default",
       "A decision and its event commit together; Kafka gets each event at least once, in order per account",
       "Synthetic data only. 72 offline tests (66 Java, 6 Python); 19 integration tests against local Postgres, Redis and Kafka pass.")
g.save(sys.argv[1])
