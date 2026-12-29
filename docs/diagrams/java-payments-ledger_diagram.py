# Draws the architecture diagram PNG for the Java payments ledger project.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
_f=__import__('dlib').f; Q=(75,85,99)
g=D(1800,1700,"Payments Ledger (Java): double-entry journal with idempotent payments","Java 21 • Spring Boot 4.2 • PostgreSQL 16 + Flyway • Redis 7 • Kafka (KRaft) • React UI • Kubernetes")
g.band("Callers and request path: POST /v1/payments, /capture, /void, /refunds (Idempotency-Key required)",140,330,0)
g.band("One Postgres transaction per request",350,580,1)
g.band("",600,810,0); g.d.text((78,608),"Data stores (DATABASE_URL, REDIS_URL); otherwise in memory",font=_f(18,True),fill=Q)
g.band("Kafka (KAFKA_BOOTSTRAP_SERVERS)",830,1050,1)
g.band("Reconciliation: POST /v1/reconciliations (CSV, idempotent by file hash)",1070,1230,0)
g.band("Deployment (not run here: no Docker daemon or cluster)",1290,1400,1)

# request path
Y0,Y1=180,315
g.box(40,Y0,300,Y1,"Web UI",["React + nginx:","payments, ledger,","reconciliation"],'blue')
g.box(360,Y0,640,Y1,"REST API",["Spring MVC, validation,","problem+json errors"],'blue',step=1)
g.box(700,Y0,1060,Y1,"Idempotency",["Redis fast path, then","idempotency_keys row:","replay, 422 reuse, 409 busy"],'teal',step=2)
g.box(1120,Y0,1420,Y1,"State machine",["explicit transition table;","CREATED, AUTHORIZED,","CAPTURED, ...; illegal: 409"],'purp',step=3)
g.box(1480,Y0,1760,Y1,"Processor",["simulated stand-in:","declines by rule,","no network call"],'gray')
for a,b in [(300,358),(640,698),(1060,1118)]: g.arrow([(a,247),(b,247)])
g.arrow([(1420,247),(1478,247)],None,both=True)

# one transaction
Y0,Y1=390,565
g.box(1120,Y0,1760,Y1,"Journal",["postings: debits = credits per currency","(code and a deferred constraint trigger);","balance rows locked in account id order;","append-only: corrections are reversals"],'amber',w=4,step=4)
g.box(580,Y0,1060,Y1,"Payment event + outbox",["payment_events row and outbox row","(topic ledger-java.payment-events.v1,","key payment_id) in the same commit"],'amber',w=4,step=5)
g.box(40,Y0,520,Y1,"Response stored",["key COMPLETED with status and body","in the same commit; 4xx stored and","replayed, 5xx releases the key"],'green',w=4,step=6)
g.arrow([(1270,315),(1270,388)],"authorize, capture, void, refund",(1290,330))
for a,b in [(1120,1062),(580,522)]: g.arrow([(a,477),(b,477)])

# data stores
Y0,Y1=640,795
g.box(40,Y0,520,Y1,"In memory (default)",["no services needed; same","API, same tests, same goldens"],'gray')
g.box(580,Y0,1180,Y1,"PostgreSQL 16 (ledger_java)",["accounts, balances, transactions, postings,","payments, events, outbox, idempotency_keys,","reconciliations, statements; Flyway V1 to V5"],'blue',w=4)
g.box(1240,Y0,1760,Y1,"Redis 7, DB 10",["prefix ledger-java:","completed responses, TTL up to 24 h;","down: falls back to Postgres"],'red')
g.arrow([(820,565),(820,638)])
g.arrow([(58,565),(58,638)],"when DATABASE_URL is unset",(74,576),dash=True)
g.arrow([(1030,315),(1030,366),(1090,366),(1090,603),(1500,603),(1500,638)],"get and store completed responses",(1112,577),both=True)

# kafka
Y0,Y1=870,1035
g.box(40,Y0,520,Y1,"Outbox relay",["scheduled in each API replica;","advisory lock: one publishes;","idempotent producer, acks=all"],'purp',step=7)
g.box(580,Y0,1180,Y1,"ledger-java.payment-events.v1",["3 partitions, keyed by payment_id;","after 3 retries a record goes to","ledger-java.payment-events.v1.dlt"],'purp',w=4)
g.box(1240,Y0,1760,Y1,"Statements consumer",["group ledger-java.merchant-statements;","daily merchant statements, dedup by","processed_events; ack after commit"],'purp',step=8)
g.arrow([(640,795),(640,820),(470,820),(470,868)],"unpublished outbox rows",(240,797))
g.arrow([(520,952),(578,952)]); g.arrow([(1180,952),(1238,952)])
g.arrow([(1500,868),(1500,820),(1222,820),(1222,745),(1182,745)],"daily statements, event ids",(1518,826))

# reconciliation
Y0,Y1=1105,1215
g.box(40,Y0,520,Y1,"Settlement file",["processor_ref, payment_id, amount,","currency, status, settled_at"],'gray')
g.box(580,Y0,1180,Y1,"Reconciler",["matched rows settle: debit bank:settlement,","credit cash:clearing; same file: same report"],'teal',step=9)
g.box(1240,Y0,1760,Y1,"Report",["matched, amount / currency mismatch,","missing either side, duplicate, already settled"],'green')
g.arrow([(520,1160),(578,1160)]); g.arrow([(1180,1160),(1238,1160)])
g.arrow([(1100,1105),(1100,1060),(1200,1060),(1200,820),(1100,820),(1100,797)],"settles payments, stores the report",(1216,1050))

# deployment: compose and Kubernetes both start the containers, joined by one line that runs up both margins
Y0,Y1=1325,1390
g.box(40,Y0,500,Y1,"compose",[],'gray')
g.d.text((182,Y0+18),"API, worker, UI, stores",font=_f(19),fill=Q)
g.box(670,Y0,1130,Y1,"Docker",[],'gray')
g.d.text((790,Y0+18),"JRE and nginx images, non-root",font=_f(19),fill=Q)
g.box(1280,Y0,1760,Y1,"Kubernetes",[],'gray')
g.d.text((1458,Y0+18),"kustomize base + 4 overlays",font=_f(19),fill=Q)
g.arrow([(670,1357),(502,1357)],"images",(560,1330)); g.arrow([(1130,1357),(1278,1357)],"images",(1172,1330))
g.arrow([(40,1357),(10,1357),(10,247),(38,247)]); g.arrow([(10,952),(38,952)])
g.arrow([(1760,1357),(1790,1357),(1790,952),(1762,952)])
g.d.line([(10,1264),(1790,1264)],fill=(120,130,145),width=4)
g.d.text((40,1239),"compose and Kubernetes each run the web UI, the API (steps 1 to 7 and 9) and the statements worker (step 8)",font=_f(18),fill=Q)

g.foot(1420,"1 validate  •  2 idempotency  •  3 transition  •  4 post balanced journal  •  5 event + outbox  •  6 store response  •  7 relay  •  8 statements  •  9 settle",
       "Money is integer minor units (USD, EUR, INR, GBP); fee = round-half-even(amount x bps / 10000) + fixed, kept on capture, not returned on refund",
       "20 concurrent identical requests: one payment, one transaction (memory and Postgres)",
       "Synthetic data only. 154 offline tests (114 unit, 4 regression, 36 web UI); 19 integration tests (Postgres, Redis, Kafka) pass.")
g.key([('blue','UI, API and Postgres'),('teal','idempotency check, reconciler'),('purp','state machine, Kafka relay, topic and consumer'),
       ('amber','rows written for the payment'),('green','stored response, report'),('red','Redis'),
       ('gray','processor stand-in, in-memory store, settlement file, deployment'),('band','one layer')],
      [('solid','call or data (from deployment: what it builds or runs), in the arrow\'s direction'),('both','request and answer'),('dash','only when DATABASE_URL is unset')])
g.save(sys.argv[1])
