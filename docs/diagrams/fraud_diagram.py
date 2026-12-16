import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
g=D(1800,1300,"Real-time Fraud Decisioning: transaction to decision","Java 21 • Spring Boot 3.4 • Python training • one POST /v1/transactions/score call, step by step")
g.band("Request path",140,320,0); g.band("Decision path",340,560,1); g.band("Records, review and replay",580,780,0); g.band("Offline training (Python)",800,980,1)
Y0,Y1=170,305
g.box(40,Y0,310,Y1,"Client",["POST /v1/transactions/","score"],'gray')
g.box(370,Y0,680,Y1,"REST API",["validates the request,","400 on bad input"],'blue',step=1)
g.box(740,Y0,1050,Y1,"Idempotency",["transactionId seen?","return stored decision"],'teal',step=2)
g.box(1110,Y0,1420,Y1,"Feature store",["velocity 1h and 24h, device,","country; memory or Redis"],'purp',step=3)
g.box(1480,Y0,1750,Y1,"Model scorer",["logistic regression,","50 ms time budget"],'blue',w=4,step=4)
for a,b in [(310,368),(680,738),(1050,1108),(1420,1478)]: g.arrow([(a,237),(b,237)])
Y0,Y1=380,535
g.box(1480,Y0,1750,Y1,"Rules engine",["hard rules: blocked","country, over 10,000;","then score bands"],'red',step=5)
g.box(1050,Y0,1420,Y1,"Decision",["APPROVE, REVIEW or","DECLINE, with reason codes"],'blue',w=4,step=6)
g.box(560,Y0,990,Y1,"Record",["append to event log,","update stats,","REVIEW goes to the queue"],'amber',step=7)
g.box(40,Y0,500,Y1,"Response",["decision, score, reasons,","model version, latency,","fallbackUsed"],'green',w=4)
g.arrow([(1615,305),(1615,378)],"score + reasons",(1462,322))
for a,b in [(1480,1422),(1050,992),(560,502)]: g.arrow([(a,457),(b,457)])
g.arrow([(820,305),(820,345),(270,345),(270,378)],"seen before: same decision returned, no new scoring",(330,318))
# row C
Y0,Y1=615,765
g.box(1480,Y0,1750,Y1,"Rules-only fallback",["review over 2,000 or","more than 5 an hour;","fallbackUsed = true"],'gray')
g.arrow([(1750,280),(1772,280),(1772,690),(1752,690)],"model error or timeout",(1500,585),dash=True)
g.arrow([(1480,690),(1440,690),(1440,560),(1235,560),(1235,537)],None)
g.box(1050,Y0,1420,Y1,"Review queue",["REVIEW cases,","GET /v1/reviews,","POST .../resolve"],'amber')
g.box(560,Y0,990,Y1,"Event log",["append only; POST","/v1/admin/replay rebuilds","features; Kafka (kafka profile)"],'gray')
g.box(40,Y0,500,Y1,"Stats",["GET /v1/stats:","decision counts,","latency p50 and p95"],'gray')
g.arrow([(700,535),(700,613)]); g.arrow([(900,535),(900,560),(1110,560),(1110,613)])
g.arrow([(620,535),(620,575),(420,575),(420,613)])
g.arrow([(990,700),(1010,700),(1010,330),(1290,330),(1290,307)],"replay",(1100,307),dash=True)
# row D
Y0,Y1=840,965
g.box(40,Y0,500,Y1,"Synthetic data",["seeded generator,","no real customer data"],'gray')
g.box(560,Y0,990,Y1,"Train and compare",["logistic regression,","gradient boosting compared"],'purp')
g.box(1050,Y0,1420,Y1,"fraud_model.json",["weights, scaling, threshold,","parity samples"],'purp',w=4)
g.box(1480,Y0,1750,Y1,"Service startup",["loads the model,","parity checked"],'gray')
for a,b in [(500,558),(990,1048),(1420,1478)]: g.arrow([(a,902),(b,902)])
g.foot(1000,"1 validate  •  2 idempotency  •  3 features  •  4 score  •  5 rules  •  6 decide  •  7 record (log, stats, review queue)",
       "Admin: POST /v1/admin/replay  •  GET /v1/admin/events  •  GET /v1/admin/features/{accountId}  •  fault injection off by default",
       "Never blocks on the model: if scoring fails or runs past 50 ms, the rules decide and the response says so",
       "Built on synthetic data only. Runs in memory by default; Redis and Kafka switch on with their Spring profiles. 42 automated tests (36 Java, 6 Python).")
g.save(sys.argv[1])
