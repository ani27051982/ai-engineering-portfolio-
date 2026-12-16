import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
g=D(1800,1300,"Model Serving: shadow, canary, promote, roll back","Python • FastAPI • scikit-learn • MLflow optional • one POST /predict call, then the release steps")
g.band("Request path",140,320,0); g.band("Second version (shadow or canary)",340,560,1); g.band("Compare and release",580,780,0); g.band("Training pipeline",800,1005,1)
Y0,Y1=170,305
g.box(40,Y0,310,Y1,"Client",["POST /predict","features + request id"],'gray')
g.box(370,Y0,740,Y1,"Gateway router",["mode: off, shadow or canary;","canary share by SHA-256","of the routing key"],'blue',w=4,step=1)
g.box(800,Y0,1170,Y1,"Production model",["serves the caller","(off, shadow, and the","rest of canary traffic)"],'blue',step=2)
g.box(1230,Y0,1760,Y1,"Response",["prediction, probability,","model version, route:","production, shadow or canary"],'green',w=4)
g.arrow([(310,237),(368,237)]); g.arrow([(740,237),(798,237)]); g.arrow([(1170,237),(1228,237)])
Y0,Y1=380,535
g.box(370,Y0,740,Y1,"Candidate model",["shadow: scores a copy after","the response, logged only;","canary: serves its share"],'purp',w=4,step=3)
g.box(800,Y0,1170,Y1,"Prediction log",["both versions, paired","by request id; in memory,","10,000 entries"],'amber',step=4)
g.box(1230,Y0,1760,Y1,"Metrics",["GET /metrics (Prometheus)","and GET /health"],'gray')
g.arrow([(555,305),(555,378)],"shadow copy or canary share",(567,322),dash=True)
g.arrow([(740,457),(798,457)]); g.arrow([(985,305),(985,378)],"logged",(997,322))
g.arrow([(1170,457),(1228,457)])
Y0,Y1=615,765
g.box(40,Y0,450,Y1,"Compare",["GET /admin/compare: agreement,","probability delta, latency","p50 and p95, error rate"],'teal',step=5)
g.box(510,Y0,980,Y1,"Promotion gates",["100+ samples, 90%+ agreement,","errors 1% or less, mean delta","0.15 or less, AUC drop 0.01 max"],'red',step=6)
g.box(1040,Y0,1390,Y1,"Promote",["POST /admin/promote:","candidate becomes","production; 409 if gates fail"],'green',step=7)
g.box(1450,Y0,1760,Y1,"Roll back",["POST /admin/rollback:","restores the previous","production in one call"],'amber',step=8)
g.arrow([(985,535),(985,568),(300,568),(300,613)],"paired results",(640,540))
g.arrow([(450,690),(508,690)]); g.arrow([(980,690),(1038,690)],"pass",(990,658))
Y0,Y1=835,990
g.box(40,Y0,450,Y1,"Run it",["make pipeline, or the","Airflow DAG","(retrain_dag.py)"],'gray')
g.box(510,Y0,980,Y1,"Train",["logistic regression or","random forest (scikit-learn),","held-out ROC AUC saved"],'purp')
g.box(1040,Y0,1390,Y1,"Model registry",["local files by default,","MLflow when configured;","keeps production history"],'purp',w=4)
g.box(1450,Y0,1760,Y1,"Start shadow",["POST /admin/router","puts the new version","in shadow mode"],'gray')
g.arrow([(450,912),(508,912)]); g.arrow([(980,912),(1038,912)],"register",(984,852)); g.arrow([(1390,912),(1448,912)])
g.arrow([(1150,765),(1150,833)],"set production",(1162,790))
g.arrow([(1605,765),(1605,800),(1330,800),(1330,833)],"restore previous",(1400,770))
g.foot(1030,"1 route  •  2 production serves  •  3 candidate scores (shadow or canary)  •  4 log both  •  5 compare  •  6 gates  •  7 promote  •  8 roll back",
       "Admin endpoints need the X-Admin-Token header  •  router state can persist to a file  •  Kubernetes and KServe manifests in k8s/",
       "Releases are gated: a candidate is promoted only when every gate passes, and rollback is one call",
       "Demo model trained on scikit-learn's public breast cancer dataset. Runs locally with Docker Compose. 59 automated tests.")
g.save(sys.argv[1])
