# Draws the architecture diagram PNG for the model serving project: shadow,
# canary, promote and roll back.
#
# Author: Animesh Kumar Dubey

import sys; from PIL import Image, ImageDraw; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
_f=__import__('dlib').f
DY=210  # height of the web UI band added on top; everything below it is drawn shifted down by DY


class _Shifted:
    """Wraps the ImageDraw of D and moves every y coordinate down by DY (dlib stays unchanged)."""
    def __init__(self, d, dy): self._d, self._dy = d, dy
    def _xy(self, xy):
        if len(xy) == 4 and all(isinstance(v, (int, float)) for v in xy):
            return (xy[0], xy[1] + self._dy, xy[2], xy[3] + self._dy)
        if len(xy) == 2 and all(isinstance(v, (int, float)) for v in xy):
            return (xy[0], xy[1] + self._dy)
        return [self._xy(p) for p in xy]
    def rounded_rectangle(self, xy, *a, **k): return self._d.rounded_rectangle(self._xy(xy), *a, **k)
    def ellipse(self, xy, *a, **k): return self._d.ellipse(self._xy(xy), *a, **k)
    def text(self, xy, *a, **k): return self._d.text(self._xy(xy), *a, **k)
    def line(self, xy, *a, **k): return self._d.line(self._xy(xy), *a, **k)
    def polygon(self, xy, *a, **k): return self._d.polygon(self._xy(xy), *a, **k)
    def __getattr__(self, name): return getattr(self._d, name)


g=D(1800,1855+DY,"Model Serving: shadow, canary, promote, roll back","Python • FastAPI • scikit-learn • PostgreSQL • Redis • Kafka • Docker • Kubernetes • offline mode: local files and memory")
# web UI band (unshifted)
g.band("Operators: Release Control web UI (frontend/, Streamlit)",140,330,1)
Y0,Y1=172,315
g.box(40,Y0,300,Y1,"Operator",["release manager","or on-call engineer","in a browser (HTTPS)"],'gray')
g.box(360,Y0,1170,Y1,"Release Control UI",["Streamlit on :8501: overview, canary and shadow, model versions,","prediction playground; promote and roll back via the admin API;","admin token kept in the browser session, reads cached 5 s"],'blue',w=4)
g.box(1230,Y0,1760,Y1,"Published by the Ingress",["routes / to the UI only; the UI calls","the gateway inside the cluster, so","the admin API is not exposed"],'gray')
g.arrow([(300,243),(358,243)])
g.arrow([(1228,243),(1172,243)])
g.d=_Shifted(g.d,DY)

g.band("Request path: stateless gateway replicas",140,330,0)
g.band("Candidate and Kafka log",350,650,1)
g.band("Shared state",670,900,0)
g.band("Compare and release",920,1180,1)
g.band("Training pipeline and seed job",1230,1475,0)
g.band("Deployment (not run here: no Docker daemon or cluster)",1495,1600,1)

# request path
Y0,Y1=172,315
g.box(40,Y0,300,Y1,"Client",["POST /predict, features;","its id picks the bucket"],'gray')
g.box(360,Y0,760,Y1,"Gateway replicas",["gw-a, gw-b, ... (HPA 2 to 6);","SHA-256 of the caller's id;","router state cached 2 s"],'blue',w=4,step=1)
g.box(820,Y0,1170,Y1,"Production model",["serves the caller","(off, shadow, and the","rest of canary traffic)"],'blue',step=2)
g.box(1230,Y0,1760,Y1,"Response",["prediction, probability,","model version, route:","production, shadow or canary"],'green',w=4)
g.arrow([(300,243),(358,243)]); g.arrow([(760,243),(818,243)]); g.arrow([(1170,243),(1228,243)])
# UI to gateway, drawn here so the request band does not cover it (shifted coordinates)
g.arrow([(640,315-DY),(640,170)],"HTTP /admin/*, /predict (X-Admin-Token)",(652,315-DY+6))

# second version and the log
Y0,Y1=380,520
g.box(360,Y0,760,Y1,"Candidate model",["shadow: scores a copy on its","own threads, logged only;","canary: serves its share"],'purp',w=4,step=3)
g.box(820,Y0,1250,Y1,"model-serving.predictions",["prediction.logged, 6 partitions,","key = id of the call; acks=all,","idempotent, never blocks"],'teal',w=4,step=4)
g.box(1310,Y0,1760,Y1,"Log consumer group",["python -m app.log_consumer;","batch insert, then commit;","waits out an outage"],'blue',w=4,step=5)
g.box(820,545,1250,635,"predictions.dlq",["poison or rejected rows + error headers"],'red')
g.arrow([(560,315),(560,378)],"shadow copy or canary share",(572,330),dash=True)
g.arrow([(760,450),(818,450)])
g.arrow([(995,315),(995,378)],"served and mirror records",(1007,330))
g.arrow([(1250,450),(1308,450)],"poll",(1258,418))
g.arrow([(1330,520),(1330,590),(1252,590)])
g.d.text((40,392),"Without Kafka:",font=_f(17,True),fill=(75,85,99))
g.d.text((40,416),"a background writer",font=_f(17),fill=(75,85,99))
g.d.text((40,440),"in each gateway inserts",font=_f(17),fill=(75,85,99))
g.d.text((40,464),"into Postgres directly",font=_f(17),fill=(75,85,99))

# shared state
Y0,Y1=700,885
g.box(40,Y0,560,Y1,"Redis 7 (DB 3, prefix msg:)",["msg:router:<model>: candidate, mode,","canary %, comparison window id","pub/sub: change reaches every replica","msg:lock:release:<model>: SET NX PX","down: route on the last state seen"],'red')
g.box(620,Y0,1760,Y1,"PostgreSQL 16: system of record (DATABASE_URL)",["registered_models: production pointer and rollback stack","model_versions: metrics and params as JSONB, artifact bytea or file path + SHA-256","model_release_audit: every register, promote and rollback with its evidence","prediction_log: unique (model, window, request id, version); report in SQL","numbered SQL migrations under an advisory lock; psycopg connection pool"],'blue',w=4)
g.arrow([(362,290),(330,290),(330,698)],None,None,both=True)
g.d.text((205,560),"router state,",font=_f(17),fill=(75,85,99))
g.d.text((205,584),"pub/sub, lock",font=_f(17),fill=(75,85,99))
g.arrow([(1535,520),(1535,698)],"ON CONFLICT DO NOTHING",(1268,618))

# compare and release
Y0,Y1=950,1085
g.box(40,Y0,450,Y1,"Compare",["GET /admin/compare on any","replica: agreement, delta,","p50, p95, errors in SQL"],'teal',step=6)
g.box(510,Y0,980,Y1,"Promotion gates",["100+ samples, 90%+ agreement,","errors 1% or less, mean delta","0.15 or less, AUC drop 0.01 max"],'red',step=7)
g.box(1040,Y0,1390,Y1,"Promote",["under the Redis lock:","pointer, audit row,","Redis state, pub/sub"],'green',step=8)
g.box(1450,Y0,1760,Y1,"Roll back",["POST /admin/rollback:","previous production","in one call"],'amber',step=9)
g.arrow([(700,885),(700,908),(330,908),(330,948)],"SQL report",(712,912))
g.arrow([(450,1017),(508,1017)]); g.arrow([(980,1017),(1038,1017)],"pass",(990,985))
g.arrow([(1250,950),(1250,887)],"set production",(1262,905))
g.arrow([(1640,950),(1640,887)],"restore",(1652,905))
g.d.rounded_rectangle((1040,1100,1760,1165),radius=12,outline=(13,148,136),fill=(240,253,250),width=3)
g.d.text((1058,1108),"model-serving.releases (1 partition, key = model name)",font=_f(19,True),fill=(31,41,55))
g.d.text((1058,1136),"model.promoted with the gate evidence, model.rolled_back",font=_f(18),fill=(31,41,55))
g.arrow([(1215,1085),(1215,1098)]); g.arrow([(1605,1085),(1605,1098)])

# training pipeline
Y0,Y1=1260,1458
g.box(40,Y0,450,1350,"Run it",["make pipeline or the Airflow DAG"],'gray')
g.box(40,1368,450,Y1,"Seed job",["train.py --if-empty: v1 and v2"],'gray')
g.box(510,Y0,980,1400,"Train",["logistic regression or","random forest (scikit-learn),","held-out ROC AUC saved"],'purp')
g.box(1040,Y0,1390,Y1,"Model registry",["Postgres with DATABASE_URL,","else local files;","MLflow when configured"],'purp',w=4)
g.box(1450,Y0,1760,Y1,"Start shadow",["POST /admin/router on","any replica; all of","them switch at once"],'gray')
g.arrow([(450,1305),(508,1305)]); g.arrow([(980,1330),(1038,1330)],"register",(972,1236)); g.arrow([(1390,1359),(1448,1359)])
g.arrow([(450,1430),(1038,1430)],"registers both, v1 is production",(600,1434))

# deployment
g.d.text((40,1527),"Docker: multi-stage image, non-root, HEALTHCHECK. Compose: Postgres (pgvector image), Redis, Kafka (KRaft) + topic init,",font=_f(18),fill=(31,41,55))
g.d.text((40,1553),"seed job, gateway-a, gateway-b, log-consumer, release-ui. Kubernetes (kustomize): base = gateway Deployment, HPA, PDB,",font=_f(18),fill=(31,41,55))
g.d.text((40,1575),"log-consumer, seed Job, release-ui, Ingress; overlays/local adds Postgres, Redis and Kafka StatefulSets for kind",font=_f(18),fill=(31,41,55))

g.foot(1620,"1 route  •  2 production serves  •  3 candidate scores  •  4 publish  •  5 write the log  •  6 compare  •  7 gates  •  8 promote  •  9 roll back",
       "Admin endpoints need X-Admin-Token  •  with no DATABASE_URL, REDIS_URL or Kafka it runs as one process with local files and memory",
       "Releases are gated: a candidate is promoted only when every gate passes, and rollback is one call",
       "Demo model on scikit-learn's breast cancer dataset. 272 tests: 225 offline, 47 against local Postgres, Redis and Kafka; web UI: 66 tests.")
g.key([('blue',"UI, gateway, production model, log consumer, Postgres"),('purp',"candidate model, training, model registry"),('teal',"Kafka topics, comparison"),
       ('red',"dead letters, promotion gates, Redis"),('green',"response, promotion"),('amber',"roll back"),
       ('gray',"people, clients, ingress, pipeline start and end"),('band',"layer")],
      [('solid',"request, record or data"),('both',"router state read and written"),('dash',"shadow copy or canary share; what the deployment runs")])
# From here in the coordinates of the page: lines in added white space on the right.
im=Image.new('RGB',(g.img.width+120,g.img.height),'white'); im.paste(g.img,(0,0)); g.img=im; g.d=ImageDraw.Draw(im)
# register_step writes the version and its artifact to the Postgres registry
g.arrow([(1300,1470),(1300,1415),(1810,1415),(1810,1000),(1762,1000)],"version, metrics, artifact",(1312,1419))
# start_shadow_step calls the admin API of any gateway replica
g.arrow([(1760,1569),(1900,1569),(1900,356),(720,356),(720,380)],"POST /admin/router",(1240,333))
# compose and the Kubernetes base run release-ui, the gateways, the log consumer and the seed job
g.arrow([(1780,1757),(1838,1757),(1838,235),(1782,235)],"runs",(1846,1100),dash=True)
for y in (453,660,1650): g.arrow([(1838,y),(1782,y)],dash=True)
g.save(sys.argv[1])
