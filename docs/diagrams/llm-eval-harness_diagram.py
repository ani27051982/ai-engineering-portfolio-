# Draws the architecture diagram PNG for the LLM eval harness: suites, judges,
# regression gate and Kafka mode.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f
g=D(1800,2462,"LLM Eval Harness: agents, judges and a CI regression gate","Python • pydantic • httpx • confluent-kafka • psycopg 3 (Postgres) • redis-py • thread pool, or coordinator and workers over Kafka")
g.band("Run a suite",140,320,0); g.band("Agent under test (target)",374,594,1); g.band("Score each trial",614,814,0); g.band("Report and gate",834,1039,1)
g.band("Distributed mode: --transport kafka (memory: same code, in-memory bus)",1059,1479,0)
g.band("Data stores",1539,1829,1)
g.band("Web UI: Eval Dashboard (frontend/, separate image) over the read-only API",1859,2059,0)
Y0,Y1=170,305
g.box(40,Y0,370,Y1,"Suite YAML",["cases: input, tags,","critical flag, checks,","judge rubric + reference"],'gray',step=1)
g.box(430,Y0,840,Y1,"Validate (pydantic)",["discriminated check types,","regex and JSON schema compiled,","errors name the case id"],'blue',step=2)
g.box(900,Y0,1310,Y1,"Runner",["local: thread pool (default);","kafka: the coordinator below;","seed per case and trial"],'blue',w=4,step=3)
g.box(1370,Y0,1760,Y1,"Trace per trial",["output, messages, tool calls","with args, latency, tokens","(estimated for the stand-in)"],'amber')
g.arrow([(370,237),(428,237)]); g.arrow([(840,237),(898,237)]); g.arrow([(1310,237),(1368,237)])
Y0,Y1=409,574
g.box(40,Y0,340,Y1,"Synthetic data",["orders, refund policy,","staff-only internal","notes (must not leak)"],'gray')
g.box(400,Y0,860,Y1,"demo / demo-regressed",["support agent, fictional store;","tools: lookup_order, refund","policy, create_ticket"],'purp',w=4,step=4)
g.box(920,Y0,1280,Y1,"LLM adapter",["Anthropic or OpenAI","over httpx, or a stand-in","policy when no key is set"],'purp')
g.box(1340,Y0,1660,Y1,"HTTP target",["POST each case to any","agent endpoint, read","output and tool calls"],'purp')
g.arrow([(340,491),(398,491)],dash=True); g.arrow([(860,491),(918,491)],both=True)
Y0,Y1=649,799
g.box(40,Y0,670,Y1,"Aggregate",["pass rate per case (pass, flaky, fail),","per tag pass rate, mean judge score,","latency, tokens, judge cache hits"],'amber',step=7)
g.box(730,Y0,1220,Y1,"LLM-as-judge",["rubric score 1 to 5 as strict JSON;","retry once, then judge_error;","verdict cached in Redis by hash"],'teal',step=6)
g.box(1280,Y0,1760,Y1,"Rule checks",["contains, not_contains, regex,","json_schema, tool_called (args),","max tool calls, latency, tokens"],'teal',step=5)
g.arrow([(1720,305),(1720,647)],"each trial",(1620,580))
g.arrow([(1280,724),(1222,724)]); g.arrow([(730,724),(672,724)])
Y0,Y1=869,1024
g.box(40,Y0,390,Y1,"Reports",["results.json with traces,","summary.md (step","summary), junit.xml"],'green')
g.box(440,Y0,720,Y1,"Baseline",["baselines/*.json, or","latest passing run","on main in Postgres"],'gray')
g.box(770,Y0,1180,Y1,"Regression gate",["fail if pass rate drops > 0.05,","judge > 0.25, a critical case","fails, or a trial has no result"],'red',w=4,step=8)
g.box(1230,Y0,1470,Y1,"CI result",["diff table;","exit 0 pass,","exit 1 gate failed"],'green')
g.box(1520,Y0,1760,Y1,"Stored run",["run, cases, trials,","judge scores and","verdict in Postgres"],'blue')
g.arrow([(245,799),(245,867)],"results",(257,802))
g.arrow([(245,834),(975,834),(975,867)])
g.arrow([(720,946),(768,946)]); g.arrow([(1180,946),(1228,946)]); g.arrow([(1470,946),(1518,946)])
Y0,Y1=1124,1289
g.box(40,Y0,380,Y1,"Coordinator",["one request per case x","trial; waits for every trial","id, then steps 7 and 8;","Redis run lock per sha"],'blue',w=4)
g.box(440,Y0,760,Y1,"evalh.trials",["trial.requested,","6 partitions, key","run id + case id","(a case stays ordered)"],'amber')
g.box(820,Y0,1240,Y1,"Workers (evalh-workers)",["run steps 4 to 6 per request;","judge through the Redis cache;","commit the offset only after","the result is acknowledged"],'blue',w=4)
g.box(1300,Y0,1760,Y1,"evalh.results",["trial.completed, 3 partitions, key","run id; acks=all, idempotent","producer; the coordinator reads","from end offsets, drops duplicates"],'amber')
g.arrow([(380,1206),(438,1206)]); g.arrow([(760,1206),(818,1206)]); g.arrow([(1240,1206),(1298,1206)])
g.arrow([(1530,1124),(1530,1100),(210,1100),(210,1122)])
g.d.text((960,1072),"trial.completed back to the coordinator; first result per trial id wins",font=f(18),fill=(75,85,99))
Y0,Y1=1324,1459
g.box(40,Y0,380,Y1,"evalh.runs",["run.completed, key suite;","read by evalh trend and","by the results sink"],'amber')
g.box(440,Y0,760,Y1,"evalh.trials.dlq",["agent kept failing, or","poison; error in headers;","counted as an error"],'red')
g.box(820,Y0,1240,Y1,"Schemas and headers",["JSON Schema per message type,","checked on produce and consume;","schema-version, correlation-id"],'gray')
g.box(1320,Y0,1760,Y1,"evalh results-sink",["group evalh-results-sink; reads","evalh.results and evalh.runs;","offsets committed after COMMIT"],'blue',w=4)
g.arrow([(210,1289),(210,1322)])
g.arrow([(900,1289),(900,1304),(600,1304),(600,1322)])
g.arrow([(1040,1289),(1040,1322)],"check",(1052,1296))
g.arrow([(438,1391),(410,1391),(410,1266),(382,1266)])
g.arrow([(1530,1289),(1530,1322)])
Y0,Y1=1574,1764
g.box(40,Y0,560,Y1,"History from Postgres",["evalh trend: runs table and the","view case_pass_rate_trend","(per case: change, rolling mean);","compare --baseline-from-db: latest","passing run of the suite on main"],'green')
g.box(620,Y0,1270,Y1,"Redis (REDIS_URL, prefix evalh:)",["judge cache: key sha256(judge, prompt version,","rubric, reference, input, output), SET EX 7 days;","only valid verdicts; Redis down = grade directly","run lock: SET NX EX 120 s on suite + git sha,","renewed while running, Lua compare-and-delete"],'red')
g.box(1320,Y0,1760,Y1,"Postgres (DATABASE_URL)",["runs, case_results, trials","(JSONB trace, GIN index),","judge_scores, gate_verdicts;","unique trial id, ON CONFLICT","DO NOTHING; SQL migrations"],'blue',w=4)
g.arrow([(1200,1289),(1200,1306),(1290,1306),(1290,1474),(1180,1474),(1180,1572)],"judge cache",(1040,1524))
g.arrow([(1530,1459),(1530,1572)],"transaction per batch",(1545,1516))
g.arrow([(1540,1764),(1540,1796),(300,1796),(300,1766)],"read back",(900,1800))
Y0,Y1=1894,2044
g.box(40,Y0,380,Y1,"Engineer",["browser over HTTPS;","optional API token kept","in the session only"],'gray')
g.box(440,Y0,1000,Y1,"Eval Dashboard (Streamlit)",["gate status per agent, runs and cases","(rule checks, judge, trace), pass-rate","trends, regression diff; 10 s cache"],'purp',w=4)
g.box(1060,Y0,1760,Y1,"evalh serve (read-only FastAPI)",["HTTP GET /suites, /runs, /runs/{id}/cases/{case},","/trends, /trends/cases, /diff, /health;","Postgres store, or results.json files"],'blue',w=4)
g.arrow([(380,1969),(438,1969)])
g.arrow([(1000,1969),(1058,1969)])
g.arrow([(1700,1766),(1700,1892)],"SELECT",(1712,1819))
g.d.rounded_rectangle((20,2119,1780,2214),radius=12,fill=(243,244,246))
g.d.text((34,2127),"Deployment (files only, not run here)",font=f(18,True),fill=(75,85,99))
g.d.text((40,2154),"Docker: multi-stage images, non-root  •  compose: kafka, postgres (pgvector), redis, migrate, topics, 2 workers, results-sink, coordinator, api, eval-ui",font=f(18),fill=(31,41,55))
g.d.text((40,2182),"Kubernetes (kustomize): base = workers (HPA), results sink, coordinator Job, evalh-api, evalh-ui, Ingress (/ to the UI); overlays/local = kind + Postgres, Redis, Kafka",font=f(18),fill=(31,41,55))
g.foot(2234,"1 suite  •  2 validate  •  3 run trials  •  4 agent and tools  •  5 rule checks  •  6 judge  •  7 aggregate  •  8 gate against the baseline",
       "Commands: evalh run | compare | baseline | validate | worker | results-sink | trend | topics | migrate | judge-cache | healthcheck | serve",
       "Local run: demo passes the gate (54 of 54 trials), demo-regressed fails it (18 of 54); a repeat run took all 18 judge verdicts from Redis",
       "Synthetic data, stand-in agent and judge (not models). 322 tests: 291 offline, 31 on local Postgres, Redis and Kafka; dashboard: 39 (run here).")
# ---- lines between the bands, drawn after every band so no band covers them ---------------
g.arrow([(1140,305),(1140,356),(630,356),(630,407)],"run(case, seed)",(980,332))
g.arrow([(1138,356),(1500,356),(1500,407)])
# evalh run --transport kafka hands the run to the coordinator, whose results go back to steps 7 and 8
g.arrow([(930,305),(930,328),(8,328),(8,1206),(38,1206)],"--transport kafka",(24,333))
g.arrow([(40,1160),(28,1160),(28,724),(38,724)],"results of a kafka run",(40,1041))
# a local run writes itself to Postgres; a kafka run is written by the results sink
g.arrow([(1760,946),(1790,946),(1790,1660),(1762,1660)],"local run: written directly",(1536,1034))
# Compose and Kubernetes run the distributed mode, the API and the dashboard
g.arrow([(1030,2119),(1030,1842),(590,1842),(590,1481)],"runs coordinator, workers and sink",(602,1486),dash=True)
g.arrow([(1410,2119),(1410,2062)],"runs the API and the dashboard",(1422,2082),dash=True)
g.key([('gray','Input data, message schemas and the user'),('blue','Harness code, stored runs and Postgres'),('purp','Agent under test, LLM adapter and dashboard'),
       ('amber','Trial data: traces, totals and Kafka topics'),('teal','Scoring of a trial'),('red','Regression gate, dead-letter topic and Redis'),('green','Reports, CI result and history'),('band','A layer')],
      [('solid','A call or data, in the direction of the arrow'),('both','Request and reply'),('dash','Data the demo agent reads, or what the deployment runs')])
g.save(sys.argv[1])
