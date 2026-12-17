# Draws the architecture diagram PNG for the LLM eval harness: suites, judges,
# regression gate and Kafka mode.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f
g=D(1800,2330,"LLM Eval Harness: agents, judges and a CI regression gate","Python • pydantic • httpx • confluent-kafka • psycopg 3 (Postgres) • redis-py • thread pool, or coordinator and workers over Kafka")
g.band("Run a suite",140,320,0); g.band("Agent under test (target)",340,560,1); g.band("Score each trial",580,780,0); g.band("Report and gate",800,1005,1)
g.band("Distributed mode: --transport kafka (memory: same code, in-memory bus)",1025,1445,0)
g.band("Data stores",1465,1755,1)
g.band("Web UI: Eval Dashboard (frontend/, separate image) over the read-only API",1775,1975,0)
Y0,Y1=170,305
g.box(40,Y0,370,Y1,"Suite YAML",["cases: input, tags,","critical flag, checks,","judge rubric + reference"],'gray',step=1)
g.box(430,Y0,840,Y1,"Validate (pydantic)",["discriminated check types,","regex and JSON schema compiled,","errors name the case id"],'blue',step=2)
g.box(900,Y0,1310,Y1,"Runner",["local: thread pool (default);","kafka: the coordinator below;","seed per case and trial"],'blue',w=4,step=3)
g.box(1370,Y0,1760,Y1,"Trace per trial",["output, messages, tool calls","with args, latency, tokens","(estimated for the stand-in)"],'amber')
g.arrow([(370,237),(428,237)]); g.arrow([(840,237),(898,237)]); g.arrow([(1310,237),(1368,237)])
Y0,Y1=375,540
g.box(40,Y0,340,Y1,"Synthetic data",["orders, refund policy,","staff-only internal","notes (must not leak)"],'gray')
g.box(400,Y0,860,Y1,"demo / demo-regressed",["support agent, fictional store;","tools: lookup_order, refund","policy, create_ticket"],'purp',w=4,step=4)
g.box(920,Y0,1280,Y1,"LLM adapter",["Anthropic or OpenAI","over httpx, or a stand-in","policy when no key is set"],'purp')
g.box(1340,Y0,1660,Y1,"HTTP target",["POST each case to any","agent endpoint, read","output and tool calls"],'purp')
g.arrow([(1105,305),(1105,330),(630,330),(630,373)],"run(case, seed)",(700,306))
g.arrow([(1105,330),(1500,330),(1500,373)])
g.arrow([(340,457),(398,457)],dash=True); g.arrow([(860,457),(918,457)],both=True)
Y0,Y1=615,765
g.box(40,Y0,670,Y1,"Aggregate",["pass rate per case (pass, flaky, fail),","per tag pass rate, mean judge score,","latency, tokens, judge cache hits"],'amber',step=7)
g.box(730,Y0,1220,Y1,"LLM-as-judge",["rubric score 1 to 5 as strict JSON;","retry once, then judge_error;","verdict cached in Redis by hash"],'teal',step=6)
g.box(1280,Y0,1760,Y1,"Rule checks",["contains, not_contains, regex,","json_schema, tool_called (args),","max tool calls, latency, tokens"],'teal',step=5)
g.arrow([(1720,305),(1720,613)],"each trial",(1620,546))
g.arrow([(1280,690),(1222,690)]); g.arrow([(730,690),(672,690)])
Y0,Y1=835,990
g.box(40,Y0,390,Y1,"Reports",["results.json with traces,","summary.md (step","summary), junit.xml"],'green')
g.box(440,Y0,720,Y1,"Baseline",["baselines/*.json, or","latest passing run","on main in Postgres"],'gray')
g.box(770,Y0,1180,Y1,"Regression gate",["fail if pass rate drops > 0.05,","a passing critical case fails,","or judge score drops > 0.25"],'red',w=4,step=8)
g.box(1230,Y0,1470,Y1,"CI result",["diff table;","exit 0 pass,","exit 1 regression"],'green')
g.box(1520,Y0,1760,Y1,"Stored run",["run, cases, trials,","judge scores and","verdict in Postgres"],'blue')
g.arrow([(245,765),(245,833)],"results",(257,768))
g.arrow([(245,800),(975,800),(975,833)])
g.arrow([(720,912),(768,912)]); g.arrow([(1180,912),(1228,912)]); g.arrow([(1470,912),(1518,912)])
Y0,Y1=1090,1255
g.box(40,Y0,380,Y1,"Coordinator",["one request per case x","trial; waits for every trial","id, then steps 7 and 8;","Redis run lock per sha"],'blue',w=4)
g.box(440,Y0,760,Y1,"evalh.trials",["trial.requested,","6 partitions, key","run id + case id","(a case stays ordered)"],'amber')
g.box(820,Y0,1240,Y1,"Workers (evalh-workers)",["run steps 4 to 6 per request;","judge through the Redis cache;","commit the offset only after","the result is acknowledged"],'blue',w=4)
g.box(1300,Y0,1760,Y1,"evalh.results",["trial.completed, 3 partitions, key","run id; acks=all, idempotent","producer; the coordinator reads","from end offsets, drops duplicates"],'amber')
g.arrow([(380,1172),(438,1172)]); g.arrow([(760,1172),(818,1172)]); g.arrow([(1240,1172),(1298,1172)])
g.arrow([(1530,1090),(1530,1066),(210,1066),(210,1088)])
g.d.text((960,1038),"trial.completed back to the coordinator; first result per trial id wins",font=f(18),fill=(75,85,99))
Y0,Y1=1290,1425
g.box(40,Y0,380,Y1,"evalh.runs",["run.completed, key suite;","read by evalh trend and","by the results sink"],'amber')
g.box(440,Y0,760,Y1,"evalh.trials.dlq",["agent kept failing, or","poison; error in headers;","counted as an error"],'red')
g.box(820,Y0,1240,Y1,"Schemas and headers",["JSON Schema per message type,","checked on produce and consume;","schema-version, correlation-id"],'gray')
g.box(1320,Y0,1760,Y1,"evalh results-sink",["group evalh-results-sink; reads","evalh.results and evalh.runs;","offsets committed after COMMIT"],'blue',w=4)
g.arrow([(210,1255),(210,1288)])
g.arrow([(900,1255),(900,1270),(600,1270),(600,1288)])
g.arrow([(438,1357),(410,1357),(410,1232),(382,1232)])
g.arrow([(1530,1255),(1530,1288)])
Y0,Y1=1500,1690
g.box(40,Y0,560,Y1,"History from Postgres",["evalh trend: runs table and the","view case_pass_rate_trend","(per case: change, rolling mean);","compare --baseline-from-db: latest","passing run of the suite on main"],'green')
g.box(620,Y0,1270,Y1,"Redis (REDIS_URL, prefix evalh:)",["judge cache: key sha256(judge, prompt version,","rubric, reference, input, output), SET EX 7 days;","only valid verdicts; Redis down = grade directly","run lock: SET NX EX 120 s on suite + git sha,","renewed while running, Lua compare-and-delete"],'red')
g.box(1320,Y0,1760,Y1,"Postgres (DATABASE_URL)",["runs, case_results, trials","(JSONB trace, GIN index),","judge_scores, gate_verdicts;","unique trial id, ON CONFLICT","DO NOTHING; SQL migrations"],'blue',w=4)
g.arrow([(1200,1255),(1200,1272),(1290,1272),(1290,1440),(1180,1440),(1180,1498)],"judge cache",(1040,1450))
g.arrow([(1530,1425),(1530,1498)],"transaction per batch",(1545,1442))
g.arrow([(1540,1690),(1540,1722),(300,1722),(300,1692)],"read back",(900,1726))
Y0,Y1=1810,1960
g.box(40,Y0,380,Y1,"Engineer",["browser over HTTPS;","optional API token kept","in the session only"],'gray')
g.box(440,Y0,1000,Y1,"Eval Dashboard (Streamlit)",["gate status per agent, runs and cases","(rule checks, judge, trace), pass-rate","trends, regression diff; 10 s cache"],'purp',w=4)
g.box(1060,Y0,1760,Y1,"evalh serve (read-only FastAPI)",["HTTP GET /suites, /runs, /runs/{id}/cases/{case},","/trends, /trends/cases, /diff, /health;","Postgres store, or results.json files"],'blue',w=4)
g.arrow([(380,1885),(438,1885)])
g.arrow([(1000,1885),(1058,1885)])
g.arrow([(1700,1692),(1700,1808)],"SELECT",(1712,1745))
g.d.rounded_rectangle((20,1995,1780,2090),radius=12,fill=(243,244,246))
g.d.text((34,2003),"Deployment (files only, not run here)",font=f(18,True),fill=(75,85,99))
g.d.text((40,2030),"Docker: multi-stage images, non-root  •  compose: kafka, postgres (pgvector), redis, migrate, topics, 2 workers, results-sink, coordinator, api, eval-ui",font=f(18),fill=(31,41,55))
g.d.text((40,2058),"Kubernetes (kustomize): base = workers (HPA), results sink, coordinator Job, evalh-api, evalh-ui, Ingress (/ to the UI); overlays/local = kind + Postgres, Redis, Kafka",font=f(18),fill=(31,41,55))
g.foot(2110,"1 suite  •  2 validate  •  3 run trials  •  4 agent and tools  •  5 rule checks  •  6 judge  •  7 aggregate  •  8 gate against the baseline",
       "Commands: evalh run | compare | baseline | validate | worker | results-sink | trend | topics | migrate | judge-cache | healthcheck | serve",
       "Local run: demo passes the gate (54 of 54 trials), demo-regressed fails it (18 of 54); a repeat run took all 18 judge verdicts from Redis",
       "Synthetic data, stand-in agent and judge (not models). 133 tests: 111 offline, 22 on local Postgres, Redis and Kafka; dashboard: 37 (run here).")
g.save(sys.argv[1])
