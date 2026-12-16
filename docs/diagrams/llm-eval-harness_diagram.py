import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
g=D(1800,1300,"LLM Eval Harness: agents, judges and a CI regression gate","Python • pydantic • jsonschema • httpx • one python -m evalh run, from suite file to CI exit code")
g.band("Run a suite",140,320,0); g.band("Agent under test (target)",340,560,1); g.band("Score each trial",580,780,0); g.band("Report and gate",800,1005,1)
Y0,Y1=170,305
g.box(40,Y0,370,Y1,"Suite YAML",["cases: input, tags,","critical flag, checks,","judge rubric + reference"],'gray',step=1)
g.box(430,Y0,840,Y1,"Validate (pydantic)",["discriminated check types,","regex and JSON schema compiled,","errors name the case id"],'blue',step=2)
g.box(900,Y0,1310,Y1,"Runner",["cases x trials, thread pool","with a concurrency limit,","seed per case and trial"],'blue',w=4,step=3)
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
g.box(40,Y0,670,Y1,"Aggregate",["pass rate per case (pass, flaky, fail),","per tag pass rate, mean judge score,","latency p50 and p95, token totals"],'amber',step=7)
g.box(730,Y0,1220,Y1,"LLM-as-judge",["rubric score 1 to 5 as strict JSON;","retry once, then judge_error;","stand-in heuristic without a key"],'teal',step=6)
g.box(1280,Y0,1760,Y1,"Rule checks",["contains, not_contains, regex,","json_schema, tool_called (args),","max tool calls, latency, tokens"],'teal',step=5)
g.arrow([(1720,305),(1720,613)],"each trial",(1620,546))
g.arrow([(1280,690),(1222,690)]); g.arrow([(730,690),(672,690)])
Y0,Y1=835,990
g.box(40,Y0,450,Y1,"Reports",["results.json with traces,","summary.md (step summary),","junit.xml for CI test view"],'green')
g.box(510,Y0,880,Y1,"Baseline JSON",["committed under","baselines/; written by","evalh baseline"],'gray')
g.box(940,Y0,1390,Y1,"Regression gate",["fail if pass rate drops > 0.05,","a passing critical case fails,","or judge score drops > 0.25"],'red',w=4,step=8)
g.box(1450,Y0,1760,Y1,"CI result",["diff table printed;","exit 0 pass,","exit 1 regression"],'green')
g.arrow([(245,765),(245,833)],"results",(257,768))
g.arrow([(245,800),(1165,800),(1165,833)])
g.arrow([(880,912),(938,912)]); g.arrow([(1390,912),(1448,912)])
g.foot(1030,"1 suite  •  2 validate  •  3 run trials  •  4 agent and tools  •  5 rule checks  •  6 judge  •  7 aggregate  •  8 gate against the baseline",
       "Commands: evalh run | compare | baseline | validate   •   providers via LLM_PROVIDER: stub, openai, anthropic   •   no key needed",
       "Local run on the sample suite: demo agent passes the gate (54 of 54 trials), demo-regressed fails it (18 of 54)",
       "Synthetic data for a fictional store. Stand-in agent policy and judge are deterministic heuristics, not models. 57 automated tests.")
g.save(sys.argv[1])
