import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
q=(75,85,99)
g=D(1800,1700,"AI Engineering Portfolio: Seven Services on One Platform","Java 21 • Python 3.13 • Node.js 22 (TypeScript) • Kafka 3.9 • PostgreSQL 16 with pgvector • Redis 7 • Docker • Kubernetes (kustomize)")
g.band("Clients and CI",140,300,0)
g.band("Services, grouped by language (each project builds, tests and deploys on its own)",320,770,1)
g.band("Kafka 3.9 (KRaft)",790,1010,0)
g.band("Data stores",1030,1250,1)
g.band("Packaging and deployment",1270,1400,0)

Y0,Y1=170,285
g.box(40,Y0,560,Y1,"Callers",["REST clients, AI assistants over MCP,","admins and reviewers"],'gray')
g.box(620,Y0,1760,Y1,"GitHub Actions, one workflow per project",["unit tests offline; integration tests against Postgres, Redis and Kafka service containers;","container image build, compose check and kustomize render"],'green')

def svc(x0,y0,x1,y1,name,lines,k): g.box(x0,y0,x1,y1,name,lines,k,w=4)
# Java row
svc(40,360,880,500,"Java: multi-tenant-llm-gateway",["Spring Boot gateway in front of LLM providers: per-tenant","keys, budgets, fallback, cache, tenant-isolated RAG"],'blue')
svc(920,360,1760,500,"Java: realtime-fraud-decisioning",["Spring Boot scoring with features, a Python-trained","model, hard rules, a review queue and an outbox"],'blue')
# Python row
svc(40,515,600,640,"Python: model-serving-canary-shadow",["FastAPI shadow and canary releases,","gated promotion, rollback"],'teal')
svc(620,515,1180,640,"Python: llm-eval-harness",["agent eval suites, LLM judge,","CI gate, distributed workers"],'teal')
svc(1200,515,1760,640,"Python: doc-qa-citations",["hybrid retrieval over PDFs with","page citations and refusals"],'teal')
# Node row
svc(40,655,880,760,"Node.js: mcp-tool-server",["MCP tools with scoped keys, rate limits, hash-chained audit"],'purp')
svc(920,655,1760,760,"Node.js: order-saga-ai",["order saga with outbox and a guarded LLM issue agent"],'purp')

Y0,Y1=830,995
g.box(40,Y0,600,Y1,"Topics from the Java services",["gateway.usage (usage and audit","per tenant), fraud.decisions,","fraud.review-resolutions, *.DLT"],'amber')
g.box(620,Y0,1180,Y1,"Topics from the Python services",["model-serving.predictions and .releases,","evalh.trials, .results, .runs,","docqa.document.uploaded, .ingested"],'amber')
g.box(1200,Y0,1760,Y1,"Topics from the Node.js services",["mcp.tool-calls, mcp.alerts,","mcp.incident-commands, *.commands,","saga.replies, retry and dead letters"],'amber')
g.arrow([(320,770),(320,828)],"publish and consume",(332,775),both=True)
g.arrow([(900,770),(900,828)],both=True)
g.arrow([(1480,770),(1480,828)],both=True)

Y0,Y1=1070,1235
g.box(40,Y0,880,Y1,"PostgreSQL 16 with pgvector",["one database per project, migrations in code; tenants, usage, audit,","decisions, outboxes, saga state, model registry, prediction logs,","eval runs, documents; HNSW vector indexes for RAG and search"],'blue',w=4)
g.box(920,Y0,1760,Y1,"Redis 7 (one index per project)",["shared rate limits and token budgets (Lua), response and answer","caches, idempotency keys (SET NX EX), feature counters, run and","release locks, router state with pub/sub; services degrade if it is down"],'red',w=4)
g.arrow([(600,1010),(600,1068)],both=True)
g.arrow([(1200,1010),(1200,1068)],both=True)

Y0,Y1=1300,1385
g.box(40,Y0,560,Y1,"Docker",[],'gray'); g.d.text((190,Y0+18),"multi-stage, non-root, HEALTHCHECK",font=_f(19),fill=q)
g.box(620,Y0,1180,Y1,"docker compose",[],'gray'); g.d.text((880,Y0+18),"app, pgvector, redis, kafka",font=_f(19),fill=q)
g.box(1240,Y0,1760,Y1,"Kubernetes",[],'gray'); g.d.text((1428,Y0+18),"kustomize base, kind overlay",font=_f(19),fill=q)

g.foot(1430,"Blue: Java and Postgres  •  Teal: Python  •  Purple: Node.js  •  Amber: Kafka topics  •  Red: Redis  •  Gray: packaging",
       "Kafka everywhere: keyed topics, idempotent producers, offsets committed after the database write, retries, dead-letter topics, JSON Schemas",
       "Every project also runs offline with in-memory stores and stand-ins for model calls, so unit tests need no services",
       "642 offline tests and 138 integration tests across the seven projects, all passing locally against Postgres 16, Redis 7 and Kafka 3.9.")
g.save(sys.argv[1])
