# Draws the architecture diagram PNG for the Java LLM eval and observability toolkit: tracing SDK,
# collector with a transactional outbox, online evaluators, metrics, alerts, offline runs with a CI
# gate, Kafka, and the React console.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f
g=D(1800,2220,"LLM Eval and Observability Toolkit (Java): traces, online evals, alerts, gate","Java 21 • Spring Boot 3.4 • Flyway + JdbcTemplate (Postgres) • Lettuce (Redis) • Spring Kafka • OTel GenAI attributes • React 19")
g.band("Instrumented app (in-process SDK, package dev.akdubey.llmobs.sdk)",140,345,0); g.band("Collector: POST /v1/traces",365,585,1)
g.band("Online evaluation",605,850,0)
g.band("Query, metrics and alerts",870,1100,1); g.band("Offline evaluation runs and the CI gate",1120,1340,0)
g.band("Data stores and topics",1360,1630,1); g.band("Web UI: React console (frontend/, nginx image) over the same HTTP API",1650,1850,0)
Y0,Y1=170,330
g.box(40,Y0,360,Y1,"App code",["support-bot, invoice-","extractor, docs-assistant","(fictional apps)"],'gray',step=1)
g.box(410,Y0,800,Y1,"Tracer",["agent > tool, retrieval, llm","spans; the current span is","kept per thread"],'blue',w=4,step=2)
g.box(850,Y0,1230,Y1,"InstrumentedLlmClient",["gen_ai.system, request.model,","usage.input/output_tokens,","finish_reasons, app/route/user;","stand-in, OpenAI or Anthropic"],'purp')
g.box(1280,Y0,1500,Y1,"Redactor",["cards (Luhn),","emails, phones","before export"],'red')
g.box(1550,Y0,1760,Y1,"Exporter",["batches, retries","with backoff;","bounded queue","drops oldest"],'blue',w=4,step=3)
g.arrow([(360,250),(408,250)]); g.arrow([(800,250),(848,250)]); g.arrow([(1230,250),(1278,250)]); g.arrow([(1500,250),(1548,250)])
Y0,Y1=400,570
g.box(40,Y0,420,Y1,"Validate per span",["span.v1 JSON Schema; a bad","span is rejected with reasons,","the rest of the batch stored"],'teal',step=4)
g.box(470,Y0,820,Y1,"Price",["config/prices.yaml, USD","per 1M tokens; unknown","model: cost null + metric"],'amber')
g.box(870,Y0,1290,Y1,"Store + outbox (one txn)",["INSERT ... ON CONFLICT","(span_id) DO NOTHING; only","new spans get an outbox row"],'blue',w=4,step=5)
g.box(1340,Y0,1760,Y1,"Outbox relay",["FOR UPDATE SKIP LOCKED, id order","to llmobs-java.spans.v1, key trace_id;","idempotent producer, acks=all"],'amber')
g.arrow([(1655,330),(1655,352),(360,352),(360,398)],"HTTP JSON, X-API-Key, token bucket per key (Redis Lua)",(420,330))
g.arrow([(420,485),(468,485)]); g.arrow([(820,485),(868,485)]); g.arrow([(1290,485),(1338,485)])
Y0,Y1=640,835
g.box(40,Y0,400,Y1,"Sampling",["group llmobs-java.online-","evals (in-process without","Kafka); rate per route,","hash of the trace id"],'blue',step=6)
g.box(450,Y0,1000,Y1,"Evaluators (config/evaluators.yaml)",["json_schema (declared route schema),","forbidden_content (regex), pii_leak,","refusal, groundedness (content words","in retrieved context), latency_slo"],'teal',w=4,step=7)
g.box(1050,Y0,1380,Y1,"LLM-as-judge",["rubric, strict JSON 1-5,","retry once; stand-in","judge; cached in Redis","by SHA-256"],'teal')
g.box(1430,Y0,1760,Y1,"Ack after write",["results keyed (span_id,","evaluator); 3 attempts","with backoff, then","llmobs-java.online-evals.dlt"],'red')
g.arrow([(1550,570),(1550,596),(260,596),(260,638)])
g.arrow([(400,737),(448,737)]); g.arrow([(1000,737),(1048,737)]); g.arrow([(1380,737),(1428,737)])
Y0,Y1=905,1085
g.box(40,Y0,560,Y1,"Aggregation (query API)",["window 5m / 1h / 1d, by model or route:","requests, error rate, p50/p95/p99","(nearest rank), tokens, cost,","pass rate per evaluator"],'green',step=8)
g.box(610,Y0,1000,Y1,"Prometheus /metrics",["Micrometer counters and","histograms: spans,","rejects, evals, alerts,","unpriced, outbox"],'green')
g.box(1050,Y0,1760,Y1,"Alert engine (config/alert_rules.yaml)",["p95 latency for N min, error rate, daily cost per app,","judge pass-rate drop vs trailing 12 h, PII leak > 0;","inactive > pending > firing > resolved, every 60 s; Redis SET NX","dedup lock; transition + alert.v1 in one outbox txn"],'red',w=4,step=9)
g.arrow([(560,995),(608,995)])
Y0,Y1=1155,1325
g.box(40,Y0,400,Y1,"Dataset (JSONL)",["48 synthetic items:","support, invoice JSON,","RAG answer (16 each)"],'gray',step=10)
g.box(450,Y0,860,Y1,"Variants (stand-ins)",["pro: baseline; lite: cheap,","breaks JSON; lite-v2: cheap,","fixed JSON (data/variants.yaml)"],'purp')
g.box(910,Y0,1290,Y1,"Run through the SDK",["same evaluators plus","reference_match; runs show","up as traces when sent"],'blue',w=4)
g.box(1340,Y0,1760,Y1,"evals gate",["vs baseline: pass rate -0.05,","evaluator -0.10, cost +20%,","p95 +25%; exit 0 pass, 1 fail"],'red',w=4,step=11)
g.arrow([(400,1240),(448,1240)]); g.arrow([(860,1240),(908,1240)]); g.arrow([(1290,1240),(1338,1240)])
Y0,Y1=1395,1615
g.box(40,Y0,640,Y1,"Postgres (DATABASE_URL), system of record",["spans, eval_results, alerts + alert_events,","offline_runs, outbox; Flyway V1;","every write idempotent","(in-memory store with the same","contract when DATABASE_URL is unset)"],'blue',w=4)
g.box(690,Y0,1170,Y1,"Redis (REDIS_URL, index 14)",["ingest token bucket per API key","(Lua, shared by replicas),","alert dedup locks (SET NX EX),","judge verdict cache; Redis down","never stops ingest"],'red')
g.box(1220,Y0,1760,Y1,"Kafka topics (prefix llmobs-java)",["spans.v1: 3 partitions, key trace_id","alerts.v1: 3 partitions, key fingerprint","online-evals.dlt: poison + errors in","headers; JSON Schema per message","(schemas/*.json)"],'amber')
g.arrow([(1760,995),(1771,995),(1771,1375),(1600,1375),(1600,1393)],"alerts.v1 via the outbox relay",(1330,1342))
Y0,Y1=1685,1835
g.box(40,Y0,380,Y1,"Engineer",["browser; nginx proxies","/api/ to the API"],'gray')
g.box(430,Y0,1060,Y1,"Console (React + TanStack Query)",["overview per model/route, trace explorer with","span waterfall and evaluator results, alerts,","offline run comparison and gate verdict"],'purp',w=4)
g.box(1110,Y0,1760,Y1,"Spring Boot API",["GET /v1/traces, /v1/traces/{id}, /v1/metrics/summary,","/v1/alerts, /v1/offline/runs, /v1/offline/compare;","POST /v1/traces; /healthz, /readyz, /metrics"],'blue',w=4)
g.arrow([(380,1760),(428,1760)]); g.arrow([(1060,1760),(1108,1760)])
g.arrow([(340,1615),(340,1640),(1435,1640),(1435,1683)],"SELECT",(1450,1645))
g.d.rounded_rectangle((20,1870,1780,1965),radius=12,fill=(243,244,246))
g.d.text((34,1878),"Deployment (files only, not run here)",font=f(18,True),fill=(75,85,99))
g.d.text((40,1905),"Docker: multi-stage, non-root, layered jar, health check  •  compose: postgres (pgvector), redis, kafka, kafka-init, api, online-evals, ui",font=f(18),fill=(31,41,55))
g.d.text((40,1933),"Kubernetes (kustomize): base = llmobs-api (HPA, PDB), llmobs-online-evals (PDB), llmobs-ui; overlays local (Postgres, Redis, Kafka, topics Job), aws, azure, gcp",font=f(18),fill=(31,41,55))
g.foot(1985,"1 app  •  2 trace  •  3 export  •  4 validate  •  5 store + outbox  •  6 sample  •  7 evaluate  •  8 aggregate  •  9 alert  •  10 dataset  •  11 gate",
       "One image, three roles: API (relay + alert schedule), online-evals consumer, CLI (evals run | evals gate | demo)",
       "Demo day: 1,440 requests, 3,584 spans, all 5 alert rules fire and resolve; gate: lite-v2 passes, lite fails (JSON 13 of 16)",
       "Synthetic data, stand-in models and judge (not models). Tests run here: 86 unit, 10 regression, 9 integration (Postgres, Redis, Kafka), 23 UI.")
g.save(sys.argv[1])
