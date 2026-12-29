# Draws the overview diagram PNG of all twenty-one portfolio services and their web
# UIs.
#
# Author: Animesh Kumar Dubey

import sys; from PIL import Image, ImageDraw; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, C, f as _f
# Extra stack colours for this overview (dlib itself is shared and left unchanged).
C.update({'go':((8,145,178),(236,254,255)),'rust':((194,65,12),(255,247,237)),
          'genai':((219,39,119),(253,242,248)),'agent':((79,70,229),(238,242,255))})
q=(75,85,99)
g=D(1800,2176,"AI Engineering Portfolio: Twenty-one Services with Web UIs",
    "Java • Python • Node.js • Go • Rust • GenAI (RAG) • Agentic AI  •  Kafka • PostgreSQL + pgvector • Redis • Kubernetes • AWS, Azure, GCP")
g.band("Users, clients and CI",140,300,0)
g.band("Services, each with its own web UI (React, Angular or Streamlit) and its own API, workers, tests and deployment",350,1309,1)
g.band("Kafka 3.9",1329,1499,0)
g.band("Data stores",1519,1689,1)
g.band("Packaging, deployment and cloud",1739,1926,0)

Y0,Y1=172,288
g.box(40,Y0,560,Y1,"People in a browser",["one web UI per project, served by","nginx (React, Angular) or Streamlit"],'gray')
g.box(600,Y0,1120,Y1,"API callers and AI assistants",["REST and streaming clients, MCP tools,","event producers on Kafka"],'gray')
g.box(1160,Y0,1760,Y1,"GitHub Actions, one workflow per project",["unit, integration (Postgres, Redis, Kafka","service containers), UI tests, image builds"],'green')

# who uses the services, and the CI that tests them
g.arrow([(300,288),(300,348)],"web UI",(312,308))
g.arrow([(860,288),(860,348)],"REST, streaming, MCP",(872,308))
g.arrow([(1460,288),(1460,348)],"tests, image builds",(1472,308),dash=True)

W=(1768-32-3*12)//4
def svc(i,name,stack,lines,k):
    r,c=divmod(i,4); x0=32+c*(W+12); y0=390+r*152
    g.box(x0,y0,x0+W,y0+140,name,[stack]+lines,k,w=4)
P=[("multi-tenant-llm-gateway","Java 21 • Angular UI",["per-tenant keys, budgets,","fallback, tenant-isolated RAG"],'blue'),
   ("realtime-fraud-decisioning","Java 21 • Angular UI",["features, a trained model,","rules, review queue, outbox"],'blue'),
   ("model-serving-canary-shadow","Python • Streamlit UI",["shadow and canary releases,","gated promotion, rollback"],'teal'),
   ("llm-eval-harness","Python • Streamlit UI",["agent eval suites, LLM judge,","CI gate, distributed workers"],'teal'),
   ("doc-qa-citations","Python • React UI",["hybrid retrieval over PDFs,","page citations and refusals"],'teal'),
   ("mcp-tool-server","Node.js • React UI",["MCP tools, scoped keys, rate","limits, hash-chained audit"],'purp'),
   ("order-saga-ai","Node.js • React UI",["order saga with outbox and a","guarded LLM issue agent"],'purp'),
   ("streaming-rag-service","Go • React UI",["Kafka ingestion, hybrid search,","streamed answers with citations"],'go'),
   ("realtime-embedding-pipeline","Go • React UI",["change events to fresh vectors,","LLM enrichment, lag tracking"],'go'),
   ("vector-search-engine","Rust • React UI",["hand-written HNSW, filtered","search, snapshots, cited answers"],'rust'),
   ("llm-guardrail-proxy","Rust • React UI",["injection and PII checks, output","schemas, policy, audit trail"],'rust'),
   ("graphrag-knowledge-assistant","GenAI (Python) • Streamlit",["entity graph, communities; naive,","local and global RAG answers"],'genai'),
   ("text-to-sql-analytics","GenAI (Python) • Streamlit",["schema RAG, SQL guard, read-only","execution, self-correction"],'genai'),
   ("incident-response-agents","Agentic (Python) • React UI",["triage, diagnosis and runbook","agents, approval gates"],'agent'),
   ("customer-support-agents","Agentic (TypeScript) • React",["supervisor, specialists, policy","checks, approvals, human handoff"],'agent'),
   ("payments-ledger","Java 21 • React UI",["double-entry journal, idempotency","keys, state machine, reconciliation"],'blue'),
   ("payments-ledger","Python • Streamlit UI",["double-entry journal, idempotency","keys, state machine, reconciliation"],'teal'),
   ("regulated-docs-rag-assistant","Java 21 • React UI",["hybrid search, cited answers,","refusals, recall@k eval gate"],'blue'),
   ("regulated-docs-rag-assistant","Python • Streamlit UI",["hybrid search, cited answers,","refusals, recall@k eval gate"],'teal'),
   ("llm-eval-observability-toolkit","Java 21 • React UI",["GenAI spans, online evaluators,","alerts, offline regression gate"],'blue'),
   ("llm-eval-observability-toolkit","Python • Streamlit UI",["GenAI spans, online evaluators,","alerts, offline regression gate"],'teal')]
for i,p in enumerate(P): svc(i,*p)
x0=32+3*(W+12); y0=390+5*152
g.box(x0,y0,x0+W,y0+140,"Shared conventions",["offline mode with labelled stand-ins,","OpenAI and Anthropic adapters,","JSON Schema for every message"],'gray')

# The sign-in in front of the order saga: a line in the gap between the second and the third column.
xs=32+(W+12)
g.box(xs,y0,xs+2*W+12,y0+140,"shared/sign-in-gateway with Keycloak",["Java 21 • one sign-in for the projects that use it",
      "sessions kept on the server, roles, rate limits, a circuit breaker;","in front of order-saga-ai"],'gray',w=4)
xm=xs+W+6; ys=390+152+70
g.d.line([(xm,y0),(xm,ys),(xm+8,ys)],fill=(118,128,143),width=4)

Y0,Y1=1364,1489
g.box(40,Y0,600,Y1,"Java, Python and Node.js topics",["gateway.usage, fraud.decisions, evalh.*, ledger-*,","regrag-*, llmobs-*, docqa.*, mcp.*, saga.*"],'amber')
g.box(620,Y0,1180,Y1,"Go and Rust topics",["rag.document.*, emb.cdc.events,","vse.vectors.upsert, guard.decisions"],'amber')
g.box(1200,Y0,1760,Y1,"GenAI and agentic topics",["kg.*, sql.query.executed, ops.alert.fired,","ops.action.*, support.message.received"],'amber')
for x in (320,900,1480): g.arrow([(x,1309),(x,1362)],both=True)

Y0,Y1=1554,1679
g.box(40,Y0,880,Y1,"PostgreSQL 16 with pgvector",["one database per project, migrations in code; HNSW vector","indexes for RAG; RDS, Flexible Server or Cloud SQL in the cloud"],'blue',w=4)
g.box(920,Y0,1760,Y1,"Redis 7 (own key prefix per project)",["rate limits, budgets, caches, idempotency keys and locks;","ElastiCache, Azure Cache for Redis or Memorystore in the cloud"],'red',w=4)
g.arrow([(600,1499),(600,1552)],both=True)
g.arrow([(1200,1499),(1200,1552)],both=True)

Y0,Y1=1774,1894
g.box(40,Y0,560,Y1,"Docker and compose",["multi-stage, non-root images for the","API and the UI; one compose per project"],'gray')
g.box(620,Y0,1100,Y1,"Kubernetes (kustomize)",["base plus local, aws, azure and gcp","overlays; External Secrets in the cloud"],'gray')
g.box(1160,Y0,1760,Y1,"Terraform in infra/",["AWS EKS, Azure AKS or GCP GKE Autopilot with","managed Postgres, Redis, Kafka and registries"],'gray')

g.arrow([(560,1840),(618,1840)],dash=True); g.d.text((565,1812),"images",font=_f(14),fill=q)
g.arrow([(1160,1840),(1102,1840)],dash=True); g.d.text((1106,1812),"cluster",font=_f(14),fill=q)
# Terraform creates the managed Postgres, Redis and Kafka
g.arrow([(1460,1774),(1460,1681)],"managed Postgres, Redis, Kafka",(1472,1717),dash=True)
g.arrow([(1460,1711),(460,1711),(460,1681)],dash=True)
g.foot(1941,"Blue: Java and Postgres • Teal: Python • Purple: Node.js • Cyan: Go • Orange: Rust • Pink: GenAI • Indigo: agentic • Amber: Kafka • Red: Redis",
       "Kafka: keyed topics, idempotent producers, commit after the database write, dead-letter topics; MSK, Event Hubs or Google Managed Kafka in the cloud",
       "About 4,630 offline, 721 integration and 894 web UI tests across the twenty-one projects, run in GitHub Actions.",
       "Every project has local, aws, azure and gcp overlays; managed Postgres, Redis and Kafka over TLS and SASL, workload identity and External Secrets.")
g.key([('blue',"Java service, or Postgres"),('teal',"Python service"),('purp',"Node.js service"),('go',"Go service"),('rust',"Rust service"),
       ('genai',"GenAI service"),('agent',"agentic service"),('amber',"Kafka topics"),('red',"Redis"),('green',"CI"),
       ('gray',"users, sign-in, shared conventions, packaging and cloud"),('band',"layer")],
      [('solid',"requests"),('both',"messages and rows, written and read"),('dash',"CI and deployment")])
# The overlays deploy every service: a line in added white space on the right.
im=Image.new('RGB',(g.img.width+110,g.img.height),'white'); im.paste(g.img,(0,0)); g.img=im; g.d=ImageDraw.Draw(im)
g.arrow([(860,1894),(860,1910),(1842,1910),(1842,830),(1782,830)],"runs",(1852,1150),dash=True)
g.arrow([(1460,1711),(1806,1711),(1806,1426),(1782,1426)],dash=True)
g.save(sys.argv[1])
