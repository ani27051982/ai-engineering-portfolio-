# Draws the overview diagram PNG of all fifteen portfolio services and their web
# UIs.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, C, f as _f
# Extra stack colours for this overview (dlib itself is shared and left unchanged).
C.update({'go':((8,145,178),(236,254,255)),'rust':((194,65,12),(255,247,237)),
          'genai':((219,39,119),(253,242,248)),'agent':((79,70,229),(238,242,255))})
q=(75,85,99)
g=D(1800,1800,"AI Engineering Portfolio: Fifteen Services with Web UIs",
    "Java • Python • Node.js • Go • Rust • GenAI (RAG) • Agentic AI  •  Kafka • PostgreSQL + pgvector • Redis • Kubernetes • AWS, Azure, GCP")
g.band("Users, clients and CI",140,300,0)
g.band("Services, each with its own web UI (React, Angular or Streamlit) and its own API, workers, tests and deployment",320,975,1)
g.band("Kafka 3.9",995,1165,0)
g.band("Data stores",1185,1355,1)
g.band("Packaging, deployment and cloud",1375,1540,0)

Y0,Y1=172,288
g.box(40,Y0,560,Y1,"People in a browser",["one web UI per project, served by","nginx (React, Angular) or Streamlit"],'gray')
g.box(600,Y0,1120,Y1,"API callers and AI assistants",["REST and streaming clients, MCP tools,","event producers on Kafka"],'gray')
g.box(1160,Y0,1760,Y1,"GitHub Actions, one workflow per project",["unit, integration (Postgres, Redis, Kafka","service containers), UI tests, image builds"],'green')

W=(1768-32-3*12)//4
def svc(i,name,stack,lines,k):
    r,c=divmod(i,4); x0=32+c*(W+12); y0=360+r*152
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
   ("graphrag-knowledge-assistant","GenAI (Python) • Streamlit",["entity graph, communities, local,","global and hybrid RAG answers"],'genai'),
   ("text-to-sql-analytics","GenAI (Python) • Streamlit",["schema RAG, SQL guard, read-only","execution, self-correction"],'genai'),
   ("incident-response-agents","Agentic (Python) • React UI",["triage, diagnosis and runbook","agents, approval gates"],'agent'),
   ("customer-support-agents","Agentic (TypeScript) • React",["supervisor, specialists, policy","checks, approvals, human handoff"],'agent')]
for i,p in enumerate(P): svc(i,*p)
x0=32+3*(W+12); y0=360+3*152
g.box(x0,y0,x0+W,y0+140,"Shared conventions",["offline mode with labelled stand-ins,","OpenAI and Anthropic adapters,","JSON Schema for every message"],'gray')

Y0,Y1=1030,1155
g.box(40,Y0,600,Y1,"Java, Python and Node.js topics",["gateway.usage, fraud.decisions, evalh.*,","docqa.document.*, mcp.*, saga.*"],'amber')
g.box(620,Y0,1180,Y1,"Go and Rust topics",["rag.document.*, emb.cdc.events,","vse.vectors.upsert, guard.decisions"],'amber')
g.box(1200,Y0,1760,Y1,"GenAI and agentic topics",["kg.*, sql.query.executed, ops.alert.fired,","ops.action.*, support.message.received"],'amber')
for x in (320,900,1480): g.arrow([(x,975),(x,1028)],both=True)

Y0,Y1=1220,1345
g.box(40,Y0,880,Y1,"PostgreSQL 16 with pgvector",["one database per project, migrations in code; HNSW vector","indexes for RAG; RDS, Flexible Server or Cloud SQL in the cloud"],'blue',w=4)
g.box(920,Y0,1760,Y1,"Redis 7 (one index per project)",["rate limits, budgets, caches, idempotency keys and locks;","ElastiCache, Azure Cache for Redis or Memorystore in the cloud"],'red',w=4)
g.arrow([(600,1165),(600,1218)],both=True)
g.arrow([(1200,1165),(1200,1218)],both=True)

Y0,Y1=1410,1530
g.box(40,Y0,560,Y1,"Docker and compose",["multi-stage, non-root images for the","API and the UI; one compose per project"],'gray')
g.box(600,Y0,1120,Y1,"Kubernetes (kustomize)",["base plus local, aws, azure and gcp","overlays; External Secrets in the cloud"],'gray')
g.box(1160,Y0,1760,Y1,"Terraform in infra/",["AWS EKS, Azure AKS or GCP GKE Autopilot with","managed Postgres, Redis, Kafka and registries"],'gray')

g.foot(1565,"Blue: Java and Postgres • Teal: Python • Purple: Node.js • Cyan: Go • Orange: Rust • Pink: GenAI • Indigo: agentic • Amber: Kafka • Red: Redis",
       "Kafka: keyed topics, idempotent producers, commit after the database write, dead-letter topics; MSK, Event Hubs or Google Managed Kafka in the cloud",
       "About 1,870 offline, 328 integration and 554 web UI tests across the fifteen projects, run in GitHub Actions.",
       "Every project has local, aws, azure and gcp overlays; managed Postgres, Redis and Kafka over TLS and SASL, workload identity and External Secrets.")
g.save(sys.argv[1])
