# AI Engineering Portfolio

Seven personal reference implementations of production AI and ML systems, in Java, Python and Node.js, on one shared platform: Kafka for events, PostgreSQL (with pgvector for embeddings) as the system of record, Redis for rate limits, caches and fast lookups, and Docker and Kubernetes for packaging and deployment. Each project is small enough to read in one sitting, runs offline on synthetic data, and has its own tests, Dockerfile, compose file, Kubernetes manifests, architecture diagram and README. GitHub Actions builds and tests each project on every change to it.

![Architecture of the portfolio](docs/architecture.png)

## Projects

| Language | Project | What it shows | Offline tests | Integration tests |
|----------|---------|---------------|---------------|-------------------|
| Java | [multi-tenant-llm-gateway](projects/java/multi-tenant-llm-gateway) | Spring Boot gateway in front of LLM providers: per-tenant keys and budgets, provider fallback, caching, tenant-isolated RAG on pgvector, usage billed through Kafka | 77 | 13 |
| Java | [realtime-fraud-decisioning](projects/java/realtime-fraud-decisioning) | Spring Boot fraud scoring with idempotency, Redis features, a model trained in Python, hard rules, a review queue and a Postgres outbox relayed to Kafka | 66 Java, 6 Python | 19 |
| Python | [model-serving-canary-shadow](projects/python/model-serving-canary-shadow) | FastAPI model serving with shadow testing, sticky canary releases, gated promotion and rollback, shared across replicas through Redis, Postgres and Kafka | 111 | 23 |
| Python | [llm-eval-harness](projects/python/llm-eval-harness) | Evaluation harness for AI agents: YAML suites, rule checks, LLM-as-judge with a Redis cache, distributed Kafka workers, results and trends in Postgres, a CI regression gate | 91 | 18 |
| Python | [doc-qa-citations](projects/python/doc-qa-citations) | Question answering over PDFs with hybrid keyword and vector retrieval (in process or in Postgres with pgvector), page citations, refusals and retrieval metrics | 111 | 26 |
| Node.js | [mcp-tool-server](projects/nodejs/mcp-tool-server) | TypeScript MCP server that gives AI assistants scoped tools, with per-client keys, shared Redis rate limits, a hash-chained audit log in Postgres and Kafka events | 103 | 24 |
| Node.js | [order-saga-ai](projects/nodejs/order-saga-ai) | TypeScript order saga with a Postgres outbox relayed to Kafka, idempotent consumers, dead letters, tracing and an LLM issue agent held in check by code guardrails | 77 | 15 |

Offline tests need no services. Integration tests run against real PostgreSQL 16 with pgvector, Redis 7 and Kafka 3.9. All counts are from local runs of each project's test suites, and every integration suite also passed on freshly created empty databases.

## Repository layout

```
projects/
  java/
    multi-tenant-llm-gateway/      Java 21, Spring Boot 3.4, spring-kafka, Flyway, Maven
    realtime-fraud-decisioning/    Java 21 service plus a Python training pipeline
  python/
    model-serving-canary-shadow/   FastAPI, scikit-learn, confluent-kafka, psycopg
    llm-eval-harness/              CLI, pydantic, jsonschema, confluent-kafka, psycopg
    doc-qa-citations/              FastAPI, numpy, pypdf, pgvector, confluent-kafka
  nodejs/
    mcp-tool-server/               TypeScript, MCP SDK, express, zod, kafkajs, pg, ioredis
    order-saga-ai/                 TypeScript, Fastify, OpenTelemetry, zod, kafkajs, pg, ioredis
docs/architecture.png              the diagram above
docs/diagrams/                     scripts that draw every diagram, the one above included
.github/workflows/                 one CI workflow per project, triggered only by changes to that project
```

Every project is self contained: change into its folder and follow its README. Nothing is shared between projects at build time.

## Conventions across the projects

* **Runs offline.** No API key is needed to run, test or demo anything. Where a project calls a language model, a deterministic stand-in takes its place and is labelled as a stand-in, not a model. Setting `OPENAI_API_KEY` or `ANTHROPIC_API_KEY` switches on real adapters, which use plain HTTP rather than vendor SDKs and are tested against mocked transports.
* **Guardrails in code.** Model output is parsed and validated (pydantic, zod, JSON schema) before anything acts on it, and anything malformed or out of policy falls back to a safe path such as a refusal, a human review queue or a failed gate.
* **Synthetic data only.** Every dataset, document, catalog and customer is generated or invented for the project. No employer or customer data is used.
* **Measured numbers only.** Every metric, latency and output shown in a README comes from running that project's code locally on its sample data, and says so.
* **CI per project.** Each workflow in `.github/workflows/` runs only when its project changes. It runs the offline tests and a smoke run (for example the eval gate must pass for the good agent and fail for the degraded one), the integration tests against Postgres, Redis and Kafka service containers, a container image build, a compose file check and a render of the Kubernetes manifests.
* **Same platform everywhere.** Every project reads `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS`. Without them it falls back to in-memory or file stores so it runs anywhere; with them it uses Postgres as the system of record, Redis for shared state and Kafka for events.
* **Kafka done properly.** Topics are keyed so related events stay in order, producers are idempotent, consumers commit offsets only after their database write, failures are retried with backoff and then sent to a dead-letter topic, and every message has a JSON Schema. Each README has a "Kafka design" section.
* **Schema migrations in code.** Flyway for Java, numbered SQL files with a small runner for Python, node-pg-migrate for Node.js. Each project has its own database and its own Redis index and key prefix.
* **Docker and Kubernetes.** Each project has a multi-stage, non-root Dockerfile with a health check, a docker compose file that starts it with Postgres (pgvector), Redis and Kafka, and kustomize manifests (a base plus a local overlay for kind with probes, resource limits, autoscaling and secrets). Each README has a "Run on Docker and Kubernetes" section.

## Diagrams

Each project's `docs/architecture.png` is drawn by a script in `docs/diagrams/` with Pillow, so a diagram can be updated with the code:

```bash
python docs/diagrams/order-saga-ai_diagram.py projects/nodejs/order-saga-ai/docs/architecture.png
python docs/diagrams/portfolio_diagram.py docs/architecture.png
```

## What was and was not run locally

Every test count above, and every number in the project READMEs, comes from runs on a local machine with PostgreSQL 16.16 with pgvector 0.6.0, Redis 7.0.15 and Apache Kafka 3.9.0. The Docker images, compose stacks and Kubernetes manifests were written but not run there, because that machine had no Docker daemon or cluster; the manifests were only checked by parsing them. The CI container job builds the images and renders the manifests.

## Built with AI assistance

These projects were developed with Claude Code as an AI coding assistant. Every command and every number in the READMEs was produced by running the code in this repository locally on the sample data.

## License

MIT, see [LICENSE](LICENSE).
