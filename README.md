# AI Engineering Portfolio

Seven personal reference implementations of production AI and ML systems, in Java, Python and Node.js. Each project is small enough to read in one sitting, runs offline on synthetic data, has its own tests, Dockerfile, architecture diagram and README, and is built and tested by GitHub Actions on every change to it.

## Projects

| Language | Project | What it shows | Tests |
|----------|---------|---------------|-------|
| Java | [multi-tenant-llm-gateway](projects/java/multi-tenant-llm-gateway) | Spring Boot gateway in front of LLM providers: per-tenant auth, model and token budgets, provider fallback, caching, tenant-isolated RAG, tool calls | 47 |
| Java | [realtime-fraud-decisioning](projects/java/realtime-fraud-decisioning) | Spring Boot fraud scoring with idempotency, online features, a model trained in Python, hard rules, a review queue and a rules-only fallback | 36 Java, 6 Python |
| Python | [model-serving-canary-shadow](projects/python/model-serving-canary-shadow) | FastAPI model serving with shadow testing, sticky canary releases, gated promotion and one-call rollback | 59 |
| Python | [llm-eval-harness](projects/python/llm-eval-harness) | Evaluation harness for AI agents: YAML suites, rule checks, LLM-as-judge, traces, JUnit reports and a CI regression gate | 57 |
| Python | [doc-qa-citations](projects/python/doc-qa-citations) | Question answering over PDFs with hybrid BM25 and vector retrieval, page level citations, refusals and retrieval metrics | 66 |
| Node.js | [mcp-tool-server](projects/nodejs/mcp-tool-server) | TypeScript MCP server that gives AI assistants scoped tools, with per-client keys, rate limits, validation and a hash-chained audit log | 51 |
| Node.js | [order-saga-ai](projects/nodejs/order-saga-ai) | TypeScript order saga with a transactional outbox, idempotent consumers, dead letters, tracing and an LLM issue agent held in check by code guardrails | 57 |

Test counts are from local runs of each project's test suite.

## Repository layout

```
projects/
  java/
    multi-tenant-llm-gateway/      Java 21, Spring Boot 3.4, Maven
    realtime-fraud-decisioning/    Java 21 service plus a Python training pipeline
  python/
    model-serving-canary-shadow/   FastAPI, scikit-learn
    llm-eval-harness/              CLI, pydantic, jsonschema, httpx
    doc-qa-citations/              FastAPI, SQLite, numpy, pypdf
  nodejs/
    mcp-tool-server/               TypeScript, MCP SDK, express, zod
    order-saga-ai/                 TypeScript, Fastify, node:sqlite, OpenTelemetry, zod
docs/diagrams/                     scripts that draw every project's docs/architecture.png
.github/workflows/                 one CI workflow per project, triggered only by changes to that project
```

Every project is self contained: change into its folder and follow its README. Nothing is shared between projects at build time.

## Conventions across the projects

* **Runs offline.** No API key is needed to run, test or demo anything. Where a project calls a language model, a deterministic stand-in takes its place and is labelled as a stand-in, not a model. Setting `OPENAI_API_KEY` or `ANTHROPIC_API_KEY` switches on real adapters, which use plain HTTP rather than vendor SDKs and are tested against mocked transports.
* **Guardrails in code.** Model output is parsed and validated (pydantic, zod, JSON schema) before anything acts on it, and anything malformed or out of policy falls back to a safe path such as a refusal, a human review queue or a failed gate.
* **Synthetic data only.** Every dataset, document, catalog and customer is generated or invented for the project. No employer or customer data is used.
* **Measured numbers only.** Every metric, latency and output shown in a README comes from running that project's code locally on its sample data, and says so.
* **CI per project.** Each workflow in `.github/workflows/` runs only when its project changes: build, tests, and a smoke run (for example the eval gate must pass for the good agent and fail for the degraded one).

## Diagrams

Each project's `docs/architecture.png` is drawn by a script in `docs/diagrams/` with Pillow, so a diagram can be updated with the code:

```bash
python docs/diagrams/order-saga-ai_diagram.py projects/nodejs/order-saga-ai/docs/architecture.png
```

## Built with AI assistance

These projects were developed with Claude Code as an AI coding assistant. Every command and every number in the READMEs was produced by running the code in this repository locally on the sample data.

## License

MIT, see [LICENSE](LICENSE).
