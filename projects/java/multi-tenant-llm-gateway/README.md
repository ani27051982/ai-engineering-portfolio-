# Multi-Tenant LLM Gateway

[![java / multi-tenant-llm-gateway](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-multi-tenant-llm-gateway.yml/badge.svg?branch=main)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-multi-tenant-llm-gateway.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/java-multi-tenant-llm-gateway.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-multi-tenant-llm-gateway.yml)
![Java](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.4-6DB33F?logo=springboot&logoColor=white)
![Angular](https://img.shields.io/badge/Angular-22-DD0031?logo=angular&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Event%20Streaming-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-pgvector-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Cache-DC382D?logo=redis&logoColor=white)
![JUnit 5](https://img.shields.io/badge/JUnit%205-Automated%20Testing-25A162?logo=junit5&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Manifests-326CE5?logo=kubernetes&logoColor=white)

A Java 21 and Spring Boot 3.4 gateway that sits between applications and large language model providers. It authenticates each caller as a tenant, enforces per-tenant model, tool, rate and token budget policies, routes each logical model to an ordered list of providers with automatic fallback, caches responses, grounds answers in a tenant-isolated document store (RAG), runs tool calls on the model's behalf, and records usage and cost for every request.

With `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` set it runs as a multi-replica service: PostgreSQL with pgvector holds tenants, API key hashes, the RAG chunks, the audit trail and the usage ledger; Redis holds the rate limits, token budgets and response cache that all replicas share; Kafka carries one usage event per request from the API to a separate billing worker that aggregates them into per-tenant daily totals exactly once. With none of them set it runs fully in memory, as before.

This is a reference implementation that I built from scratch to show how I structure such a gateway. It runs offline out of the box: a deterministic `echo` provider stands in for a real model, so every feature can be tried and tested without API keys. Real OpenAI and Anthropic adapters switch on when their keys are present.

The **Gateway Console** (`frontend/`, Angular 22 with Angular Material) is a web UI on the same API: a tenant overview with budget, spend by provider and model and cache hit rate, a chat playground that shows how each request was served, the tenant's RAG collection with a retrieval check, the usage ledger with CSV export, and admin views. See [Web UI](#web-ui).

## Architecture

![Multi-Tenant LLM Gateway architecture: request path, usage pipeline and stores](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    ui([Gateway Console<br/>Angular + nginx]) -->|HTTPS /api<br/>X-Api-Key, X-Admin-Key| audit_in
    client([Client app]) -->|POST /v1/chat<br/>X-Api-Key| audit_in[Audit interceptor]
    audit_in --> auth[Tenant auth<br/>SHA-256 key hash lookup]
    auth --> policy[Tenant policy<br/>model and tool allow-list<br/>shared token bucket RPM]
    policy --> cache{Response cache<br/>tenant + model + prompt}
    cache -->|hit| resp([Response<br/>cached: true])
    cache -->|miss| rag[RAG augmenter]
    rag -->|tenant_id in every query| pg
    rag --> budget[Token budget<br/>atomic reserve]
    budget --> router[Model router<br/>ordered fallback<br/>per-attempt timeout]
    router --> p1[OpenAI adapter]
    router --> p2[Anthropic adapter]
    router --> p3[Echo provider<br/>offline default]
    router --> p4[Failing provider<br/>fallback demo]
    router -->|model asks for a tool| tools[Tool registry<br/>calculator, current_time]
    tools -->|result fed back| router
    router --> resp2([Response<br/>provider, attempts, usage])
    audit_in -.->|every request, async<br/>bounded queue| topic[[Kafka gateway.usage<br/>3 partitions, key = tenant id]]
    topic --> billing[Billing worker<br/>group gateway-billing<br/>ack after commit]
    billing -->|dedupe on request id| pg[(PostgreSQL + pgvector<br/>tenants, key hashes, chunks HNSW,<br/>audit, ledger, daily totals)]
    billing -.->|poison or retries exhausted| dlt[[gateway.usage.DLT]]
    policy <--> redis[(Redis<br/>token buckets, budgets,<br/>response cache)]
    cache <--> redis
    budget <--> redis
    auth --> pg
    admin([Admin]) -->|X-Admin-Key<br/>audit, pipeline, API keys| pg
```

</details>

Request pipeline in `ChatService` (the numbers match the diagram):

1. **Audit interceptor** starts a timer and assigns an `X-Request-Id`. It runs first, so even rejected requests are recorded.
2. **Tenant auth** hashes `X-Api-Key` with SHA-256 and looks the hash up (Postgres, cached per instance for 30 s) or returns 401.
3. **Policy** rejects disallowed models or tools (403) and requests over the per-minute quota (429 with `Retry-After`). With Redis the token bucket is shared by all replicas.
4. **Cache** returns an earlier answer for the same tenant, model and normalised prompt (Redis, 5 minute TTL). Only a non-empty answer from the first provider that was tried is stored, so the `echo` stand-in is not repeated after a short outage of the real provider.
5. **RAG** retrieves the top chunks from the caller's own documents only (pgvector, HNSW index, `tenant_id` in every query) and prepends them as context.
6. **Budget** reserves the prompt estimate from the monthly token budget in one atomic step (429 when it would be exceeded) and corrects the reservation to the real count afterwards. The answer and later tool rounds are not known in advance, so the last request of a budget can go over it. With Redis the budget is shared by all replicas; without it each process counts its own, starting from the ledger's total when Postgres is on.
7. **Router** tries each provider target in order, skipping unconfigured ones and moving on after an error or timeout.
8. **Tool loop** runs any tool the model asks for, feeds the result back and calls the model again (bounded rounds).
9. **Usage event**: when the request completes, one usage and audit event (tokens, cost, status, latency) goes into a bounded in-process queue. A request that fails after a provider call was answered (a later tool round, a refusal with reported tokens) is charged for those tokens. A background thread publishes it to Kafka, or writes it to Postgres directly when Kafka is off. The request never waits for either.

## Design decisions

* **Logical models, not vendor models.** Clients ask for `fast` or `smart`. Operators decide in configuration which vendor models serve each name and in what order, so a provider outage or price change is a config edit, not a client release.
* **Fallback is explicit and visible.** Every response lists the routing `attempts` with outcome (`OK`, `FAILED`, `TIMEOUT`, `SKIPPED`) and latency. Each attempt runs on a virtual thread with a hard timeout, so a hung upstream cannot pin a request thread.
* **Tenant isolation is enforced in SQL, with row-level security as a backstop.** Every query on the document tables carries `tenant_id = ?`, and the `VectorStore` API takes the tenant id on every call, so a cross-tenant query cannot be expressed through the gateway. The tables also have row-level security policies keyed on a per-transaction setting (`app.tenant_id`). I chose the explicit filter as the primary mechanism because it works for every role, keeps query plans obvious and is what the integration tests assert; RLS is defence in depth against a future query that forgets the filter, and it only applies when the gateway connects as a role that is neither superuser nor `BYPASSRLS`. Cache keys and Redis keys start with the tenant id for the same reason.
* **Policy before spend.** Allow lists, rate limits and budgets are all checked before any provider is called. Cache hits count toward the request rate but cost no tokens.
* **Shared state where replicas must agree, local state where they need not.** The per-minute quota and the monthly budget must hold across replicas, so they live in Redis and change in one Lua script each (check and update are one atomic step). Tenant lookups are cached per instance for 30 s, which is also the longest a revoked key keeps working.
* **The request path never waits for Kafka or the ledger.** Usage events go through a bounded queue with a non-blocking `offer`; a full queue drops and counts the event instead of adding latency or memory. A quarter of the queue is kept for billable events, so a flood of refused requests cannot push out paid usage. The budget that protects spend is enforced in Redis on the request path, so a slow ledger does not open a hole in it.
* **Billing is exactly-once in effect, not in transport.** The producer is idempotent, the consumer commits its offset only after the database transaction, and the transaction starts by inserting the request id into `audit_records` with `ON CONFLICT DO NOTHING`. A redelivered event inserts nothing and changes no totals.
* **Upstream errors are named, not quoted.** The routing `attempts` show the HTTP status or the kind of error of a failed provider call. The vendor's own text can name the operator's key or account, so it only goes to the debug log (`logging.level.dev.akdubey.llmgateway.provider=DEBUG`).
* **API keys are stored as hashes.** Only SHA-256 hashes reach Postgres; a new key is shown once by the admin endpoint. Keys are long random values, so a fast hash is enough and keeps the lookup an indexed equality.
* **A text tool protocol owned by the gateway.** A model asks for a tool by replying `/tool <name> <arguments>`. The gateway parses that, checks the tool is both offered in the request and allowed for the tenant, runs it and loops. Keeping the protocol in the gateway lets every provider adapter stay a plain chat client.
* **Safe tools only.** The calculator is a small recursive descent parser over `+ - * /` and parentheses; nothing is passed to a script engine. Results are exact, and an endless fraction is rounded once, to 34 digits. Tool errors are returned to the model as text instead of failing the request.
* **Plain `RestClient` adapters.** No vendor SDKs or AI frameworks, so the dependency tree stays small.
* **Placeholder embeddings.** RAG uses a hashed bag of words embedding (512 dimensions, L2-normalised) so it needs no model. The `Embedder` interface is where an embedding model would plug in; the pgvector column size follows `gateway.rag.embedding-dimensions`.
* **Fail fast on bad config, degrade on store outages.** Startup aborts if a tenant references a model with no route, an unknown tool, or a route references an unregistered provider. At run time a Redis or Kafka outage degrades the gateway (see below) instead of failing requests.

## Features

* Tenants with id, allowed models, requests per minute, monthly token budget and allowed tools: from `application.yml`, or in Postgres (seeded from the same configuration on first start)
* `X-Api-Key` authentication against SHA-256 key hashes (401 on unknown key) and a separate `X-Admin-Key` for admin endpoints
* Admin API to issue an additional API key for a tenant; the plaintext is returned once and only its hash is stored
* 403 for disallowed models or tools, 429 with `Retry-After` for rate limit or exhausted budget, 502 when every provider fails
* `LlmProvider` abstraction with `EchoProvider`, `OpenAiProvider`, `AnthropicProvider` and `FailingProvider`
* Ordered fallback per logical model with per-attempt timeout
* Response cache with TTL, keyed by tenant, model and normalised prompt (Caffeine in memory, or Redis shared by replicas), invalidated for a tenant when it ingests a document
* Tenant-filtered RAG with document ingest and retrieval sources in the response (in memory, or pgvector with an HNSW index)
* Tool calling with a `ToolRegistry` (`calculator`, `current_time`) and per-tenant allow lists
* Cost per request from a per-model price table, in the usage ledger and in `GET /v1/usage`
* Usage and audit event for every API request, including rejected ones and admin calls (tenant id `admin`), published to Kafka and aggregated by a billing consumer group, or written to Postgres directly
* Audit trail at `GET /v1/admin/audit` and as JSON log lines; pipeline counters and consumer lag at `GET /v1/admin/pipeline`
* Uniform JSON errors via `@RestControllerAdvice`: a caller's mistake is a 4xx with a code, and a body over 2 MB is refused with 413
* Actuator health with liveness and readiness probes, graceful shutdown
* Read endpoints for a console: the caller's tenant profile, its document list, its recent usage records and its month's spend grouped by model and provider
* A web console (Angular) for tenants and operators, served by nginx with `/api` proxied to the gateway

## Quick start

Requirements: JDK 21 and Maven 3.9.

```bash
mvn spring-boot:run
# or
mvn -B package && java -jar target/multi-tenant-llm-gateway-0.1.0.jar
```

This runs everything in memory. To use the stores, point the gateway at them; each variable switches on its Spring profile (`postgres`, `redis`, `kafka`) and they can be used one at a time or together:

```bash
export DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/llm_gateway
export REDIS_URL=redis://localhost:6379/1
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
java -jar target/multi-tenant-llm-gateway-0.1.0.jar
# The following 3 profiles are active: "postgres", "redis", "kafka"
# Successfully applied 3 migrations to schema "public", now at version v3
# tenant seed: 2 tenants, 2 policies, 2 api key hashes inserted, 0 replaced keys revoked (2 configured)
# Started LlmGatewayApplication in 5.857 seconds
```

The default configuration defines two demo tenants:

| Tenant | API key | Models | Requests per minute | Monthly tokens | Tools |
|---|---|---|---|---|---|
| `alpha` | `alpha-local-key` | `fast`, `smart`, `resilient` | 60 | 200000 | `current_time`, `calculator` |
| `beta` | `beta-local-key` | `fast` | 5 | 20000 | `calculator` |

The admin key is `admin-local-key`. All of these are local demo values; override them with environment variables (`ALPHA_API_KEY`, `BETA_API_KEY`, `GATEWAY_ADMIN_KEY`) anywhere else.

To change a tenant's configured key later, change the variable and restart. With Postgres on, the start revokes the keys that were configured for that tenant before; other running replicas stop accepting them within 30 s, the key lookup cache. Keys issued through the admin API stay valid (one that was issued with the label `config`, which used to be allowed, counts as a configured key). The rules for a rollout, when replicas with the old and the new key run side by side:

* The newest configured key wins. A replica that restarts with the old key changes nothing: its log warns that its key is revoked, and the new key keeps working.
* A revoked key is never made valid again, so going back to the previous configuration does not bring the old key back. Configure another new key instead.
* Clients need the new key as soon as the first new replica starts. To overlap the two, issue a second key through the admin API first and move the clients to it.
* The two demo keys never take the place of another key. A start without `ALPHA_API_KEY` or `BETA_API_KEY` on a database where that tenant already had its own configured key adds and revokes nothing for the tenant, and the log warns that the variable may be missing. A real configured key revokes a demo key, whichever is newer.

Two kinds of key stay valid although the configuration no longer names them, and the start logs a warning for both:

* A configured key that is newer than the one configured now. That happens on a database from before configured keys were followed, when the key was changed and then changed back.
* A key that was issued through the admin API and then put into the configuration. It keeps its own label, so a later change of the configuration does not revoke it. Revoke it in SQL when it is no longer needed.

There is no endpoint to revoke an issued key. In SQL it is `UPDATE api_keys SET revoked_at = now() WHERE key_id = 'key_...'`, and `UPDATE tenants SET active = false WHERE tenant_id = '...'` for a tenant that was removed from the configuration, whose keys otherwise stay valid.

To use the web console against the running gateway (Node 22):

```bash
cd frontend && npm ci && npm start     # ng serve on http://localhost:4200, /api proxied to localhost:8080
```

Open http://localhost:4200, enter `alpha-local-key` on the API keys page, and optionally `admin-local-key` as the admin key.

The sample outputs below come from one local run of the jar with all three stores on (PostgreSQL 16 with pgvector 0.6.0, Redis 7, Apache Kafka 3.9.0, each on localhost). The run used another local port and a uniquely named topic and consumer group on a shared broker; they are shown here as port 8080 and the default names. Ids, timestamps and latencies will differ on your machine. Token counts are local estimates (about four characters per token) from the echo provider, and costs use the illustrative price table in `application.yml`, not vendor billing figures.

### Chat

```bash
curl -s localhost:8080/v1/chat \
  -H 'X-Api-Key: alpha-local-key' -H 'Content-Type: application/json' \
  -d '{"model":"fast","messages":[{"role":"user","content":"Explain a token bucket in one line"}]}'
```

```json
{"id":"req_2dca109da0dd4ae7","model":"fast","provider":"echo","providerModel":"echo-fast",
 "content":"[echo:echo-fast] Explain a token bucket in one line","cached":false,
 "attempts":[{"provider":"openai","outcome":"SKIPPED","latencyMs":0,"error":"not configured"},
             {"provider":"echo","outcome":"OK","latencyMs":7,"error":null}],
 "usage":{"promptTokens":13,"completionTokens":13,"totalTokens":26}}
```

Send `"  explain a TOKEN bucket in one line "` and the response comes back with `"cached":true` and zero token usage: case and whitespace differences still hit the cache, and with Redis any replica can serve the hit.

### Fallback

The `resilient` model routes to a provider that always fails, then to `echo`:

```bash
curl -s localhost:8080/v1/chat \
  -H 'X-Api-Key: alpha-local-key' -H 'Content-Type: application/json' \
  -d '{"model":"resilient","messages":[{"role":"user","content":"Hello"}]}'
```

```json
{"provider":"echo","providerModel":"echo-resilient","content":"[echo:echo-resilient] Hello",
 "attempts":[{"provider":"failing","outcome":"FAILED","error":"failing simulated upstream failure (HTTP 503)"},
             {"provider":"echo","outcome":"OK"}], "...": "..."}
```

### RAG with tenant isolation

Ingest a document into tenant `alpha`:

```bash
curl -s localhost:8080/v1/tenants/alpha/documents \
  -H 'X-Api-Key: alpha-local-key' -H 'Content-Type: application/json' \
  -d '{"documentId":"runbook","text":"The on-call rotation changes every Monday at 10:00 UTC. Database failover is triggered from the ops console."}'
# {"tenantId":"alpha","documentId":"runbook","chunks":1}
```

Ask with `useRag` as `alpha`:

```bash
curl -s localhost:8080/v1/chat \
  -H 'X-Api-Key: alpha-local-key' -H 'Content-Type: application/json' \
  -d '{"model":"fast","useRag":true,"messages":[{"role":"user","content":"When does the on-call rotation change?"}]}'
```

The response includes `"ragSources":[{"documentId":"runbook","chunkIndex":0,"score":0.267}]` and the echo provider shows the retrieved passage in its content. The same request with `X-Api-Key: beta-local-key` returns no `ragSources` and no passage, because `beta`'s queries only see `beta`'s rows. Posting to `/v1/tenants/alpha/documents` with beta's key returns 403 `tenant_mismatch`.

### Tool call

The echo provider simulates a model asking for a tool when the user message starts with `/tool`:

```bash
curl -s localhost:8080/v1/chat \
  -H 'X-Api-Key: alpha-local-key' -H 'Content-Type: application/json' \
  -d '{"model":"fast","tools":["calculator"],"messages":[{"role":"user","content":"/tool calculator (19.99*3)-5"}]}'
```

```json
{"content":"[echo:echo-fast] calculator returned: 54.97",
 "toolCalls":[{"name":"calculator","arguments":"(19.99*3)-5","result":"54.97"}], "...": "..."}
```

`attempts` lists both model calls (the one that requested the tool and the one that answered).

### Policy errors

```bash
# 401: unknown key
curl -s -o /dev/null -w '%{http_code}\n' localhost:8080/v1/chat \
  -H 'X-Api-Key: wrong' -H 'Content-Type: application/json' \
  -d '{"model":"fast","messages":[{"role":"user","content":"hi"}]}'

# 403: beta may not use "smart"
curl -s localhost:8080/v1/chat \
  -H 'X-Api-Key: beta-local-key' -H 'Content-Type: application/json' \
  -d '{"model":"smart","messages":[{"role":"user","content":"hi"}]}'
# {"status":403,"error":"model_not_allowed","message":"Tenant 'beta' is not allowed to use model 'smart'",...}

# 429: beta allows 5 requests per minute (one was used by the RAG request above)
for i in 1 2 3 4 5 6; do
  curl -s -o /dev/null -D - localhost:8080/v1/chat \
    -H 'X-Api-Key: beta-local-key' -H 'Content-Type: application/json' \
    -d "{\"model\":\"fast\",\"messages\":[{\"role\":\"user\",\"content\":\"burst $i\"}]}" | grep -iE '^HTTP|retry-after'
done
# HTTP/1.1 200, 200, 200, 200, then HTTP/1.1 429 with Retry-After: 12, twice
```

### Usage, audit, API keys and the pipeline

```bash
curl -s localhost:8080/v1/usage -H 'X-Api-Key: alpha-local-key'
# {"tenantId":"alpha","period":"2026-12","requests":5,"cacheHits":1,"promptTokens":129,"completionTokens":100,
#  "totalTokens":229,"costUsd":0.00021450,"monthlyTokenBudget":200000,"remainingTokens":199771,"requestsPerMinute":60}

curl -s 'localhost:8080/v1/admin/audit?limit=2' -H 'X-Admin-Key: admin-local-key'
# [{"requestId":"req_e1f7ac633a4b4f25","method":"POST","path":"/v1/chat","tenantId":"beta","model":"fast",
#   "provider":null,"latencyMs":4,"cacheHit":false,"status":429,"tokenEstimate":0}, ...]

curl -s -X POST localhost:8080/v1/admin/tenants/beta/api-keys -H 'X-Admin-Key: admin-local-key'
# 201 {"tenantId":"beta","keyId":"key_34bdce853f14","apiKey":"gw_kMLW4oz3..."}   (shown once; only the hash is stored)

curl -s localhost:8080/v1/admin/pipeline -H 'X-Admin-Key: admin-local-key'
# {"profiles":["postgres","redis","kafka"],
#  "dispatcher":{"queueDepth":0,"sink":"kafka","accepted":19,"dropped":0,"handled":19,"failed":0},
#  "redis":{"keyPrefix":"gw:","rateLimiterFallbacks":0,"cacheErrors":0,"budgetFailures":0},
#  "kafka":{"publisher":{"topic":"gateway.usage","sent":19,"acked":19,"failed":0,"rejectedOnProduce":0},
#           "billingConsumer":{"recorded":10,"auditOnly":9,"duplicates":0,"poison":0,"failedAttempts":0},
#           "billingLag":{"group":"gateway-billing","lagByPartition":{"0":0,"1":0,"2":0},"totalLag":0}}}

curl -s localhost:8080/actuator/health
# {"status":"UP","groups":["liveness","readiness"]}
```

With Postgres on, `/v1/usage` and `/v1/admin/audit` read the database, which the billing consumer fills asynchronously, so they trail the requests by the pipeline delay (the run above read them 3 seconds later, with lag 0). Of the 19 events, 10 were billable chat requests (ledger rows) and 9 were rejected, non-chat or admin requests (audit rows only; the pipeline call itself is counted after it has answered). Audit entries also appear in the application log as JSON lines from the `AUDIT` logger, written on the request thread whatever happens to the pipeline. A model name or path longer than the event schema allows is cut in both. Two kinds of request are missing from the audit. A wrong method on a known path (405) is answered by Spring before the audit interceptor runs. An unusual method (such as `PROPFIND`) on an unknown path is in the `AUDIT` log lines, but with Kafka on it does not reach `audit_records`: the event schema knows only `GET`, `POST`, `PUT`, `PATCH`, `DELETE`, `HEAD` and `OPTIONS`, so the publisher refuses the event and counts it as `rejectedOnProduce`.

## Web UI

`frontend/` holds the **Gateway Console**, a separate deployable that talks to the gateway over its HTTP API only.

Stack: Angular 22 (standalone components, signals and `httpResource`, the built-in control flow, zoneless change detection, OnPush everywhere), Angular Material 22, strict TypeScript, ESLint with angular-eslint (template accessibility rules on), Prettier. Unit tests use the Vitest runner of `@angular/build:unit-test` with jsdom, so they need no browser, and mock the API with `HttpTestingController`.

| Screen | What it shows | API |
|---|---|---|
| API keys | Enter the tenant key and, optionally, the admin key. Each key is checked against the gateway before it is kept, in `sessionStorage` for this tab only; nothing is built into the bundle. | `GET /v1/tenant`, `GET /v1/admin/pipeline` |
| Overview | Requests, cache hit rate, tokens and spend this month, monthly token budget used and left, spend by model and provider with each row's share, and the tenant's policy (models, tools, requests per minute) | `GET /v1/tenant`, `/v1/usage`, `/v1/usage/breakdown` |
| Playground | Chat as the tenant: model, RAG on or off, allowed tools, system prompt, multi-turn history. For each answer: provider and provider model, `offline stand-in` for `echo`, cached or not, `fallback used` with every routing attempt (outcome, latency, error), tokens, cost from the usage ledger, retrieved sources and tool calls | `POST /v1/chat`, `GET /v1/usage/records` |
| Documents | The tenant's RAG collection (document id, chunks, last ingest), ingest from a text box or a local file (200,000 characters like the API; ids are limited to letters, digits and `. _ : -`, while the API takes any id up to 200 characters), and a retrieval check that asks a question with RAG on and lists the chunks and scores the gateway retrieved | `GET` and `POST /v1/tenants/{id}/documents`, `POST /v1/chat` |
| Usage and billing | The newest 50, 200 or 1000 ledger rows: time, request id, model, provider, cache hit, tokens, cost; totals of the listed rows; CSV export (formula cells neutralised) | `GET /v1/usage/records` |
| Admin | Usage pipeline counters and active stores, the audit trail with a tenant filter, and API key issue (the new key is shown once with a copy button) | `GET /v1/admin/pipeline`, `/v1/admin/audit`, `POST /v1/admin/tenants/{id}/api-keys` |

Every page has loading, empty and error states. When the gateway cannot be reached the page says so ("The gateway API is not reachable (HTTP 502). Check that the backend is running.") with a Retry button; gateway errors are shown with their code and message (for example `model_not_allowed`, or `rate_limited` with its `Retry-After`). Everything shown comes from the API; the console has no sample data. The tenant key is only sent as `X-Api-Key` and the admin key only as `X-Admin-Key` to `/api/v1/admin/*`, both only to the console's own origin.

How it reaches the API: the browser calls `/api/...` on the console's own origin. `ng serve` forwards it to `http://localhost:8080` (`frontend/proxy.conf.json`), and in the container nginx forwards it to `API_UPSTREAM` (default `http://gateway:8080`, the compose service), with the `/api` prefix removed. The gateway therefore needs no CORS configuration. nginx passes on `/api/v1/` only and answers 404 for anything else under `/api/`, so the actuator endpoints, which have no key, are not reachable through the console. With Postgres on, the usage records and breakdown come from the ledger, which the billing worker writes asynchronously, so the playground retries the cost lookup twice and otherwise says the row is not in the ledger yet.

```bash
cd frontend
npm ci
npm start                 # dev server on :4200 with the /api proxy; the gateway must run on :8080
npm run lint              # ESLint (angular-eslint, typescript-eslint)
npm run format:check      # Prettier
npm run typecheck         # tsc on the app and the specs
npm test                  # Vitest + jsdom, no browser
npm run build             # production build in dist/gateway-console/browser
```

The container image (`frontend/Dockerfile`) builds with `node:22-alpine` and serves the result with `nginxinc/nginx-unprivileged:1.27-alpine` on port 8080 as a non-root user. The nginx config (`frontend/nginx/default.conf.template`, rendered by the image's envsubst step with `API_UPSTREAM` only) serves the single page app with a history fallback, sets a Content-Security-Policy (scripts from `'self'` only), `X-Content-Type-Options`, `X-Frame-Options`, `Referrer-Policy` and `Permissions-Policy`, gzips text responses, caches hashed assets for a year and `index.html` not at all, answers `/healthz` for the `HEALTHCHECK` and the probes, and proxies `/api/v1/` to the gateway with a 120 s read timeout for slow providers. No image was built here (no Docker daemon), but the same nginx config, rendered the same way, was run locally with nginx 1.24 in front of the jar: deep links returned `index.html` with the security headers, `/healthz` answered, JavaScript was served gzipped with the one-year cache header, and ingest, document list, chat with RAG and fallback, usage records, breakdown and the admin pipeline all worked through `/api/` (and beta's key got 403 on alpha's documents). That run was made before the proxy was narrowed from `/api/` to `/api/v1/`; `DeploymentFilesTest` checks the rule, but it was not run in nginx again.

There are no screenshots: this environment has no browser to take one with.

## Data stores

All three stores are optional and independent. Without them the gateway keeps its in-memory implementations, which is how the offline tests and the default run work.

### PostgreSQL with pgvector (`DATABASE_URL`)

The system of record. Flyway applies three migrations on startup (`src/main/resources/db/migration`), and HikariCP pools connections (10 at most). All SQL is parameterised.

| Table | What | Keys and indexes |
|---|---|---|
| `tenants` | tenant id, display name, active flag | PK `tenant_id` (checked against `^[a-z0-9][a-z0-9_-]{0,62}$`) |
| `tenant_policies` | allowed models and tools (`text[]`), requests per minute, monthly token budget | PK and FK `tenant_id` |
| `api_keys` | SHA-256 hash (`bytea`, 32 bytes), label, `revoked_at` | PK `key_id`, unique `key_hash`, index on `tenant_id` |
| `audit_records` | every API request: status, latency, model, provider, tokens | PK `request_id` (the idempotency key), indexes on `occurred_at` and `(tenant_id, occurred_at)` |
| `usage_ledger` | one row per billable chat request (served, or failed after provider calls that cost tokens): prompt and completion tokens, `cost_usd numeric(18,8)` | PK and FK `request_id`, FK `tenant_id`, index `(tenant_id, occurred_at)` |
| `usage_daily` | per tenant and UTC day: requests, cache hits, tokens, cost | PK `(tenant_id, usage_date)`, updated with `INSERT ... ON CONFLICT DO UPDATE` |
| `documents` | one row per ingested document and its chunk count | PK `(tenant_id, document_id)` |
| `document_chunks` | chunk text and `vector(512)` embedding | HNSW index `vector_cosine_ops` (m 16, ef_construction 64), index on `tenant_id`, unique `(tenant_id, document_id, chunk_index)` |

Why Postgres: tenants, keys and money need constraints and transactions; the ledger and the daily totals change in one transaction per event; and pgvector keeps the RAG chunks next to the tenant data, so isolation is a `WHERE` clause and a foreign key rather than a second system. Tenants and policies are seeded from `application.yml` on first start (`INSERT ... ON CONFLICT DO NOTHING`), after which Postgres is the source. Only the configured API key is followed after that (see [Quick start](#quick-start)); keys from the configuration carry the label `config`, which the admin API refuses.

Without Kafka the usage events are written here directly. While the database is away the writer keeps trying the same event (200 ms, doubling, at most 5 s) and the others wait in the bounded queue, so a restart or failover loses nothing until that queue is full or the gateway itself is stopped.

Without Redis the token budget starts from the month's total in `usage_daily`, read when a tenant's first request of the process (or of the month) arrives. If the database is away at that moment, that tenant's requests wait once, for at most the connection timeout of 3 s, are then allowed, and are counted from zero; the read is tried again every 30 s. When it succeeds, the ledger rows since the counter began are left out of the total, because the process has already counted them.

Vector search runs `ORDER BY embedding <=> ? LIMIT k` with `WHERE tenant_id = ?` and `SET LOCAL hnsw.ef_search = 100`. HNSW applies the tenant filter after the index scan, so for a tenant with a small share of a large table some of the `ef_search` candidates belong to other tenants and are discarded; raising `ef_search`, a partial index per large tenant, or partitioning by tenant are the remedies. For small tables the planner prefers a plain sort, which is why the integration test checks the HNSW plan with sorting and the other scan types switched off.

Row-level security on `documents` and `document_chunks`: see Design decisions. The integration test proves it with a separate non-superuser role. The compose file and the kind overlay connect as the image's superuser for simplicity, so there only the SQL filter applies; a production deployment would give the gateway its own non-superuser role.

### Redis (`REDIS_URL`)

Shared state across replicas, every key under the prefix `gw:` (`REDIS_KEY_PREFIX`) in the DB index at the end of `REDIS_URL` (1 in the examples here, 0 when the URL has none), with the tenant id in braces so one tenant's keys share a Redis Cluster slot.

| Key | Use | TTL |
|---|---|---|
| `gw:rl:{tenant}` | token bucket (hash: tokens, timestamp), one Lua script per request using the Redis clock | refill time + 1 s (61 s for a 60 per minute quota) |
| `gw:budget:{tenant}:YYYY-MM` | tokens used this month; Lua reserves the prompt estimate only if it fits, then a second script settles the real count, on an existing counter only | until 7 days after the month ends |
| `gw:budget:{tenant}:YYYY-MM:open` | the reservations that counter holds (hash: reservation id, tokens). Settling takes back what is stored here, so an estimate is never taken from a counter that does not hold it, and a reservation whose answer was lost in a timeout is not counted twice | as the counter; gone when no request is open |
| `gw:cache:{tenant}:<generation>:<model>:<sha256>` | cached chat response (JSON) | `gateway.cache.ttl`, 5 minutes |
| `gw:cache-gen:{tenant}` | cache generation, incremented on document ingest so every replica stops reading the old entries. A request keeps the generation it started with, so an answer from the old documents is never stored as a new one | none (one small counter per tenant) |

A missing budget counter (new month, or Redis lost its data) is seeded with `SET NX` from the Postgres daily totals, or from zero without Postgres, also when it disappears while a request is in flight. In the local run above, the keys after the session were `gw:rl:{alpha}` and `gw:rl:{beta}` (TTL 44 s left), seven cache entries (TTL 283 s left; alpha's entry written after the ingest carries generation 1, and the `resilient` answer is not there because it came from a fallback), `gw:cache-gen:{alpha}` and the two budget counters (TTL 1969717 s, about 22.8 days, left on 16 December).

When Redis is down or slow (command timeout 250 ms, connect timeout 500 ms), nothing fails: the rate limiter falls back to this replica's own token bucket (the limit becomes per replica but stays bounded), the budget check fails open and is counted (the spend still reaches the ledger, and `/v1/usage` shows the ledger's total), and the cache reads as a miss. If the generation could not be incremented on an ingest, that replica makes up for it before it uses the tenant's cache again; until then other replicas can serve answers from the old documents for up to the 5 minute TTL. The counters `rateLimiterFallbacks`, `budgetFailures` and `cacheErrors` in `/v1/admin/pipeline` show it. Readiness does not include Redis, so pods are not taken out of service for it. `RedisUnavailableTest` checks this against a closed port.

### TLS and managed services

The same variables work against the local containers and against RDS, Azure Database for PostgreSQL, Cloud SQL, ElastiCache, Azure Cache for Redis, Memorystore, MSK, Event Hubs and Google Cloud Managed Service for Apache Kafka. Unset, everything stays as it was: plain `redis://`, PLAINTEXT Kafka and no `sslmode`.

| Variable | Default | What it does |
|---|---|---|
| `DATABASE_URL` | unset | `postgresql://user:pass@host:5432/db?sslmode=require` (the form Terraform writes) becomes `jdbc:postgresql://host:5432/db?sslmode=require` plus user and password; the query string is kept. pgJDBC encrypts with `require` without checking the certificate, checks it against `sslrootcert` with `verify-ca` or `verify-full`, and uses `prefer` when no `sslmode` is given. Any other `sslmode` value stops the startup. |
| `REDIS_URL` | unset | `rediss://:token@host:6380/N` turns TLS on, verified against the JVM trust store (ElastiCache, Azure Cache for Redis). Special characters in the token are percent-encoded, above all `/` as `%2F` (Azure's base64 keys contain it); `+` may stay as it is. A URL that cannot be read stops the startup without printing the token. The same holds for the password in `DATABASE_URL`. |
| `REDIS_CA_CERT` | unset | PEM text or the path of a PEM file with a private CA (Memorystore's); loaded as the Spring Boot SSL bundle `gateway-redis` that the Redis connection uses. Rejected unless `REDIS_URL` is `rediss://`. |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | unset | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`; required with a SASL protocol. `OAUTHBEARER` (MSK IAM, the Google Cloud default) is rejected with a message, because this client ships no token provider. |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | unset | Required with a SASL protocol; become `sasl.jaas.config` with `PlainLoginModule` or `ScramLoginModule`. Event Hubs: `$ConnectionString` and the namespace connection string. |
| `KAFKA_SSL_CA_LOCATION` | unset | PEM file with the broker's CA (`ssl.truststore.type=PEM`); without it the JVM trust store is used, which holds the public CAs of the three managed services. |
| `KAFKA_REPLICATION_FACTOR` | `1` | Replication factor when the gateway creates `gateway.usage` and its DLT (3 in the cloud overlays); `GATEWAY_KAFKA_REPLICATIONFACTOR` still overrides it. |
| `KAFKA_CREATE_TOPICS` | `true` | `false` when the topics come from an admin or Terraform (Event Hubs) |
| `KAFKA_COMPRESSION_TYPE` | `lz4` | `none`, `gzip`, `snappy`, `lz4` or `zstd` for the usage events; an empty value stops the startup. The Kafka endpoint of Event Hubs accepts `gzip` or `none` only; the Azure overlay sets `gzip`. |

`StoreProfiles` reads these before Spring starts and passes the Kafka settings as `spring.kafka.properties.*`, which Spring Boot hands to every producer, consumer and admin client (the lag reader's admin client copies them too). An invalid value stops the startup with a message that names the variable and never shows the password; the Kafka client itself logs `sasl.jaas.config = [hidden]`. `KafkaSecurityTest`, `RedisTlsTest` and `StoreProfilesTest` cover the mapping and the validation, build real Kafka producers, consumers and admin clients from the generated settings (PLAIN and both SCRAM variants with a PEM CA), and check that the Lettuce connection factory gets TLS and the CA bundle.

## Kafka design

* **Topics.** `gateway.usage` (3 partitions, 7 days retention in compose) carries one event per API request. `gateway.usage.DLT` has the same partition count, so a dead letter keeps its original partition number. Both are created by the compose and kind setups, and by the gateway itself if missing.
* **Key and ordering.** The key is the tenant id (`unauthenticated` for 401s), so one tenant's events are in order on one partition. The billing totals are sums and do not need order; the key gives per-tenant ordering for any later consumer (for example a per-tenant spend alert) and spreads load by tenant.
* **Producer.** `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5`, unlimited retries within `delivery.timeout.ms=30000`, lz4 compression (`KAFKA_COMPRESSION_TYPE`), `linger.ms=10`. The idempotent producer means a producer retry cannot write a duplicate or reorder a partition. Every record has the headers `schema-version` (1), `event-type` (`gateway.usage`), `x-request-id` (the same id as the HTTP response header, for correlation) and `content-type`.
* **Message.** JSON validated against `schemas/gateway.usage.v1.json` (JSON Schema 2020-12) before it is sent and again when it is consumed. A record from the local run:

```json
{"topic":"gateway.usage","partition":1,"offset":0,"key":"alpha",
 "headers":{"schema-version":"1","event-type":"gateway.usage","x-request-id":"req_2dca109da0dd4ae7","content-type":"application/json"},
 "value":{"schemaVersion":1,"requestId":"req_2dca109da0dd4ae7","occurredAt":"2026-12-16T04:51:05.726937296Z","tenantId":"alpha",
          "method":"POST","path":"/v1/chat","status":200,"latencyMs":488,"model":"fast","provider":"echo","providerModel":"echo-fast",
          "cacheHit":false,"billable":true,"promptTokens":13,"completionTokens":13,"totalTokens":26,"costUsd":0.000026}}
```

  (The 488 ms latency is the first request after startup; the next requests took single-digit milliseconds.)
* **Delivery semantics.** At-least-once with an idempotent consumer. The consumer group `gateway-billing` uses manual acknowledgement (`MANUAL_IMMEDIATE`): the offset is committed only after `UsageRecorder` has committed its transaction. That transaction inserts the request id into `audit_records` first; if the row exists, the event is a redelivery and nothing else is written. So a crash between commit and acknowledgement, a rebalance or a duplicate record changes no totals.
* **Retries and dead letters.** `DefaultErrorHandler` retries a failing record with exponential backoff (200 ms, doubling, at most 2 s, 3 retries) and then publishes it to `gateway.usage.DLT` with the exception class, message and stack trace and the original topic, partition, offset and timestamp in `kafka_dlt-*` headers, and commits past it. A database outage (no connection, restart, failover, deadlock) is not the record's fault: it is retried with the same backoff for as long as it lasts, and the records behind it wait in the topic, which keeps them for 7 days. A poison record (not JSON, wrong `schema-version`, schema violation, key that is not the event's tenant) raises `PoisonMessageException`, which is not retried and goes straight to the dead-letter topic. Retrying it could never succeed. Nothing reads the dead-letter topic back: after the cause is fixed, an operator copies the records to `gateway.usage` with their key and headers, and the dedupe on request id makes a double copy harmless.
* **Schema evolution.** New optional fields keep version 1 (`additionalProperties` is allowed and consumers ignore unknown fields). A breaking change gets `gateway.usage.v2.json` and `schema-version: 2`; consumers that know v2 are deployed first, because a consumer dead-letters versions it does not know rather than guessing.
* **Lag and metrics.** `/v1/admin/pipeline` shows publisher counters (sent, acked, failed), consumer counters (recorded, audit only, duplicates, poison, failed attempts), the dispatcher queue (accepted, dropped, depth) and consumer lag per partition, read with the Kafka admin client. Micrometer also exposes the Kafka client metrics under `/actuator/metrics`, for example `kafka.consumer.fetch.manager.records.lag.max`, `kafka.producer.record.send.total`, `kafka.producer.record.error.total`, `spring.kafka.listener` and `spring.kafka.template`.
* **Broker down.** Requests are not affected. In a local run with the broker address pointing at a closed port, five chat requests returned 200 in 0.73 s (the first, cold) and then 0.02 to 0.03 s; the dispatcher thread waited up to `max.block.ms` (2 s) per send, then counted each event as failed and logged its request id. The budget in Redis was still enforced and the `AUDIT` log lines were still written, but those five events never reached the ledger. While the broker is slow but reachable, events wait in the producer buffer and in the bounded queue (10000 events); beyond that they are dropped and counted. Startup does not need the broker either, but it took 20.9 s instead of about 6 s in that run while the admin client timed out creating topics. Readiness does not include Kafka.
* **Shutdown.** On SIGTERM the listener containers stop first (offsets of processed records are already committed), the web server finishes in-flight requests (`server.shutdown: graceful`), the dispatcher drains its queue for up to 10 s and flushes the producer, the producer closes, and the connection pool closes last. This order was seen in the log of the local run. The steps run one after another and take up to 30 s (requests), 10 s (queue) and 30 s (producer flush), so Kubernetes and compose give the API 75 s. The billing worker, which publishes no usage events, gets 45 s.

## Run on Docker and Kubernetes

None of this was run here: there is no Docker daemon or kind cluster in the environment where this was built, so no image was built and nothing was deployed. The Dockerfiles, compose file and manifests are written to work; `docker compose config --quiet` passes, `k8s/base` and the four overlays (local, aws, azure, gcp) render with `kubectl kustomize`, and the layered jar extraction the Dockerfile uses was tried locally with `java -Djarmode=tools`.

One image runs both processes. The API Deployment sets `GATEWAY_BILLING_CONSUMER_ENABLED=false`; the billing worker sets `GATEWAY_PUBLISHER_ENABLED=false` and runs only the consumer group.

### Docker Compose

```bash
docker compose up --build             # Gateway Console on http://localhost:4200
curl -s localhost:8080/v1/chat -H 'X-Api-Key: alpha-local-key' -H 'Content-Type: application/json' \
  -d '{"model":"fast","messages":[{"role":"user","content":"hello"}]}'
```

Services: `postgres` (`pgvector/pgvector:pg16`, volume, `pg_isready` healthcheck), `redis` (`redis:7-alpine`, no persistence), `kafka` (`apache/kafka:3.9.0`, single-node KRaft, volume), `kafka-init` (creates `gateway.usage` and `gateway.usage.DLT` and exits), `gateway` (port 8080), `billing` and `console` (the web UI on port 4200, built from `frontend/`, proxying `/api/` to `http://gateway:8080`). The gateway waits for healthy Postgres and Redis and a finished `kafka-init`. The Dockerfile builds with `maven:3.9.11-eclipse-temurin-21`, runs on `eclipse-temurin:21.0.8_9-jre-noble` as user 10001, copies the Spring Boot layers separately so a code change rebuilds only the last layer, and has a `HEALTHCHECK` on `/actuator/health/liveness`.

### Kubernetes (kind)

```bash
docker build -t multi-tenant-llm-gateway:local .
docker build -t multi-tenant-llm-gateway-console:local frontend
kind create cluster
kind load docker-image multi-tenant-llm-gateway:local multi-tenant-llm-gateway-console:local
kubectl apply -k k8s/overlays/local
kubectl -n llm-gateway rollout status deploy/llm-gateway
kubectl -n llm-gateway port-forward svc/llm-gateway 8080:8080
kubectl -n llm-gateway port-forward svc/llm-gateway-console 4200:8080   # web UI
```

`k8s/base` holds the application: Deployments `llm-gateway` (API) and `llm-gateway-billing` (worker), each with startup, readiness and liveness probes, CPU and memory requests and limits, `runAsNonRoot`, `readOnlyRootFilesystem` with an `emptyDir` on `/tmp`, dropped capabilities and a PodDisruptionBudget; a Service and a HorizontalPodAutoscaler on CPU (2 to 6 replicas at 70 %) for the API; a ConfigMap for non-secret settings; the web UI as Deployment and Service `llm-gateway-console` (nginx as uid 101, `readOnlyRootFilesystem` with `emptyDir` volumes for `/tmp` and the rendered `/etc/nginx/conf.d`, `/healthz` readiness and liveness probes, requests and limits), which proxies `/api/` to the `llm-gateway` Service, so `/` and `/api` share one origin without an Ingress; and the gateway Deployments read the Secret `llm-gateway-secrets` by name, which base never defines. `k8s/overlays/local` adds the namespace, the image tags `multi-tenant-llm-gateway:local` and `multi-tenant-llm-gateway-console:local` with `imagePullPolicy: IfNotPresent`, a `secretGenerator` with local-only values, single-replica StatefulSets and Services for Postgres (pgvector image), Redis and Kafka, and a Job that creates the topics. In production Postgres, Redis and Kafka would be managed services, the Secret would come from a secret manager, and the gateway would connect to Postgres as a non-superuser role so row-level security applies.

## Run on AWS, Azure or Google Cloud

The overlays `k8s/overlays/aws`, `azure` and `gcp` run the same base on EKS, AKS or GKE against the managed services that `../../../infra/terraform/<cloud>` creates. Each is `overlays/local` without the Postgres, Redis and Kafka StatefulSets, the topic Job and the `secretGenerator`, plus:

```text
k8s/overlays/aws    EKS: namespace llm-gateway (Pod Security restricted), ServiceAccount
                    multi-tenant-llm-gateway with eks.amazonaws.com/role-arn (IRSA), SecretStore for
                    Secrets Manager, ExternalSecret into llm-gateway-secrets, ALB Ingress with an ACM
                    certificate, ECR images; RDS (sslmode=require), ElastiCache rediss://, MSK SASL_SSL
                    SCRAM-SHA-512 on 9096
k8s/overlays/azure  AKS: the same ServiceAccount with azure.workload.identity/client-id and tenant-id, the
                    azure.workload.identity/use pod label, SecretStore for Key Vault, web app routing
                    Ingress, ACR images; Flexible Server (sslmode=require), Azure Cache for Redis
                    rediss://...:6380, Event Hubs Kafka endpoint :9093 with SASL_SSL PLAIN
k8s/overlays/gcp    GKE: the same ServiceAccount with iam.gke.io/gcp-service-account, SecretStore for
                    Secret Manager, gce Ingress with a ManagedCertificate and BackendConfigs, Artifact
                    Registry images; Cloud SQL by private IP (sslmode=require; Cloud SQL Auth Proxy
                    sidecar patch included, commented out), Memorystore with REDIS_CA_CERT, Managed
                    Kafka bootstrap.<cluster>.<region>.managedkafka.<project>.cloud.goog:9092
```

They follow the Terraform contract (`infra/README.md`): namespace `llm-gateway`, ServiceAccount `multi-tenant-llm-gateway` (the subject the workload identity trusts), and the runtime secret Terraform writes (`DATABASE_URL`, `REDIS_URL`, `REDIS_CA_CERT` on Google Cloud, `KAFKA_*`), which External Secrets Operator syncs into `llm-gateway-secrets`. The Deployments read that Secret after the ConfigMap, so its values win over the in-cluster hosts in the base ConfigMap. A second, operator-managed secret merged into the same Secret holds `GATEWAY_ADMIN_KEY`, `ALPHA_API_KEY`, `BETA_API_KEY` and optionally `OPENAI_API_KEY` or `ANTHROPIC_API_KEY`; set the admin and tenant keys, since their defaults are the local demo keys. The API and billing Deployments run under the ServiceAccount; the console does not need it. The images are `<registry>/multi-tenant-llm-gateway` and `<registry>/multi-tenant-llm-gateway-ui` (the console), and every account-specific value is a placeholder such as `<account-id>` or `REPLACE_WITH_IMAGE_TAG`.

The Ingress sends `/v1` to the API (every call needs an API key) and everything else to the console, whose nginx proxies `/api/` to the API itself. The load balancer checks `/actuator/health/readiness` on the API and `/healthz` on the console.

- **AWS:** MSK with SASL/SCRAM over TLS on 9096 (the Terraform default), replication factor 3 across three brokers, and the gateway creates its two topics. TLS only (9094) is `KAFKA_SECURITY_PROTOCOL=SSL`; IAM (9098) needs a signer this client does not ship.
- **Azure:** Event Hubs with SASL_SSL PLAIN, user `$ConnectionString` and the connection string as password, both from the secret. `KAFKA_CREATE_TOPICS=false`: create `gateway.usage` and `gateway.usage.DLT` (3 partitions) as event hubs with Terraform's `kafka_topics`. `KAFKA_COMPRESSION_TYPE=gzip`, because Event Hubs refuses lz4. Terraform percent-encodes the access key in `REDIS_URL`; do the same in a secret of your own.
- **Google Cloud:** the Terraform secret sets `KAFKA_SASL_MECHANISM=OAUTHBEARER`, which this client does not implement. The overlay overrides it, as env entries on the API and billing containers, with SASL_SSL PLAIN: the service account email as user and its base64 encoded key from the secret `llm-gateway-kafka-sasl` as password, which Managed Kafka accepts.

```bash
kubectl kustomize k8s/overlays/aws > /dev/null    # azure, gcp likewise
kubectl apply -k k8s/overlays/aws                 # after replacing the placeholders
```

Every overlay renders with `kubectl kustomize` (base 9 objects, local 18, aws 14, azure 14, gcp 18); none was applied to a real cluster, and the TLS and SASL paths were tested with unit tests, not against a managed service.

## API reference

| Method | Path | Auth | Purpose |
|---|---|---|---|
| POST | `/v1/chat` | `X-Api-Key` | Chat completion. Body: `{model, messages[], useRag?, tools?}` |
| POST | `/v1/tenants/{id}/documents` | `X-Api-Key` of that tenant | Ingest text: `{documentId, text}`; invalidates the tenant's cached responses |
| GET | `/v1/tenants/{id}/documents` | `X-Api-Key` of that tenant | The tenant's documents with chunk count and last ingest time, newest first (403 `tenant_mismatch` for another tenant) |
| GET | `/v1/tenant` | `X-Api-Key` | The caller's tenant profile: allowed models and tools, requests per minute, monthly token budget |
| GET | `/v1/usage` | `X-Api-Key` | Current month usage and cost for the caller |
| GET | `/v1/usage/records?limit=50` | `X-Api-Key` | The caller's newest ledger rows (1 to 1000): request id, time, model, provider, provider model, cache hit, tokens, cost |
| GET | `/v1/usage/breakdown` | `X-Api-Key` | The caller's current month grouped by model, provider and provider model: requests, cache hits, tokens, cost |
| GET | `/v1/admin/audit?tenantId=&limit=` | `X-Admin-Key` | Recent audit entries, newest first |
| POST | `/v1/admin/tenants/{id}/api-keys` | `X-Admin-Key` | Issue a new API key, optional body `{label}` (201, plaintext shown once; 404 `unknown_tenant`; 400 `reserved_label` for `config`) |
| GET | `/v1/admin/pipeline` | `X-Admin-Key` | Active stores, usage dispatcher, Redis and Kafka counters, consumer lag |
| GET | `/actuator/health` | none | Health, liveness and readiness |

Chat response fields: `id`, `model`, `provider`, `providerModel`, `content`, `cached`, `toolCalls`, `ragSources`, `attempts`, `usage`. Empty lists are omitted; `content` is always there, `""` when the model answered without text. Errors always use `{status, error, message, path, timestamp, details?}`. Besides the codes above: 400 `validation_failed` or `malformed_json`, 405 `method_not_allowed`, 413 `request_too_large`, 415 `unsupported_media_type`.

## Configuration reference

Gateway settings live under `gateway` in `src/main/resources/application.yml`; the store profiles add `application-postgres.yml`, `application-redis.yml` and `application-kafka.yml`.

| Key or variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | unset | `postgresql://user:pass@host:5432/db[?sslmode=...]`; switches on the `postgres` profile |
| `REDIS_URL`, `REDIS_CA_CERT` | unset | `redis://host:6379/N` or `rediss://` (TLS) with an optional CA; switches on the `redis` profile |
| `KAFKA_BOOTSTRAP_SERVERS` | unset | Broker list; switches on the `kafka` profile |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CA_LOCATION` | `PLAINTEXT`, unset | Kafka security; see TLS and managed services |
| `KAFKA_REPLICATION_FACTOR`, `KAFKA_CREATE_TOPICS` | `1`, `true` | Topic creation by the gateway |
| `KAFKA_COMPRESSION_TYPE` | `lz4` | Compression of the usage events |
| `SPRING_PROFILES_ACTIVE` | none | Alternative to the URLs: `postgres`, `redis`, `kafka` with the usual `SPRING_DATASOURCE_*`, `SPRING_DATA_REDIS_*`, `SPRING_KAFKA_BOOTSTRAP_SERVERS` |
| `gateway.stores.auto-activate` | `true` | Set `false` to stop the URLs from switching profiles on (the tests do this). Read before `application.yml`, so only as the environment variable `GATEWAY_STORES_AUTO_ACTIVATE`, a `-D` system property or a command-line argument |
| `PORT` | `8080` | HTTP port |
| `admin-api-key` | `admin-local-key` | Key for `/v1/admin/**` (env `GATEWAY_ADMIN_KEY`) |
| `max-request-size` | `2MB` | Largest request body; more is refused with 413 |
| `cache.ttl` | `5m` | Time a cached response stays valid (Caffeine or Redis) |
| `cache.max-size` | `10000` | Maximum cached responses in memory |
| `routing.provider-timeout` | `20s` | Per-attempt timeout before falling back |
| `routing.max-tool-rounds` | `3` | Tool call round trips allowed per request |
| `routing.models.<name>` | | Ordered list of `{provider, model}` targets |
| `rag.top-k` | `3` | Chunks retrieved per query |
| `rag.min-score` | `0.10` | Minimum cosine similarity to include a chunk |
| `rag.chunk-size` | `500` | Maximum characters per chunk |
| `rag.embedding-dimensions` | `512` | Size of the hashed embedding vector and of the pgvector column |
| `pricing.models.<provider model>` | illustrative rates | `input-per-million`, `output-per-million` in USD, both required. Unknown models cost 0, and the startup log warns about a route target without a price. An id with a dot is written in brackets, `"[gpt-4.1-mini]"` |
| `usage-events.queue-capacity` | `10000` | Bounded queue between requests and the usage sink; a quarter of it is for billable events only |
| `usage-events.shutdown-timeout` | `10s` | How long shutdown drains that queue |
| `postgres.tenant-cache-ttl` | `30s` | Per-instance cache of key lookups (revocation delay) |
| `postgres.hnsw-ef-search` | `100` | `hnsw.ef_search` for vector queries |
| `postgres.seed-tenants` | `true` | Insert the configured tenants and key hashes if missing |
| `redis.key-prefix` | `gw:` | Prefix of every Redis key (env `REDIS_KEY_PREFIX`) |
| `kafka.usage-topic` | `gateway.usage` | env `KAFKA_USAGE_TOPIC` |
| `kafka.dead-letter-topic` | `gateway.usage.DLT` | env `KAFKA_USAGE_DLT` |
| `kafka.partitions`, `kafka.replication-factor` | `3`, `1` | Used when the gateway creates the topics (`KAFKA_REPLICATION_FACTOR`) |
| `kafka.publisher-enabled` | `true` | Publish usage events (env `GATEWAY_PUBLISHER_ENABLED`) |
| `kafka.billing-consumer-enabled` | `true` | Run the billing consumer, needs Postgres (env `GATEWAY_BILLING_CONSUMER_ENABLED`) |
| `kafka.billing-group` | `gateway-billing` | Consumer group id (env `KAFKA_BILLING_GROUP`) |
| `kafka.consumer-concurrency` | `3` | Listener threads, one per partition |
| `kafka.max-retries`, `retry-initial-interval`, `retry-max-interval` | `3`, `200ms`, `2s` | Backoff before a record is dead-lettered; a database outage uses the same backoff without a limit on retries |
| `providers.openai.api-key` | `${OPENAI_API_KEY:}` | Enables the OpenAI adapter when set |
| `providers.anthropic.api-key` | `${ANTHROPIC_API_KEY:}` | Enables the Anthropic adapter when set |
| `providers.*.base-url`, `max-tokens` | vendor URL, `1024` | Endpoint and output token cap |
| `providers.failing.enabled` | `true` | Registers the always-failing demo provider |
| `tenants[]` | two demo tenants | `id` (`admin` and `unauthenticated` are reserved), `api-key`, `allowed-models`, `requests-per-minute`, `monthly-token-budget`, `allowed-tools` |

## Enabling real providers

```bash
export ANTHROPIC_API_KEY=...   # enables the "anthropic" target (claude-sonnet-5-5) in the "smart" route
export OPENAI_API_KEY=...      # enables "openai" (gpt-4o-mini) in the "fast" and "smart" routes
mvn spring-boot:run
```

With no keys set those targets are reported as `SKIPPED` and the router falls through to `echo`. With keys set they are tried first, and `echo` remains the last resort. Change the vendor model ids in `routing.models`, and their rates in `pricing.models` (brackets around an id with a dot), to whatever your account offers. An attempt that times out is not metered: the vendor may still bill it, but the gateway never sees its token count. The adapters send the conversation as plain chat messages and describe the `/tool` protocol in the system prompt when tools are offered.

## Running the tests

```bash
mvn -B verify
```

170 offline tests (JUnit 5, Spring Boot Test with MockMvc, AssertJ) run with no database, Redis or broker, using the `test` profile in `src/test/resources/application-test.yml`. They cover:

* 401 for missing and unknown keys, 403 for disallowed model and tool, 400 for invalid bodies and unknown tools
* 429 with `Retry-After` for the per-minute quota and for the monthly token budget
* Fallback after a provider error, after a timeout, skipping unconfigured providers, and 502 when all fail
* Cache hits on repeated and normalised prompts, cache scoping per tenant, invalidation on ingest (also while an answer is being written, or when Redis fails at that moment), and no caching of fallback or empty answers
* Tokens of a request that fails part way: a tool round that was answered, a refusal, and a failure that cost nothing
* RAG tenant isolation: tenant `beta` asking the exact question answered by tenant `alpha`'s document gets no `alpha` chunks, and cannot write into `alpha`'s store
* Tool execution (calculator and current time), tool errors, and tools not offered in the request
* Audit entries for successful, rejected and admin requests, admin key enforcement, usage endpoint, health, API key issue and the pipeline endpoint
* One usage event per request with the right tokens, cost and billable flag; pricing; the bounded dispatcher never blocking, counting drops and keeping room for billable events; the direct Postgres writer waiting out an outage
* Kafka publisher mapping (topic, key, headers, JSON, schema rejection) with a `MockProducer`, and the consumer's handling of good, duplicate and five kinds of poison records with a fake recorder
* Redis unreachable: rate limiter falls back, budget fails open, cache misses, no request fails
* The in-process budget and rate limiter: parallel reservations, the start from the ledger (also when it can be read only later), the turn of the month, a policy that changes at run time
* A caller's mistakes as 4xx answers, the body limit with and without a Content-Length, and upstream error text that must not reach the tenant
* Prices of model ids with a dot, startup warnings, and the settings of the compose file, the manifests and nginx that must agree with the application
* Mapping of `DATABASE_URL` and `REDIS_URL` to Spring properties, including the Terraform `DATABASE_URL` with `sslmode` as pgJDBC parses it
* Kafka security: protocol, mechanism, JAAS line and PEM trust store from the `KAFKA_*` variables, their validation messages, the settings reaching Spring's producer, consumer and admin factories, and real Kafka clients built from them; `rediss://` with `REDIS_CA_CERT` as PEM text or file reaching the Lettuce connection factory
* The console read endpoints: tenant profile, per-tenant document lists (and 403 for another tenant's), usage records newest first with cost and cache hits, rejected requests left out, breakdown grouping, and the bounded in-memory ledger behind them
* Unit tests for the token bucket, calculator parser, tool call parser, vector store, text chunker and router

### Integration tests

28 tests tagged `integration` start the real application (one or two instances on random ports) against real stores. Each is skipped unless its environment variables are set, and each run isolates itself: its own Postgres schema, its own Redis key prefix `gw:it:<random>:`, its own Kafka topics and consumer group, all deleted at the end.

```bash
DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/llm_gateway \
REDIS_URL=redis://localhost:6379/1 \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
mvn -B verify -Pintegration        # or: mvn -B verify -Dgroups=integration
```

| Class | Needs | Tests | What it proves |
|---|---|---|---|
| `PostgresIntegrationTest` | `DATABASE_URL` | 14 | vector search never returns another tenant's chunks; the HNSW index serves the tenant-filtered query; RLS hides other tenants from a non-superuser role even without a `WHERE`; only key hashes are stored; served requests land in the ledger and daily totals once; the console read endpoints list documents and ledger rows from Postgres; the `sslmode` of `DATABASE_URL` reaches the server (`disable` connects unencrypted, `require` is refused by a server without TLS and encrypted by one with it); a changed configured key is revoked, an old replica cannot undo that, replicas that start together agree on one key, a start with the demo key does not replace a real one, and the log names keys that stay valid; the budget without Redis starts from the ledger after a restart, and a late start leaves out what the process has counted; usage events wait for a database that is away |
| `RedisIntegrationTest` | `REDIS_URL` | 9 | two gateway instances share one per-minute quota (200, 200, 429, 429 across them), one token budget, one cache, and an ingest on one invalidates the cache for both; keys carry TTLs; 200 parallel reservations on two replicas grant exactly the budget; a counter lost during a request is seeded again with its TTL and every request in flight is counted in full; a reservation whose answer was lost is not counted twice; a request that crosses the month is charged to the month it finishes in |
| `KafkaIntegrationTest` | `KAFKA_BOOTSTRAP_SERVERS` and `DATABASE_URL` | 5 | a chat request is published keyed by tenant and aggregated in Postgres with lag 0; a duplicated event is counted once; a poison record goes to the DLT with its headers and the next record on the partition is still processed; a record that keeps failing (unknown tenant, foreign key violation) is retried with backoff (2 retries in the test, 3 by default) and then dead-lettered, with its transaction rolled back; a database outage longer than those retries is waited for and nothing is dead-lettered |

All 28 passed in a local run against PostgreSQL 16 with pgvector 0.6.0, Redis 7 and Apache Kafka 3.9.0 (KRaft, single node) on localhost. With only `DATABASE_URL` and `REDIS_URL` set, 23 run and the 5 Kafka tests are skipped. Testcontainers is not used.

### Web UI tests

61 unit tests in 10 files (`cd frontend && npm test`) cover the key store and the interceptor (which key goes to which path, never to another origin), error mapping, the route guard, the formatters and CSV export, and every page against a mocked API: requests carry the right key and body, results render (provider, stand-in label, fallback attempts, sources, cost), the cost lookup retries while the ledger trails, an empty answer stays out of the conversation, invalid input never reaches the API, and empty and unreachable-backend states with their Retry. All 61 passed in a local run, as did lint, the format check, the typecheck and the production build.

The workflow `.github/workflows/java-multi-tenant-llm-gateway.yml` at the repository root runs `mvn -B verify` on JDK 21, the integration tests against service containers, a `frontend` job (`npm ci`, lint, format check, typecheck, unit tests, production build) and a `container` job that builds both images and renders the compose file and manifests, for every push and pull request that touches the project.

## Project structure

```
src/main/java/dev/akdubey/llmgateway
├── api          controllers, ChatService pipeline, DTO records, error handling
├── audit        audit interceptor and context, in-memory log, JDBC audit reader
├── cache        ResponseCache interface, Caffeine and Redis implementations
├── config       @ConfigurationProperties, store profile switching, Kafka security, Redis TLS, Postgres and Redis wiring
├── provider     LlmProvider interface, Echo, OpenAI, Anthropic, Failing adapters
├── rag          hashing embedder, in-memory and pgvector stores, chunker, service
├── routing      model router with ordered fallback and timeouts
├── tenant       registries (config, JDBC), key hashing, auth, rate limiters, token budgets, policy
├── tools        Tool interface, calculator, current time, registry, call parser
└── usage        usage event, pricing, bounded dispatcher, Postgres recorder and readers
    └── kafka    publisher, billing consumer, error handling, lag reader, headers
src/main/resources
├── db/migration Flyway V1 tenants and keys, V2 audit and ledger, V3 pgvector documents
└── redis        token_bucket.lua, budget_reserve.lua, budget_adjust.lua
src/test/java/.../integration   Postgres, Redis and Kafka integration tests
schemas/         gateway.usage.v1.json (JSON Schema, packaged into the jar)
k8s/base         Deployments, Services, HPA, PDBs, ConfigMap (API, billing worker, web UI)
k8s/overlays/local  kind: namespace, secrets, Postgres, Redis, Kafka, topic Job, image tags
k8s/overlays/aws, azure, gcp  EKS, AKS, GKE: workload identity, External Secrets, Ingress, managed Kafka settings
frontend/        Gateway Console (Angular 22, Angular Material)
├── src/app/core      API client (httpResource), DTO types, key store, interceptor, guard, error mapping
├── src/app/features  overview, playground, documents, usage, admin, connect pages (with specs)
├── src/app/shared    page header, stat card, problem panel, icons, formatters
├── nginx/            nginx config template and security headers
└── Dockerfile        node:22-alpine build, nginx-unprivileged runtime
Dockerfile, .dockerignore, docker-compose.yml
```

## Possible next steps

* Streaming responses (server-sent events) and native vendor function calling
* A real embedding model behind `Embedder`, and partitioning `document_chunks` by tenant for large tenants
* Expiry dates and a revoke endpoint for issued keys, and an admin API for tenants and policies
* A transactional outbox for usage events, if losing events during a long broker outage is not acceptable

## License

MIT, see [LICENSE](LICENSE).
