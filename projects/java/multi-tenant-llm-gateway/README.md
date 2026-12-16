# Multi-Tenant LLM Gateway

A Java 21 and Spring Boot 3.4 gateway that sits between applications and large language model providers. It authenticates each caller as a tenant, enforces per-tenant model, tool, rate and token budget policies, routes each logical model to an ordered list of providers with automatic fallback, caches responses, grounds answers in a tenant-isolated document store (RAG), runs tool calls on the model's behalf, and writes an audit record for every request.

This is a personal reference implementation that I built from scratch to show how I structure such a gateway. It runs fully offline out of the box: a deterministic `echo` provider stands in for a real model, so every feature can be tried and tested without API keys. Real OpenAI and Anthropic adapters switch on when their keys are present.

## Architecture

![Multi-Tenant LLM Gateway architecture: one chat request from client to response](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    client([Client app]) -->|POST /v1/chat<br/>X-Api-Key| audit_in[Audit interceptor]
    audit_in --> auth[Tenant auth<br/>API key to tenant]
    auth --> policy[Tenant policy<br/>model and tool allow-list<br/>token bucket RPM<br/>monthly token budget]
    policy --> cache{Response cache<br/>tenant + model + prompt}
    cache -->|hit| resp([Response<br/>cached: true])
    cache -->|miss| rag[RAG augmenter]
    rag -->|tenantId filter| store[(Vector store<br/>one partition per tenant)]
    rag --> router[Model router<br/>ordered fallback<br/>per-attempt timeout]
    router --> p1[OpenAI adapter]
    router --> p2[Anthropic adapter]
    router --> p3[Echo provider<br/>offline default]
    router --> p4[Failing provider<br/>fallback demo]
    router -->|model asks for a tool| tools[Tool registry<br/>calculator, current_time]
    tools -->|result fed back| router
    router --> resp2([Response<br/>provider, attempts, usage])
    audit_in -.->|every request| log[(Audit log<br/>memory ring buffer<br/>+ JSON lines)]
    admin([Admin]) -->|GET /v1/admin/audit<br/>X-Admin-Key| log
```

</details>

Request pipeline in `ChatService`:

1. **Audit interceptor** starts a timer and assigns an `X-Request-Id`. It runs first, so even rejected requests are recorded.
2. **Tenant auth** maps `X-Api-Key` to a tenant (constant time comparison) or returns 401.
3. **Policy** rejects disallowed models or tools (403) and requests over the per-minute quota (429 with `Retry-After`).
4. **Cache** returns an earlier answer for the same tenant, model and normalised prompt.
5. **RAG** retrieves the top chunks from the caller's own partition only and prepends them as context.
6. **Budget** check rejects the call (429) if the month's tokens plus this prompt would exceed the tenant budget.
7. **Router** tries each provider target in order, skipping unconfigured ones and moving on after an error or timeout.
8. **Tool loop** runs any tool the model asks for, feeds the result back and calls the model again (bounded rounds).
9. **Usage** counters and the audit entry are updated, and the response is cached when no tools were involved.

## Design decisions

* **Logical models, not vendor models.** Clients ask for `fast` or `smart`. Operators decide in configuration which vendor models serve each name and in what order, so a provider outage or price change is a config edit, not a client release.
* **Fallback is explicit and visible.** Every response lists the routing `attempts` with outcome (`OK`, `FAILED`, `TIMEOUT`, `SKIPPED`) and latency. Each attempt runs on a virtual thread with a hard timeout, so a hung upstream cannot pin a request thread.
* **Tenant isolation is structural.** The vector store keeps one partition per tenant and its API takes the tenant id on every call, so a cross-tenant query cannot even be expressed. Retrieved chunks are checked against the tenant id once more as defence in depth. Cache keys start with the tenant id for the same reason.
* **Policy before spend.** Allow lists, rate limits and budgets are all checked before any provider is called. Cache hits count toward the request rate but cost no tokens.
* **Token bucket for rate limiting.** Capacity equals the per-minute quota and it refills continuously, which allows short bursts while capping the sustained rate. `Retry-After` is computed from the refill rate rather than a fixed value.
* **A text tool protocol owned by the gateway.** A model asks for a tool by replying `/tool <name> <arguments>`. The gateway parses that, checks the tool is both offered in the request and allowed for the tenant, runs it and loops. Keeping the protocol in the gateway lets every provider adapter stay a plain chat client. Native vendor function calling is a natural next step.
* **Safe tools only.** The calculator is a small recursive descent parser over `+ - * /` and parentheses; nothing is passed to a script engine. Tool errors are returned to the model as text instead of failing the request.
* **Plain `RestClient` adapters.** No vendor SDKs or AI frameworks, so the dependency tree is small and the build works offline after the first dependency resolve.
* **Placeholder embeddings.** RAG uses a hashed bag of words embedding with cosine similarity. It is deliberately simple and needs no model; the `Embedder` and `VectorStore` interfaces are where an embedding model and pgvector would plug in.
* **Audit as structured data.** Each entry is kept in a bounded in-memory ring buffer for the admin API and written as one JSON line to the `AUDIT` logger, ready for any log shipper.
* **Fail fast on bad config.** Startup aborts if a tenant references a model with no route, an unknown tool, or a route references an unregistered provider.

## Features

* Tenants defined in `application.yml`: id, API key, allowed models, requests per minute, monthly token budget, allowed tools
* `X-Api-Key` authentication (401 on unknown key) and a separate `X-Admin-Key` for admin endpoints
* 403 for disallowed models or tools, 429 with `Retry-After` for rate limit or exhausted budget, 502 when every provider fails
* `LlmProvider` abstraction with `EchoProvider`, `OpenAiProvider`, `AnthropicProvider` and `FailingProvider`
* Ordered fallback per logical model with per-attempt timeout
* Response cache (Caffeine) with TTL, keyed by tenant, model and normalised prompt
* Tenant-filtered RAG with document ingest and retrieval sources in the response
* Tool calling with a `ToolRegistry` (`calculator`, `current_time`) and per-tenant allow lists
* Audit log for every API request, including rejected ones, at `GET /v1/admin/audit` and as JSON log lines
* Per-tenant monthly usage at `GET /v1/usage`
* Uniform JSON errors via `@RestControllerAdvice`
* Actuator health with liveness and readiness probes

## Quick start

Requirements: JDK 21 and Maven 3.9.

```bash
mvn spring-boot:run
# or
mvn -B package && java -jar target/multi-tenant-llm-gateway-0.1.0.jar
```

The default configuration defines two demo tenants:

| Tenant | API key | Models | Requests per minute | Monthly tokens | Tools |
|---|---|---|---|---|---|
| `alpha` | `alpha-local-key` | `fast`, `smart`, `resilient` | 60 | 200000 | `current_time`, `calculator` |
| `beta` | `beta-local-key` | `fast` | 5 | 20000 | `calculator` |

The admin key is `admin-local-key`. All of these are local demo values; override them with environment variables (`ALPHA_API_KEY`, `BETA_API_KEY`, `GATEWAY_ADMIN_KEY`) anywhere else.

### Chat

```bash
curl -s localhost:8080/v1/chat \
  -H 'X-Api-Key: alpha-local-key' -H 'Content-Type: application/json' \
  -d '{"model":"fast","messages":[{"role":"user","content":"Explain a token bucket in one line"}]}'
```

```json
{"id":"req_eea7080c18d84e7a","model":"fast","provider":"echo","providerModel":"echo-fast",
 "content":"[echo:echo-fast] Explain a token bucket in one line","cached":false,
 "attempts":[{"provider":"openai","outcome":"SKIPPED","latencyMs":0,"error":"not configured"},
             {"provider":"echo","outcome":"OK","latencyMs":3,"error":null}],
 "usage":{"promptTokens":13,"completionTokens":13,"totalTokens":26}}
```

Send the same request again and the response comes back with `"cached":true` and zero token usage. Case and whitespace differences in the prompt still hit the cache.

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

The response includes `"ragSources":[{"documentId":"runbook","chunkIndex":0,"score":0.267}]` and the echo provider shows the retrieved passage in its content. The same request with `X-Api-Key: beta-local-key` returns no `ragSources` and no passage, because `beta` can only search its own partition. Posting to `/v1/tenants/alpha/documents` with beta's key returns 403 `tenant_mismatch`.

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

# 429: beta allows 5 requests per minute
for i in 1 2 3 4 5 6; do
  curl -s -o /dev/null -D - localhost:8080/v1/chat \
    -H 'X-Api-Key: beta-local-key' -H 'Content-Type: application/json' \
    -d "{\"model\":\"fast\",\"messages\":[{\"role\":\"user\",\"content\":\"burst $i\"}]}" | grep -iE '^HTTP|retry-after'
done
```

### Usage and audit

```bash
curl -s localhost:8080/v1/usage -H 'X-Api-Key: alpha-local-key'
# {"tenantId":"alpha","period":"2026-12","requests":5,"cacheHits":1,"promptTokens":129,
#  "completionTokens":100,"totalTokens":229,"monthlyTokenBudget":200000,"remainingTokens":199771,"requestsPerMinute":60}

curl -s 'localhost:8080/v1/admin/audit?limit=3' -H 'X-Admin-Key: admin-local-key'
# [{"requestId":"req_...","method":"POST","path":"/v1/chat","tenantId":"beta","model":"fast",
#   "provider":null,"latencyMs":3,"cacheHit":false,"status":429,"tokenEstimate":0}, ...]

curl -s localhost:8080/actuator/health
# {"status":"UP","groups":["liveness","readiness"]}
```

The sample outputs above were captured from a local run against the default configuration; ids, timestamps and latencies will differ on your machine. Token counts are local estimates (about four characters per token) from the echo provider, not vendor billing figures. Audit entries also appear in the application log as JSON lines from the `AUDIT` logger.

### Docker

```bash
docker compose up --build
```

## API reference

| Method | Path | Auth | Purpose |
|---|---|---|---|
| POST | `/v1/chat` | `X-Api-Key` | Chat completion. Body: `{model, messages[], useRag?, tools?}` |
| POST | `/v1/tenants/{id}/documents` | `X-Api-Key` of that tenant | Ingest text: `{documentId, text}` |
| GET | `/v1/usage` | `X-Api-Key` | Current month usage for the caller |
| GET | `/v1/admin/audit?tenantId=&limit=` | `X-Admin-Key` | Recent audit entries, newest first |
| GET | `/actuator/health` | none | Health, liveness and readiness |

Chat response fields: `id`, `model`, `provider`, `providerModel`, `content`, `cached`, `toolCalls`, `ragSources`, `attempts`, `usage`. Empty lists are omitted. Errors always use `{status, error, message, path, timestamp, details?}`.

## Configuration reference

All settings live under `gateway` in `src/main/resources/application.yml`.

| Key | Default | Meaning |
|---|---|---|
| `admin-api-key` | `admin-local-key` | Key for `/v1/admin/**` (env `GATEWAY_ADMIN_KEY`) |
| `cache.ttl` | `5m` | Time a cached response stays valid |
| `cache.max-size` | `10000` | Maximum cached responses |
| `routing.provider-timeout` | `20s` | Per-attempt timeout before falling back |
| `routing.max-tool-rounds` | `3` | Tool call round trips allowed per request |
| `routing.models.<name>` | | Ordered list of `{provider, model}` targets |
| `rag.top-k` | `3` | Chunks retrieved per query |
| `rag.min-score` | `0.10` | Minimum cosine similarity to include a chunk |
| `rag.chunk-size` | `500` | Maximum characters per chunk |
| `rag.embedding-dimensions` | `512` | Size of the hashed embedding vector |
| `providers.openai.api-key` | `${OPENAI_API_KEY:}` | Enables the OpenAI adapter when set |
| `providers.anthropic.api-key` | `${ANTHROPIC_API_KEY:}` | Enables the Anthropic adapter when set |
| `providers.*.base-url`, `max-tokens` | vendor URL, `1024` | Endpoint and output token cap |
| `providers.failing.enabled` | `true` | Registers the always-failing demo provider |
| `tenants[]` | two demo tenants | `id`, `api-key`, `allowed-models`, `requests-per-minute`, `monthly-token-budget`, `allowed-tools` |

## Enabling real providers

```bash
export ANTHROPIC_API_KEY=...   # enables the "anthropic" target in the "smart" route
export OPENAI_API_KEY=...      # enables "openai" in the "fast" and "smart" routes
mvn spring-boot:run
```

With no keys set those targets are reported as `SKIPPED` and the router falls through to `echo`. With keys set they are tried first, and `echo` remains the last resort. Change the vendor model ids in `routing.models` to whatever your account offers. The adapters send the conversation as plain chat messages and describe the `/tool` protocol in the system prompt when tools are offered.

## Running the tests

```bash
mvn -B verify
```

47 tests (JUnit 5, Spring Boot Test with MockMvc, AssertJ) run in a local build, using the `test` profile in `src/test/resources/application-test.yml`. They cover:

* 401 for missing and unknown keys, 403 for disallowed model and tool, 400 for invalid bodies and unknown tools
* 429 with `Retry-After` for the per-minute quota and for the monthly token budget
* Fallback after a provider error, after a timeout, skipping unconfigured providers, and 502 when all fail
* Cache hits on repeated and normalised prompts, and cache scoping per tenant
* RAG tenant isolation: tenant `beta` asking the exact question answered by tenant `alpha`'s document gets no `alpha` chunks, and cannot write into `alpha`'s store
* Tool execution (calculator and current time), tool errors, and tools not offered in the request
* Audit entries for successful and rejected requests, admin key enforcement, usage endpoint, health
* Unit tests for the token bucket, calculator parser, tool call parser, vector store, text chunker and router

GitHub Actions runs the same command on JDK 21 for every push and pull request (`.github/workflows/ci.yml`).

## Project structure

```
src/main/java/dev/akdubey/llmgateway
├── api        controllers, ChatService pipeline, DTO records, error handling
├── audit      audit interceptor, entry record, ring buffer + JSON line logger
├── cache      Caffeine response cache and key normalisation
├── config     @ConfigurationProperties records, web config, startup validation
├── provider   LlmProvider interface, Echo, OpenAI, Anthropic, Failing adapters
├── rag        hashing embedder, tenant-partitioned vector store, chunker, service
├── routing    model router with ordered fallback and timeouts
├── tenant     tenant registry, auth interceptors, token bucket, usage, policy
└── tools      Tool interface, calculator, current time, registry, call parser
```

## Possible next steps

* Persist usage, audit and documents (PostgreSQL with pgvector) so state survives restarts and scales across instances
* Distributed rate limiting (for example Redis) for multi-instance deployments
* Streaming responses (server-sent events) and native vendor function calling
* Hashed API keys in configuration and per-tenant key rotation

## Built with AI assistance

This project was developed with AI assistance using Claude Code.

## License

MIT, see [LICENSE](LICENSE).
