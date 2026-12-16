# MCP Tool Server: Scoped, Rate Limited and Audited Tools for AI Assistants

A personal reference implementation of a Model Context Protocol (MCP) server that gives AI assistants a small set of safe engineering-operations tools. Every client authenticates with its own API key (stored only as a SHA-256 hash) and holds scopes that decide which tools it can see and call. Each tool call passes one policy pipeline: scope check, token bucket rate limit, strict zod input validation, the tool itself, output schema and size checks, and finally a hash-chained JSON Lines audit entry with sensitive arguments redacted. The tools work on synthetic data for Tidewell Freight, a fictional parcel carrier: runbook search, service status, metric queries, a ticket write tool that defaults to a dry run, and an AI-backed incident summariser whose model output is validated before it is returned. It is served over Streamable HTTP (Express) and stdio, written in TypeScript on the official MCP SDK, and runs offline with a deterministic stand-in summariser.

## Architecture

![Architecture: one tools/call from AI client to audited result](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    CL["AI client<br/>MCP SDK or desktop app"] -->|"POST /mcp<br/>Authorization: Bearer key"| AUTH{"Auth<br/>SHA-256 + constant time"}
    AUTH -->|"no or wrong key"| E401["401, no MCP code runs"]
    AUTH -->|"principal"| SRV["Per-client MCP server<br/>stateless, built per request"]
    STDIO["stdio entrypoint<br/>MCP_API_KEY"] --> SRV
    CFG[("config/clients.json<br/>key hashes, scopes, limits")] --> AUTH

    SRV -->|"tools/list"| LIST["only permitted tools"]
    SRV -->|"tools/call"| AZ{"Authorize<br/>scope + allowlist"}
    AZ -->|"pass"| RL{"Rate limit<br/>client and tool buckets"}
    RL -->|"pass"| VAL{"Validate input<br/>zod, strict"}
    VAL -->|"pass"| RUN["Run tool"]
    RUN --> OUT{"Output schema<br/>and size cap"}
    OUT --> RES["structuredContent<br/>or isError with a code"]

    RUN --> READ["search_runbooks<br/>get_service_status<br/>query_metrics"]
    RUN --> WRITE["create_incident_ticket<br/>dry_run defaults to true"]
    RUN --> SUM["summarize_incident"] --> LLM["LLM adapter<br/>stub, OpenAI or Anthropic"]

    AZ -.->|"denied"| AUD[("Audit log JSONL<br/>prev_hash + hash")]
    RL -.->|"rate_limited"| AUD
    VAL -.->|"invalid"| AUD
    OUT -.->|"ok or error"| AUD
    AUD --> VER["npm run verify-audit"]
    SRV -.-> MET["/health and /metrics"]
```

</details>

### What a call goes through

| Step | Checked by | Failure answer | Audit outcome |
|------|-----------|----------------|---------------|
| API key | Express middleware, before the body is parsed | HTTP 401 with `WWW-Authenticate: Bearer` | none (counted in `mcp_auth_failures_total`) |
| Scope and allowlist | `ToolGateway` | `tool_not_available` (same text for unknown tools) | `denied` |
| Rate limit | token bucket per client, optional bucket per (client, tool) | `rate_limited` with `retry_after_ms` | `rate_limited` |
| Input | the tool's zod schema (`.strict()`, enums, lengths, ranges) | `invalid_arguments` with up to 10 issues | `invalid` |
| Tool | the handler; known failures throw a `ToolError` with a reason code | `not_found`, `llm_output_invalid`, `llm_unavailable`, `internal_error` | `error` |
| Output | the tool's output schema and `MAX_OUTPUT_BYTES` | `output_invalid` or `output_too_large` | `error` |

Successful calls return `structuredContent` that matches the tool's declared `outputSchema`, plus the same JSON as text. Failures are MCP tool results with `isError: true` and a JSON body `{"error": "<code>", "message": "..."}`, so the model sees why the call failed and can react.

## Design decisions

* **One policy pipeline for every transport.** HTTP, stdio and the in-memory test transport all end in `ToolGateway.call`, which runs authorization, rate limiting, validation, the tool, output checks and the audit write in a fixed order. Each path through it writes exactly one audit entry and one metrics increment, so there is no transport that skips a check.
* **Hidden means hidden.** `tools/list` is filtered per client, and calling a tool that exists but is out of scope returns the same `Tool not available: <name>` as calling a tool that does not exist. The audit log keeps the difference (`missing_scope` or `unknown_tool`), the client does not learn it.
* **Keys are stored as SHA-256 digests and compared in constant time.** The clients file holds only `keySha256`; startup rejects anything that is not a 64 character hex digest. A presented key is hashed and compared with `crypto.timingSafeEqual` against every registered digest without an early exit. Keys are 32 random bytes from `npm run hash-key`, so a fast hash is enough; this would not be acceptable for human passwords. Disabled clients get the same 401 as unknown keys.
* **Authentication happens before MCP.** The bearer check runs before the JSON body parser and before any MCP object exists, so an unauthenticated request costs one hash. Each authenticated POST gets a fresh stateless MCP server with the principal bound in a closure; there are no sessions to hijack or leak between clients.
* **Two levels of token buckets.** Every client has a bucket (`capacity`, `refillPerSecond`), and a client can have tighter buckets per tool, used here to keep the LLM-backed `summarize_incident` at 3 calls then one every 20 seconds for the ops client. A token is taken only when every applicable bucket has one, so a call refused by the tool bucket does not drain the client bucket. Rate limiting runs before validation, so malformed calls also cost a token.
* **The schemas are the contract.** Input schemas are zod objects with `.strict()`, enums, string lengths and numeric ranges; the JSON Schema shown in `tools/list` is generated from the same zod object at startup, so what the client sees cannot drift from what is enforced. Outputs are validated against each tool's output schema and capped at `MAX_OUTPUT_BYTES` (32 KB by default); `query_metrics` also caps a series at 120 points.
* **The write tool is safe by default.** `create_incident_ticket` has `dry_run: true` as its default, is annotated `readOnlyHint: false`, does not echo the reporter's email in its result, and its `reporter_email` argument is marked sensitive so the audit log stores `[REDACTED]`. Keys that look like credentials (`password`, `token`, `api_key`, and so on) are redacted in every tool.
* **Model output is treated as untrusted.** `summarize_incident` puts the incident events between `<events>` markers, tells the model they are data, and parses the reply as JSON validated by a strict zod schema (impact, timeline, suspected cause, 1 to 6 next steps). Invalid output becomes `llm_output_invalid`, a failed call becomes `llm_unavailable`; nothing unvalidated reaches the client. Results say which provider and model produced them and whether it was the stand-in.
* **Offline by default, real models when keys are set.** With no key the summariser is a deterministic stand-in (`stub-summariser`, not a model) that applies fixed rules to the same prompt. `OPENAI_API_KEY` or `ANTHROPIC_API_KEY` switch to Chat Completions or the Messages API over plain `fetch`. The Anthropic adapter sends no sampling parameters, asks for server-side refusal fallback (`fallbacks: "default"` with the `server-side-fallback-2026-07-01` beta header), and treats a final `stop_reason: "refusal"` as an error.
* **A hash chain, with its limits stated.** Each audit line stores `prev_hash` and `hash = SHA-256(canonical JSON of the entry)`. Editing, deleting, inserting or reordering a line is detected by `npm run verify-audit`. Two things a chain alone cannot catch: truncating the tail, and someone with write access recomputing every later hash. Both are caught by recording the head hash somewhere else, which is why `/health` reports it. Appends are synchronous so concurrent calls are chained in one order, and a restart continues the existing chain.
* **Deliberately single process.** Rate limit buckets, the ticket store and the audit chain live in one process. Several replicas would need a shared limiter (for example Redis) and either a shared log service or one chain per replica.

## Quick start

Requires Node.js 22. Dependencies are listed in `package.json`.

```bash
npm ci
npm run build
npm start
# mcp-tool-server listening on http://127.0.0.1:3000/mcp (clients=3, llm=stub, audit=data/audit.jsonl)
```

`config/clients.json` registers three clients by key hash: `assistant-readonly` (runbooks, status, metrics), `ops-assistant` (everything, including incidents) and `retired-bot` (disabled). These two demo keys match the shipped hashes; they are for local use only. Make your own with `npm run hash-key` and replace the hashes before running this anywhere else.

```bash
export READER_KEY=mcp_cQO1A3fEcUHZoACpivcYJxbeQAMecaEIedwJg4VeAuc
export OPS_KEY=mcp_nRYh79y58_HVsxrxU8_4cVN1IW_h2zPerR3VJYQlgFA
```

All output below is from a local run on the bundled synthetic data, with the commands run in the order shown, starting from an empty audit log. Pretty-printed JSON is shown on fewer lines, and long results are marked as excerpts. Values that depend on timing (latencies, `retry_after_ms`, timestamps, hashes) will differ on your machine.

### Health and authentication

```bash
curl -s localhost:3000/health
# {"status":"ok","server":{"name":"tidewell-ops-mcp","version":"1.0.0"},"llm":{"provider":"stub","model":"stub-summariser"},
#  "clients":3,"audit":{"entries":0,"head_hash":"0000000000000000000000000000000000000000000000000000000000000000"}}

# no key: 401 before any MCP code runs
curl -s -i -X POST localhost:3000/mcp -H 'Content-Type: application/json' -d '{}'
# HTTP/1.1 401 Unauthorized
# WWW-Authenticate: Bearer realm="mcp"
# ...
# {"error":"unauthorized","message":"Send Authorization: Bearer <api key>"}

# wrong key: also 401
curl -s -o /dev/null -w '%{http_code}\n' -X POST localhost:3000/mcp \
  -H 'Authorization: Bearer mcp_not_a_real_key_123' -H 'Content-Type: application/json' -d '{}'
# 401
```

### Calling the server with the SDK client

`examples/client.ts` uses the SDK's `Client` and `StreamableHTTPClientTransport`. Without arguments it lists what the key can see; with a tool name and JSON arguments it calls that tool.

```bash
MCP_API_KEY=$READER_KEY npm run --silent example
# connected to tidewell-ops-mcp 1.0.0
# tools (3): search_runbooks, get_service_status, query_metrics
# resources (6): runbook://rb-high-latency, runbook://rb-deploy-rollback, runbook://rb-queue-backlog, runbook://rb-db-connections, runbook://rb-cert-expiry, runbook://rb-disk-pressure

MCP_API_KEY=$OPS_KEY npm run --silent example
# connected to tidewell-ops-mcp 1.0.0
# tools (5): search_runbooks, get_service_status, query_metrics, create_incident_ticket, summarize_incident
# resources (6): runbook://rb-high-latency, ... (same six)
# prompts (1): incident_review

MCP_API_KEY=mcp_not_a_real_key_123 npm run --silent example
# connect failed (HTTP 401): Streamable HTTP error: Error POSTing to endpoint: {"error":"unauthorized","message":"Send Authorization: Bearer <api key>"}
```

### Read tools

```bash
MCP_API_KEY=$READER_KEY npm run --silent example -- search_runbooks '{"query":"latency rollback","limit":2}'
```

Excerpt (title matches score 3, tag matches 2, summary or step matches 1 per query word):

```json
{
  "query": "latency rollback",
  "total_matches": 2,
  "results": [
    { "id": "rb-high-latency", "uri": "runbook://rb-high-latency", "title": "High API latency", "score": 7, ... },
    { "id": "rb-deploy-rollback", "uri": "runbook://rb-deploy-rollback", "title": "Rolling back a bad deploy", "score": 4, ... }
  ]
}
```

```bash
MCP_API_KEY=$READER_KEY npm run --silent example -- get_service_status '{"service":"billing-worker"}'
# {"service": "billing-worker", "status": "degraded", "owner_team": "payments-platform", "version": "3.4.5",
#  "last_deploy": "2026-11-25T08:30:00Z", "open_incidents": ["INC-2042"], "dependencies": [], "as_of": "2026-12-01T12:00:00.000Z"}

MCP_API_KEY=$READER_KEY npm run --silent example -- query_metrics '{"service":"route-planner","metric":"latency_p95_ms"}'
```

The series is seeded per service and metric and anchored at 2026-12-01 12:00 UTC, so it is the same on every run. The default 60 minute window at 5 minute steps returns 13 points; for `route-planner` it contains the latency spike of incident INC-2041 (points from 11:20 to 11:40 are between 1797.21 and 2090.27 ms, the rest between 161.44 and 201.39 ms):

```json
"stats": { "min": 161.44, "max": 2090.27, "mean": 859.68, "p95": 2090.27, "last": 161.44, "change_pct": -9.9 }
```

### Scope denial and input validation

The read-only client cannot see the write tool, and calling it anyway gets the same answer as a tool that does not exist:

```bash
MCP_API_KEY=$READER_KEY npm run --silent example -- create_incident_ticket \
  '{"service":"billing-worker","severity":"sev3","title":"Invoice queue backlog","reporter_email":"oncall@tidewell.example"}'
# ERROR {
#   "error": "tool_not_available",
#   "message": "Tool not available: create_incident_ticket"
# }

MCP_API_KEY=$READER_KEY npm run --silent example -- query_metrics \
  '{"service":"route-planner","metric":"cpu_pct","window_minutes":1440,"step_minutes":1}'
# ERROR {
#   "error": "invalid_arguments",
#   "message": "Arguments failed validation",
#   "issues": [ { "path": "step_minutes", "message": "window_minutes / step_minutes must be at most 120" } ]
# }
```

### The write tool: dry run first

```bash
MCP_API_KEY=$OPS_KEY npm run --silent example -- create_incident_ticket \
  '{"service":"billing-worker","severity":"sev3","title":"Invoice queue backlog","reporter_email":"oncall@tidewell.example"}'
# {"dry_run": true, "ticket_id": null,
#  "ticket": {"service": "billing-worker", "severity": "sev3", "title": "Invoice queue backlog", "description": "", "created_by": "ops-assistant"}}

MCP_API_KEY=$OPS_KEY npm run --silent example -- create_incident_ticket \
  '{"service":"billing-worker","severity":"sev3","title":"Invoice queue backlog","reporter_email":"oncall@tidewell.example","dry_run":false}'
# {"dry_run": false, "ticket_id": "INC-3001", "ticket": { ... same fields ... }}
```

The ticket store is in memory and numbering starts at INC-3001 after each restart.

### AI-backed tool: summarize_incident

```bash
MCP_API_KEY=$OPS_KEY npm run --silent example -- summarize_incident '{"incident_id":"INC-2041"}'
```

With no API key set, the deterministic stand-in produced this (timeline shortened to two of its five entries):

```json
{
  "incident_id": "INC-2041",
  "service": "route-planner",
  "severity": "sev2",
  "status": "resolved",
  "summary": {
    "impact": "First alert at 11:16 UTC: route-planner p95 latency 2400 ms, SLO is 800 ms. Resolved after 28 minutes. Notes: Shipment API retries rising; customers see slow quotes.",
    "timeline": [
      { "at": "11:02 UTC", "event": "deploy: route-planner 2.9.0 deployed (new road graph cache)" },
      { "at": "11:31 UTC", "event": "action: Rolled back route-planner to 2.8.4" }
    ],
    "suspected_cause": "Deploy 14 minutes before the first alert: route-planner 2.9.0 deployed (new road graph cache).",
    "next_steps": [
      "Confirm or rule out the change as the cause: route-planner 2.9.0 deployed (new road graph cache).",
      "Keep the rollback in place until a fixed release passes load testing.",
      "Write the post-incident review and link it to the ticket."
    ]
  },
  "generated_by": { "provider": "stub", "model": "stub-summariser", "stand_in": true }
}
```

Set `ANTHROPIC_API_KEY` or `OPENAI_API_KEY` (or `LLM_PROVIDER`) and restart to have a real model write the summary; the same zod schema validates it.

### Rate limit hit

`ops-assistant` may call `summarize_incident` 3 times in a burst, then once every 20 seconds. One call was used above, so the third call in this loop is refused:

```bash
MCP_API_KEY=$OPS_KEY npm run --silent example -- summarize_incident '{"incident_id":"INC-2042"}' 3
# [1] ok (922 bytes)
# [2] ok (922 bytes)
# [3] ERROR {"error":"rate_limited","message":"Rate limit exceeded for tool summarize_incident; retry in 19262 ms","retry_after_ms":19262,"limit":{"scope":"tool","capacity":3,"refill_per_sec":0.05}}
```

### Audit log and tamper detection

Every call above wrote one line to `data/audit.jsonl`: 11 entries. The real ticket call, with the reporter's email redacted:

```json
{"seq":7,"ts":"2026-12-16T03:27:16.526Z","client_id":"ops-assistant","transport":"http","tool":"create_incident_ticket","args":{"service":"billing-worker","severity":"sev3","title":"Invoice queue backlog","reporter_email":"[REDACTED]","dry_run":false},"outcome":"ok","latency_ms":0.299,"prev_hash":"14f6a8868254a6bd601349ecf132b9e40e7955003fdc117b2acc4cae64b037a9","hash":"dddeff5d43642ccde58770b34837552e169cf2e9a3d811eff0328ec71a325b01"}
```

```bash
npm run --silent verify-audit
# OK: 11 entries, chain intact, head 37cb978ca190bcc6c7467052bb0605d44088d3b6dfe3b385f97959afb5b77b66

# rewrite the scope denial (line 4) as a success, in a copy
cp data/audit.jsonl /tmp/audit-copy.jsonl
sed -i 's/"outcome":"denied"/"outcome":"ok"/' /tmp/audit-copy.jsonl
npm run --silent verify-audit -- /tmp/audit-copy.jsonl; echo "exit code $?"
# TAMPERED: line 4: hash does not match the entry contents (3 entries verified before it)
# exit code 1

# delete line 5 instead
cp data/audit.jsonl /tmp/audit-del.jsonl && sed -i '5d' /tmp/audit-del.jsonl
npm run --silent verify-audit -- /tmp/audit-del.jsonl
# TAMPERED: line 5: expected seq 5, found 6 (4 entries verified before it)
```

`/health` now reports `"audit":{"entries":11,"head_hash":"37cb978c..."}`; storing that value elsewhere is what makes tail truncation or a fully recomputed chain detectable.

### Metrics

```bash
curl -s localhost:3000/metrics
```

Excerpt after the calls above:

```
mcp_auth_failures_total{reason="missing_or_malformed"} 1
mcp_auth_failures_total{reason="invalid_key"} 2
mcp_tool_calls_total{client="assistant-readonly",outcome="ok",tool="search_runbooks"} 1
mcp_tool_calls_total{client="assistant-readonly",outcome="denied",tool="create_incident_ticket"} 1
mcp_tool_calls_total{client="assistant-readonly",outcome="invalid",tool="query_metrics"} 1
mcp_tool_calls_total{client="ops-assistant",outcome="ok",tool="summarize_incident"} 3
mcp_tool_calls_total{client="ops-assistant",outcome="rate_limited",tool="summarize_incident"} 1
mcp_tool_latency_ms_sum{tool="summarize_incident"} 6.033
mcp_tool_latency_ms_count{tool="summarize_incident"} 4
mcp_audit_entries 11
```

The auth failures are the `curl` call without a key (`missing_or_malformed`) and the `curl` call and SDK client with the wrong key (`invalid_key`). Latency sums are local wall time inside the gateway and will differ on your machine.

### Connecting a desktop MCP client over stdio

Desktop clients that launch MCP servers as a child process can use the stdio entrypoint. It reads the client key from `MCP_API_KEY` and applies the same scopes, rate limits and audit log; a missing or wrong key exits with code 1 before serving anything. A generic configuration (the file name and top-level key depend on the client):

```json
{
  "mcpServers": {
    "tidewell-ops": {
      "command": "node",
      "args": ["/absolute/path/to/mcp-tool-server/dist/src/stdio.js"],
      "env": {
        "MCP_API_KEY": "<a key registered in clients.json>",
        "CLIENTS_FILE": "/absolute/path/to/mcp-tool-server/config/clients.json",
        "AUDIT_LOG_FILE": "/absolute/path/to/mcp-tool-server/data/audit.jsonl"
      }
    }
  }
}
```

A quick check from a shell, sending `initialize` and `tools/list` as JSON-RPC lines with the reader key:

```bash
printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"shell","version":"1"}}}' \
  '{"jsonrpc":"2.0","method":"notifications/initialized"}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' \
  | MCP_API_KEY=$READER_KEY node dist/src/stdio.js
# stderr: mcp-tool-server (stdio) ready for client assistant-readonly (llm=stub)
# stdout: the initialize result (serverInfo tidewell-ops-mcp 1.0.0), then a tools/list result
#         with search_runbooks, get_service_status, query_metrics
```

### Adding a client

```bash
npm run --silent hash-key
# key:       mcp_...        (give this to the client once)
# keySha256: 64 hex chars   (put this in config/clients.json)
```

Then add an entry with `id`, `keySha256`, `scopes` and optionally `allowedTools`, `rateLimit`, `toolRateLimits` and `disabled`, and restart. `npm run hash-key -- -` reads an existing key from stdin instead.

### Docker

```bash
docker build -t mcp-tool-server .
docker run --rm -p 3000:3000 -e ALLOWED_HOSTS=localhost,127.0.0.1 \
  -v "$PWD/config/clients.json:/app/config/clients.json:ro" -v mcp-audit:/app/data mcp-tool-server
```

The image runs as the non-root `node` user with a health check on `/health`. Docker builds were not run while writing this README.

## API

### HTTP endpoints

| Method | Path | Auth | Purpose |
|--------|------|------|---------|
| POST | `/mcp` | Bearer key | MCP Streamable HTTP, stateless, JSON responses; body limit `MAX_REQUEST_BYTES` |
| GET, DELETE | `/mcp` | Bearer key | 405: no server-initiated streams or sessions in stateless mode |
| GET | `/health` | none | server info, LLM provider, client count, audit entry count and head hash |
| GET | `/metrics` | none | Prometheus text: tool calls by client, tool and outcome; latency sum and count; auth failures; audit entries |

### MCP tools

| Tool | Scope | Arguments (limits) | Notes |
|------|-------|--------------------|-------|
| `search_runbooks` | `runbooks:read` | `query` (2 to 200 chars), `service?` (enum), `limit` (1 to 10, default 5) | keyword scoring over six runbooks |
| `get_service_status` | `status:read` | `service` (enum of five services) | status, version, last deploy, open incidents, dependencies |
| `query_metrics` | `metrics:read` | `service`, `metric` (`latency_p95_ms`, `error_rate_pct`, `requests_per_sec`, `cpu_pct`), `window_minutes` (5 to 1440, default 60), `step_minutes` (1 to 60, default 5), at most 120 points | seeded synthetic series with min, max, mean, p95, last, change_pct |
| `create_incident_ticket` | `incidents:write` | `service`, `severity` (`sev1` to `sev4`), `title` (5 to 120), `description` (up to 2000), `reporter_email` (sensitive), `dry_run` (default true) | in-memory store, ids from INC-3001 |
| `summarize_incident` | `incidents:read` | `incident_id` (`INC-` and 4 digits) | calls the LLM adapter; output validated by zod |

All input objects are strict: unknown keys are rejected.

### MCP resources and prompts

| Kind | Name | Scope | Content |
|------|------|-------|---------|
| Resource template | `runbook://{id}` | `runbooks:read` | one runbook as Markdown; `resources/list` lists all six |
| Prompt | `incident_review` | `incidents:read` | asks the assistant to review an incident with the tools, without creating tickets |

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `HOST` | `127.0.0.1` | bind address; on loopback, `/mcp` also checks the Host header against localhost names |
| `PORT` | `3000` | HTTP port |
| `ALLOWED_HOSTS` | unset | comma separated Host names accepted on `/mcp` (use when binding to `0.0.0.0`) |
| `CLIENTS_FILE` | `config/clients.json` | client ids, key hashes, scopes, allowlists, rate limits |
| `AUDIT_LOG_FILE` | `data/audit.jsonl` | audit log path (created with mode 0600; gitignored) |
| `RATE_LIMIT_CAPACITY` | `20` | default bucket size for clients without `rateLimit` |
| `RATE_LIMIT_REFILL_PER_SEC` | `2` | default refill rate |
| `MAX_OUTPUT_BYTES` | `32768` | largest tool result returned |
| `MAX_REQUEST_BYTES` | `64kb` | largest request body on `/mcp` |
| `MCP_API_KEY` | unset | client key for the stdio entrypoint and `examples/client.ts` |
| `MCP_URL` | `http://127.0.0.1:3000/mcp` | server URL for `examples/client.ts` |
| `LLM_PROVIDER` | auto | `stub`, `openai` or `anthropic`; auto picks anthropic if its key is set, else openai, else stub |
| `ANTHROPIC_API_KEY` | unset | enables the Anthropic Messages API adapter |
| `ANTHROPIC_MODEL` | `claude-sonnet-5-5` | model for the Anthropic adapter |
| `OPENAI_API_KEY` | unset | enables the OpenAI Chat Completions adapter |
| `OPENAI_MODEL` | `gpt-4o-mini` | model for the OpenAI adapter |
| `OPENAI_BASE_URL` | `https://api.openai.com/v1` | base URL for OpenAI compatible endpoints |

## Tests

```bash
npm test
```

51 tests (vitest), all offline:

* `test/tools.test.ts` (16): the SDK `Client` against the server over `InMemoryTransport`: per-client tool lists and allowlists, JSON Schemas derived from zod, hidden and unknown tools denied the same way and audited, runbook ranking and service filter, service status, deterministic metric series and stats, validation failures (bad enum, unknown key, long string, too many points), ticket dry run and real creation with the email redacted in the audit file, the stand-in summaries for both incidents, invalid or failing model output, the output size cap, resources and the scoped prompt.
* `test/http.test.ts` (7): real Streamable HTTP on an ephemeral port: `/health`, 401 for missing, malformed, wrong and revoked keys with nothing audited, the SDK client failing with a 401, scoped listing and denial over HTTP, 405 for GET, 413 for oversized bodies, 403 for a foreign Host header, a rate-limit hit with `retry_after_ms`, and an end-to-end audit chain checked by `verify-audit`, then tampered and detected.
* `test/audit.test.ts` (7): redaction, canonical JSON, chain links, detection of an edited field, a deleted line, reordered lines, a forged link and a non-JSON line, and continuing the chain after a restart.
* `test/llm.test.ts` (8): provider selection, OpenAI and Anthropic request shapes and response parsing with a stubbed `fetch`, HTTP errors, Anthropic refusals, `summarize_incident` end to end through the Anthropic adapter, and summary validation.
* `test/clients.test.ts` (6): key hashing, authentication, disabled clients, rejection of plaintext keys and duplicate ids, bearer header parsing, and that the README demo keys match `config/clients.json`.
* `test/rateLimit.test.ts` (4): burst and refusal, refill, per-tool buckets that do not drain the client bucket, and client isolation.
* `test/cli.test.ts` (3): `hash-key`, `verify-audit` on a missing file, and the stdio entrypoint driven by the SDK's `StdioClientTransport` (scopes, a tool call, the audit entry, and exit code 1 for a wrong key).

`npm run typecheck` checks sources, scripts, the example and the tests with `tsc --noEmit` (TypeScript 7, strict).

## Project structure

```
src/
  main.ts           HTTP entrypoint
  stdio.ts          stdio entrypoint (key from MCP_API_KEY)
  http.ts           Express app: bearer auth, /mcp, /health, /metrics
  mcp.ts            per-principal McpServer: tool handlers, runbook resources, prompt
  gateway.ts        policy pipeline: authorize, rate limit, validate, run, check output, audit
  clients.ts        clients file schema, key hashing, constant-time authentication
  rateLimit.ts      token buckets per client and per tool
  audit.ts          redaction, canonical JSON, hash-chained JSONL writer and verifier
  metrics.ts        Prometheus text counters
  app.ts            wiring
  config.ts         settings from environment variables
  data/fixtures.ts  synthetic services, runbooks and incidents
  tools/            ops.ts (four tools), summarize.ts, tickets.ts, types.ts, index.ts
  llm/              adapter.ts, stub.ts, openai.ts, anthropic.ts
scripts/            hash-key.ts, verify-audit.ts
examples/client.ts  SDK client over Streamable HTTP
config/clients.json demo clients (hashes only)
test/               vitest suites and helpers
docs/               architecture.png
```

## Built with AI assistance

This project was developed with Claude Code as an AI coding assistant. Every command and every number in this README was produced by running the code in this repository locally on the sample data.

## License

MIT, see [LICENSE](LICENSE).
