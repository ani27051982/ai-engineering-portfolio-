# MCP Tool Server: Scoped, Rate Limited and Audited Tools for AI Assistants

A personal reference implementation of a Model Context Protocol (MCP) server that gives AI assistants a small set of safe engineering-operations tools. Every client authenticates with its own API key (stored only as a SHA-256 hash) and holds scopes that decide which tools it can see and call. Each tool call passes one policy pipeline: scope check, token bucket rate limit, strict zod input validation, the tool itself, output schema and size checks, and finally a hash-chained JSON Lines audit entry with sensitive arguments redacted. The tools work on synthetic data for Tidewell Freight, a fictional parcel carrier: runbook search, service status, metric queries, a ticket write tool that defaults to a dry run, and an AI-backed incident summariser whose model output is validated before it is returned. It is served over Streamable HTTP (Express) and stdio, written in TypeScript on the official MCP SDK, and runs offline with a deterministic stand-in summariser.

With `KAFKA_ENABLED=true` the server also works through Kafka (kafkajs). Every audit entry is published as a `tool.called` event keyed by client id, with its hash-chain fields, and a separate verifier process (consumer group `mcp-audit-verifier`) checks each client's chain from the topic, counts usage and raises `audit.alert` events on tampering, gaps or bursts of denials. The write tool becomes asynchronous: a real ticket request is published as an `incident.requested` command, a ticket worker (group `mcp-ticket-worker`) creates the ticket idempotently with retries and a dead-letter topic, and the new `get_ticket_request` tool reports the outcome. Kafka is off by default, so the offline run and the tests need no broker; the Kafka paths are tested with an in-memory broker and have not been run against a live broker here.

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

    AUD -.->|"KAFKA_ENABLED: tool.called<br/>key = client id, buffered"| TC[["mcp.tool-calls"]]
    TC --> VERIF["Audit verifier<br/>group mcp-audit-verifier"]
    VERIF -->|"audit.alert"| ALERTS[["mcp.alerts"]]
    VERIF -.->|"unparseable"| DLQ1[["mcp.tool-calls.dlq"]]
    WRITE -->|"dry_run false, Kafka mode<br/>incident.requested, key = service"| CMD[["mcp.incident-commands"]]
    CMD --> WORKER["Ticket worker<br/>group mcp-ticket-worker"]
    WORKER -->|"incident.created or incident.failed"| EVT[["mcp.incident-events"]]
    WORKER -.->|"failed after retries, unparseable"| DLQ2[["mcp.incident-commands.dlq"]]
    CMD --> STATUS["Status read model<br/>get_ticket_request"]
    EVT --> STATUS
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
* **The server is deliberately single process.** Rate limit buckets, the default ticket store and the audit chain live in one process. Several replicas would need a shared limiter (for example Redis) and either a shared log service or one chain per replica. In Kafka mode the work that does not belong in a request (verifying the audit stream, creating tickets) runs in separate consumer processes.
* **Kafka carries the audit stream and the ticket commands, and the file stays the source of truth.** A tool call never waits for Kafka: its event goes into a bounded buffer that a background sender drains, and drops or send errors are counted on `/metrics`. Each event carries the audit line unchanged plus the client's own chain position (`client_seq`, `client_prev_hash`), so a consumer can verify one client from one partition. The ticket command is different: it is the request itself, so the tool waits for the broker to acknowledge it (acks=all) and says `queue_unavailable` if it does not. Details in [Kafka design](#kafka-design).
* **Consumers are written for redelivery.** Offsets are committed only after a message is fully handled, so every handler is idempotent: the verifier skips an event whose `client_seq` it has already seen, the ticket worker looks up the request id before creating a ticket, and the status read model only moves a request forward. Unusable messages go to a dead-letter topic with their origin and error in headers, so one bad record does not stop a partition.

## Kafka design

Kafka is used only when `KAFKA_ENABLED=true`. The client is kafkajs 2.2.4, loaded lazily so the default path never imports it, behind a small interface (`src/kafka/types.ts`) that the unit tests implement with an in-memory broker. **The Kafka paths are tested with that in-memory broker and with fake kafkajs objects; they have not been run against a live broker here.** Integration tests for a real broker are included and skipped unless `KAFKA_BOOTSTRAP_SERVERS` is set (see [Tests](#tests)).

### Topics, keys and ordering

| Topic | Key | Written by | Read by | Message (schema) |
|-------|-----|------------|---------|------------------|
| `mcp.tool-calls` | client id | MCP server, background buffer | `mcp-audit-verifier` | `tool.called` (`schemas/tool-called.v1.json`) |
| `mcp.alerts` | client id | verifier | downstream alerting (none here) | `audit.alert` (`schemas/audit-alert.v1.json`) |
| `mcp.tool-calls.dlq` | original key | verifier | operators | the original record plus `dlq-*` headers |
| `mcp.incident-commands` | service name | MCP server, awaited | `mcp-ticket-worker`; each server's status group | `incident.requested` (`schemas/incident-requested.v1.json`) |
| `mcp.incident-events` | service name | ticket worker | each server's status group | `incident.created`, `incident.failed` |
| `mcp.incident-commands.dlq` | original key | ticket worker | operators | the original record plus `dlq-*` headers |

`docker-compose.yml` creates each topic with 3 partitions. Keying by client id puts all of one client's events in one partition, in order, which is what lets the verifier check a client's chain without coordinating across partitions; the cost is that one very busy client is one hot partition. Keying commands and outcomes by service name means one worker handles a service's tickets in order. The producer uses kafkajs' Java-compatible murmur2 partitioner, `idempotent: true` (the broker drops a retried batch it already has, by producer id and sequence number, so a retry neither duplicates nor reorders within a producer session), `acks: -1` (all in-sync replicas) and one request in flight.

### Delivery semantics

* **`tool.called`: at least once while the server runs, bounded.** An event leaves the buffer only after the broker acknowledged it; a failed send is retried with backoff (200 ms doubling to 10 s). When the buffer is full (`KAFKA_BUFFER_MAX`) new events are dropped and counted, and on shutdown the buffer gets 5 seconds to flush. A dropped event shows up downstream as a `chain_gap` alert, and the JSONL file still has it. A duplicate (a resend after an unknown outcome) is recognised by `client_seq` and skipped.
* **Consumers: at least once with idempotent handlers.** `autoCommit` is off; the offset after a message is committed only when its handler returned. If the handler throws, nothing is committed and kafkajs restarts the consumer from the committed offset, so the message is processed again. The verifier writes its alerts before committing (an alert that cannot be written means the event is checked again) and alert ids are deterministic (`kind:client:client_seq`) so a downstream consumer can de-duplicate. The ticket worker keeps a request-id index in its tracker file, so a command redelivered after a crash republishes the existing ticket's `incident.created` instead of opening a second ticket.
* **`incident.requested`: acknowledged or refused.** `create_incident_ticket` with `dry_run: false` waits up to `KAFKA_COMMAND_TIMEOUT_MS` for acks=all. If the broker does not answer it returns `queue_unavailable` with the request id; the send may still complete later, so the message tells the client to check `get_ticket_request` before retrying.

### Retries, dead letters and poison messages

The ticket worker retries a failing tracker in process with exponential backoff (`TICKET_WORKER_BACKOFF_MS` 200: waits of 200, 400 and 800 ms over 4 attempts by default). After the last attempt it copies the original record (key, value and headers unchanged) to `mcp.incident-commands.dlq`, publishes `incident.failed` so the requester sees the failure, and commits. A message that can never be processed (empty value, invalid JSON, an unknown schema version, a schema violation, or a `tool.called` whose key is not its client id) goes to the dead-letter topic at once with `dlq-attempts: 1`. Dead-letter headers: `dlq-original-topic`, `dlq-original-partition`, `dlq-original-offset`, `dlq-consumer-group`, `dlq-reason`, `dlq-error`, `dlq-attempts`, `dlq-failed-at`. If the dead-letter write itself fails, the handler throws and the message is retried rather than lost.

### Schemas and evolution

The zod schemas in `src/events/schemas.ts` are the source of truth. Producers validate before sending and consumers validate after reading; `npm run schemas` writes them as JSON Schema files under `schemas/` (the contract for consumers in other languages), and a test fails when the files drift from the code. The major version travels in the `schema-version` header and the `schema_version` field; version 1 consumers send other versions to the dead-letter topic. Within a version only optional fields are added and readers ignore fields they do not know, except inside the audit entry, which is kept whole because the hash covers every field. A breaking change becomes version 2, and consumers accept both until producers have moved. Every message also carries `content-type`, `event-type`, `producer`, `client-id` and `request-id` headers; for the ticket flow the request id is the ticket request id, so one id follows a request through command, outcome and dead-letter records.

### Metrics, lag and health

| Process | Series |
|---------|--------|
| MCP server (`/metrics`) | `mcp_kafka_events_published_total{topic}`, `mcp_kafka_events_dropped_total{reason=buffer_full,invalid,shutdown}`, `mcp_kafka_publish_errors_total{topic,kind=error,stalled}`, `mcp_kafka_buffer_depth`, `mcp_kafka_producer_connected`, `mcp_ticket_requests_total{result}`, and the consumer series below for its status group |
| Verifier (`:3001/metrics`) | `mcp_verifier_events_total{result=verified,anchored,duplicate,alerted,dead_lettered}`, `mcp_verifier_alerts_total{kind}`, `mcp_verifier_client_calls_total{client,outcome}` |
| Ticket worker (`:3002/metrics`) | `mcp_ticket_worker_commands_total{result=created,duplicate,failed,dead_lettered}`, `mcp_ticket_worker_tickets` |
| Every consumer | `mcp_kafka_consumer_lag{group,topic,partition}` (from kafkajs' end-of-batch events), `mcp_kafka_consumer_messages_total`, `mcp_kafka_consumer_failures_total` |

In Kafka mode the server's `/health` adds a `kafka` block: brokers, `producer_connected`, `buffer_depth`, `status_consumer_running` and request counts by status.

### When the broker is down

Tool calls are unaffected: they are answered and audited as usual, events wait in the buffer (and are dropped and counted beyond `KAFKA_BUFFER_MAX`), and the producer reconnects with backoff. `create_incident_ticket` with `dry_run: false` answers `queue_unavailable` after the command timeout and the request is recorded as `publish_failed`; dry runs and every other tool keep working. The verifier and the ticket worker retry their start with backoff and continue from their committed offsets when the broker is back. This was checked locally with the built server and the real kafkajs client pointed at a port with nothing listening:

```bash
KAFKA_ENABLED=true KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:1 AUDIT_LOG_FILE=/tmp/mcpk2/audit.jsonl npm start
MCP_API_KEY=$OPS_KEY npm run --silent example -- get_service_status '{"service":"billing-worker"}'
# {"service": "billing-worker", "status": "degraded", ...}      (answered as usual)
MCP_API_KEY=$OPS_KEY npm run --silent example -- create_incident_ticket \
  '{"service":"billing-worker","severity":"sev3","title":"Invoice queue backlog","reporter_email":"oncall@tidewell.example","dry_run":false}'
# ERROR {
#   "error": "queue_unavailable",
#   "message": "The incident queue did not accept request req-89227fbd-efb4-43fa-bc1a-6a731fe4d901 (incident command send timed out after 5000 ms). It may still arrive; check get_ticket_request before retrying."
# }
curl -s localhost:3000/health
# {..., "audit":{"entries":2,...},"kafka":{"enabled":true,"brokers":["127.0.0.1:1"],"producer_connected":false,"buffer_depth":2,
#  "status_consumer_running":false,"ticket_requests":{"publish_failed":1,"queued":0,"created":0,"failed":0}}}
sleep 15; curl -s localhost:3000/metrics | grep -E '^mcp_kafka_(publish|buffer|producer)'
# mcp_kafka_publish_errors_total{kind="error",topic="mcp.tool-calls"} 2
# mcp_kafka_publish_errors_total{kind="stalled",topic="mcp.tool-calls"} 1
# mcp_kafka_buffer_depth 2
# mcp_kafka_producer_connected 0
```

On SIGTERM the server stopped 5055 ms later, after logging `kafka publisher: 2 events not sent before shutdown`: the 5 second flush limit, with both events counted as `dropped{reason="shutdown"}`. Both events are still in the audit file.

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

### Kafka mode without a broker: npm run kafka-demo

`scripts/kafka-demo.ts` runs the Kafka design end to end on the in-memory broker, with the same classes the real processes use (server runtime, verifier, ticket worker) and the demo clients from `config/clients.json`. Everything below is from one local run of `npm run --silent kafka-demo`, shortened where marked. Ids, timestamps and hashes differ on every run, and partition numbers come from the in-memory broker's SHA-256 partitioner, not Kafka's murmur2.

Three tool calls produce three `tool.called` events. The first, as consumed:

```
topic=mcp.tool-calls partition=0 offset=0 key=assistant-readonly
headers={"content-type":"application/json","schema-version":"1","event-type":"tool.called","producer":"mcp-tool-server","client-id":"assistant-readonly","request-id":"1c426840-bbd0-429c-9861-2ccbc4191c98"}
```

```json
{
  "schema_version": 1,
  "event_type": "tool.called",
  "event_id": "847330c7-7146-4cd0-a5f3-7fe4f5ae7ade",
  "request_id": "1c426840-bbd0-429c-9861-2ccbc4191c98",
  "entry": {
    "seq": 1, "ts": "2026-12-16T04:01:47.093Z", "client_id": "assistant-readonly", "transport": "demo",
    "tool": "get_service_status", "args": { "service": "billing-worker" }, "outcome": "ok", "latency_ms": 1.845,
    "prev_hash": "0000000000000000000000000000000000000000000000000000000000000000",
    "hash": "5401629daaaeb2ad1232df29f19df07181187f4d833151fab582cece48932c1f"
  },
  "client_chain": { "client_seq": 1, "client_prev_hash": "0000000000000000000000000000000000000000000000000000000000000000" }
}
```

`entry` is the audit line exactly as written to the file. The verifier then reports usage `{"assistant-readonly":{"ok":2},"ops-assistant":{"ok":1}}`. Next the read-only client calls the write tool five times; each call is denied, and the fifth raises a warning:

```json
{ "event_type": "audit.alert", "alert_id": "repeated_denials:assistant-readonly:7", "client_id": "assistant-readonly",
  "kind": "repeated_denials", "severity": "warning",
  "detail": "5 denied or rate-limited calls within 60 s (latest: create_incident_ticket, denied)",
  "entry_seq": 8, "client_seq": 7, "source": { "topic": "mcp.tool-calls", "partition": 0, "offset": "6" } }
```

Rewriting one stored denial as `"outcome":"ok"` on the topic and reading it again with a fresh consumer group:

```json
{ "event_type": "audit.alert", "alert_id": "hash_mismatch:assistant-readonly:3", "client_id": "assistant-readonly",
  "kind": "hash_mismatch", "severity": "critical", "detail": "entry seq 4: hash does not match the entry contents",
  "entry_seq": 4, "client_seq": 3, "source": { "topic": "mcp.tool-calls", "partition": 0, "offset": "2" } }
```

A record that is not JSON goes to the dead-letter topic with the original value and these headers:

```
topic=mcp.tool-calls.dlq partition=1 offset=0 key=ops-assistant
headers={"dlq-original-topic":"mcp.tool-calls","dlq-original-partition":"1","dlq-original-offset":"1","dlq-consumer-group":"mcp-audit-verifier","dlq-reason":"invalid_json","dlq-error":"value is not valid JSON","dlq-attempts":"1","dlq-failed-at":"2026-12-16T04:01:47.111Z"}
```

The asynchronous ticket flow. `create_incident_ticket` with `dry_run: false` answers at once with a request id, and publishes the command keyed by service name (the reporter email is not on the topic):

```
{"dry_run":false,"ticket_id":null,"ticket":{"service":"billing-worker","severity":"sev3","title":"Invoice queue backlog","description":"","created_by":"ops-assistant"},"status":"queued","request_id":"req-72d5318c-cf5f-4741-b739-75301278c94d"}

topic=mcp.incident-commands partition=2 offset=0 key=billing-worker
headers={...,"event-type":"incident.requested",...,"client-id":"ops-assistant","request-id":"req-72d5318c-cf5f-4741-b739-75301278c94d"}
{"schema_version":1,"event_type":"incident.requested","request_id":"req-72d5318c-cf5f-4741-b739-75301278c94d","requested_at":"2026-12-16T04:01:47.113Z",
 "requested_by":"ops-assistant","service":"billing-worker","severity":"sev3","title":"Invoice queue backlog","description":""}
```

`get_ticket_request` says `"status":"queued"` until the worker has run, then:

```
{"request_id":"req-72d5318c-cf5f-4741-b739-75301278c94d","status":"created","service":"billing-worker","severity":"sev3","title":"Invoice queue backlog",
 "requested_at":"2026-12-16T04:01:47.113Z","ticket_id":"INC-3001","error":null,"updated_at":"2026-12-16T04:01:47.119Z"}
```

The demo's tracker rejects `route-planner` tickets (fault injection; in the worker process the same switch is `TICKET_WORKER_FAIL_SERVICES`). The demo worker uses 3 attempts with a 20 ms base backoff. After three attempts the command is dead-lettered with its headers, `incident.failed` is published, and `get_ticket_request` reports `"status":"failed","error":"tracker rejected the ticket for route-planner (fault injection)"`. The dead-letter headers:

```
{"content-type":"application/json","schema-version":"1","event-type":"incident.requested","producer":"mcp-tool-server","client-id":"ops-assistant",
 "request-id":"req-e3228415-c942-40b0-8b26-315840c376c4","dlq-original-topic":"mcp.incident-commands","dlq-original-partition":"2","dlq-original-offset":"1",
 "dlq-consumer-group":"mcp-ticket-worker","dlq-reason":"processing_failed","dlq-error":"tracker rejected the ticket for route-planner (fault injection)",
 "dlq-attempts":"3","dlq-failed-at":"2026-12-16T04:01:47.180Z"}
```

Metrics at the end of the run (excerpts):

```
# server
mcp_kafka_events_published_total{topic="mcp.tool-calls"} 13
mcp_kafka_events_dropped_total{reason="buffer_full"} 0
mcp_ticket_requests_total{result="queued"} 2
mcp_kafka_consumer_lag{group="mcp-ticket-status-demo",partition="2",topic="mcp.incident-events"} 0
mcp_kafka_buffer_depth 0
# verifier
mcp_verifier_events_total{result="verified"} 12
mcp_verifier_events_total{result="alerted"} 1
mcp_verifier_events_total{result="dead_lettered"} 1
mcp_verifier_client_calls_total{client="assistant-readonly",outcome="denied"} 5
mcp_verifier_alerts_total{kind="repeated_denials"} 1
```

13 audit entries became 13 `tool.called` events; the topic also holds the one poison record. The `hash_mismatch` alert came from the second consumer group, whose metrics are not shown.

### Kafka mode with docker compose

```bash
docker compose up --build
# optional: make the worker reject route-planner tickets to see the dead-letter flow
TICKET_WORKER_FAIL_SERVICES=route-planner docker compose up --build
```

`docker-compose.yml` starts `apache/kafka:3.9.0` as a single-node KRaft broker, a one-shot `kafka-init` step that creates the six topics with 3 partitions each, the MCP server with `KAFKA_ENABLED=true` on port 3000, the audit verifier (metrics on port 3001, state file on a volume) and the ticket worker (port 3002, tracker file on a volume). The same image runs all three Node processes. From the host, Kafka is on `localhost:9094`. The compose file was written for this README but not run: there was no Docker daemon available.

### Docker

```bash
docker build -t mcp-tool-server .
docker run --rm -p 3000:3000 -e ALLOWED_HOSTS=localhost,127.0.0.1 \
  -v "$PWD/config/clients.json:/app/config/clients.json:ro" -v mcp-audit:/app/data mcp-tool-server
```

The image runs as the non-root `node` user with a health check on `/health`. Docker builds were not run while writing this README. For Kafka mode with Docker, see the compose section above.

## API

### HTTP endpoints

| Method | Path | Auth | Purpose |
|--------|------|------|---------|
| POST | `/mcp` | Bearer key | MCP Streamable HTTP, stateless, JSON responses; body limit `MAX_REQUEST_BYTES` |
| GET, DELETE | `/mcp` | Bearer key | 405: no server-initiated streams or sessions in stateless mode |
| GET | `/health` | none | server info, LLM provider, client count, audit entry count and head hash |
| GET | `/metrics` | none | Prometheus text: tool calls by client, tool and outcome; latency sum and count; auth failures; audit entries; in Kafka mode also the `mcp_kafka_*` and `mcp_ticket_*` series listed under Kafka design |

In Kafka mode `/health` gains a `kafka` block: `brokers`, `producer_connected`, `buffer_depth`, `status_consumer_running` and `ticket_requests` (counts by status). The audit verifier (default port 3001) and the ticket worker (default port 3002) each serve their own `GET /health` (`status` is `starting` until the consumer runs, then `ok`) and `GET /metrics`, with no authentication. They bind to `HOST`, which defaults to `127.0.0.1`.

### MCP tools

| Tool | Scope | Arguments (limits) | Notes |
|------|-------|--------------------|-------|
| `search_runbooks` | `runbooks:read` | `query` (2 to 200 chars), `service?` (enum), `limit` (1 to 10, default 5) | keyword scoring over six runbooks |
| `get_service_status` | `status:read` | `service` (enum of five services) | status, version, last deploy, open incidents, dependencies |
| `query_metrics` | `metrics:read` | `service`, `metric` (`latency_p95_ms`, `error_rate_pct`, `requests_per_sec`, `cpu_pct`), `window_minutes` (5 to 1440, default 60), `step_minutes` (1 to 60, default 5), at most 120 points | seeded synthetic series with min, max, mean, p95, last, change_pct |
| `create_incident_ticket` | `incidents:write` | `service`, `severity` (`sev1` to `sev4`), `title` (5 to 120), `description` (up to 2000), `reporter_email` (sensitive), `dry_run` (default true) | default mode: in-memory store, ids from INC-3001. Kafka mode with `dry_run: false`: publishes `incident.requested` and returns `status: "queued"` and a `request_id`; the ticket worker creates the ticket |
| `get_ticket_request` | `incidents:read` | `request_id` (`req-` and a UUID) | Kafka mode only: `queued`, `created` (with `ticket_id`), `failed` (with `error`) or `publish_failed`; a client sees only its own requests, others read as `not_found` |
| `summarize_incident` | `incidents:read` | `incident_id` (`INC-` and 4 digits) | calls the LLM adapter; output validated by zod |

All input objects are strict: unknown keys are rejected. Without Kafka the server lists five tools, exactly as before; with `KAFKA_ENABLED=true` it lists six.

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

Kafka settings. All are read by the server, the verifier and the ticket worker; none has an effect unless `KAFKA_ENABLED` is true (the workers always use Kafka).

| Variable | Default | Meaning |
|----------|---------|---------|
| `KAFKA_ENABLED` | `false` | `true` turns on Kafka mode in the server (`true`, `false`, `1`, `0`, `yes`, `no`; anything else stops startup) |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | comma separated broker list |
| `KAFKA_CLIENT_ID` | `mcp-tool-server` | Kafka client id |
| `KAFKA_TOPIC_TOOL_CALLS` | `mcp.tool-calls` | `tool.called` events |
| `KAFKA_TOPIC_ALERTS` | `mcp.alerts` | `audit.alert` events |
| `KAFKA_TOPIC_TOOL_CALLS_DLQ` | `mcp.tool-calls.dlq` | verifier dead letters |
| `KAFKA_TOPIC_INCIDENT_COMMANDS` | `mcp.incident-commands` | `incident.requested` commands |
| `KAFKA_TOPIC_INCIDENT_EVENTS` | `mcp.incident-events` | `incident.created` and `incident.failed` |
| `KAFKA_TOPIC_INCIDENT_COMMANDS_DLQ` | `mcp.incident-commands.dlq` | ticket worker dead letters |
| `KAFKA_BUFFER_MAX` | `10000` | events held in memory before new ones are dropped and counted |
| `KAFKA_BATCH_SIZE` | `100` | events per background send |
| `KAFKA_SEND_TIMEOUT_MS` | `10000` | a background send slower than this is counted as stalled |
| `KAFKA_COMMAND_TIMEOUT_MS` | `5000` | how long `create_incident_ticket` waits for the broker before `queue_unavailable` |
| `KAFKA_CONNECTION_TIMEOUT_MS` | `3000` | kafkajs connection timeout |
| `KAFKA_VERIFIER_GROUP` | `mcp-audit-verifier` | verifier consumer group |
| `KAFKA_TICKET_WORKER_GROUP` | `mcp-ticket-worker` | ticket worker consumer group |
| `KAFKA_STATUS_GROUP_PREFIX` | `mcp-ticket-status` | each server instance reads ticket status with its own group, this prefix plus a random suffix |
| `VERIFIER_PORT` | `3001` | verifier `/health` and `/metrics` |
| `VERIFIER_STATE_FILE` | unset | file where the verifier keeps chain heads and usage counts; unset keeps them in memory only |
| `VERIFIER_DENIAL_THRESHOLD` | `5` | denied or rate-limited calls by one client that raise `repeated_denials` |
| `VERIFIER_DENIAL_WINDOW_SECONDS` | `60` | window for that count |
| `TICKET_WORKER_PORT` | `3002` | ticket worker `/health` and `/metrics` |
| `TICKETS_FILE` | `data/tickets.jsonl` | the worker's ticket store (stands in for a ticket tracker) |
| `TICKET_WORKER_MAX_ATTEMPTS` | `4` | attempts per command before it is dead-lettered |
| `TICKET_WORKER_BACKOFF_MS` | `200` | base of the exponential backoff between attempts |
| `TICKET_WORKER_FAIL_SERVICES` | unset | comma separated services the worker always fails (fault injection for demos and tests) |

## Tests

```bash
npm test
```

90 tests (vitest), all offline, plus 2 broker integration tests that are skipped unless `KAFKA_BOOTSTRAP_SERVERS` is set. The Kafka unit tests run against `InMemoryKafka` (`src/kafka/memory.ts`), an in-memory broker with partitions, keys, per-group committed offsets, redelivery from the last commit, a down switch and a way to hold sends open:

* `test/tools.test.ts` (16): the SDK `Client` against the server over `InMemoryTransport`: per-client tool lists and allowlists, JSON Schemas derived from zod, hidden and unknown tools denied the same way and audited, runbook ranking and service filter, service status, deterministic metric series and stats, validation failures (bad enum, unknown key, long string, too many points), ticket dry run and real creation with the email redacted in the audit file, the stand-in summaries for both incidents, invalid or failing model output, the output size cap, resources and the scoped prompt.
* `test/http.test.ts` (7): real Streamable HTTP on an ephemeral port: `/health`, 401 for missing, malformed, wrong and revoked keys with nothing audited, the SDK client failing with a 401, scoped listing and denial over HTTP, 405 for GET, 413 for oversized bodies, 403 for a foreign Host header, a rate-limit hit with `retry_after_ms`, and an end-to-end audit chain checked by `verify-audit`, then tampered and detected.
* `test/audit.test.ts` (7): redaction, canonical JSON, chain links, detection of an edited field, a deleted line, reordered lines, a forged link and a non-JSON line, and continuing the chain after a restart.
* `test/llm.test.ts` (8): provider selection, OpenAI and Anthropic request shapes and response parsing with a stubbed `fetch`, HTTP errors, Anthropic refusals, `summarize_incident` end to end through the Anthropic adapter, and summary validation.
* `test/clients.test.ts` (6): key hashing, authentication, disabled clients, rejection of plaintext keys and duplicate ids, bearer header parsing, and that the README demo keys match `config/clients.json`.
* `test/rateLimit.test.ts` (4): burst and refusal, refill, per-tool buckets that do not drain the client bucket, and client isolation.
* `test/kafka.publisher.test.ts` (11): every audit entry published keyed by client id with chain fields and headers, client chains continued across a restart, tool calls unaffected while the broker is down with the buffer delivered in order afterwards, drops counted when the buffer is full, a stalled send counted and not sent twice, flush on close with unsent events counted, an invalid event dropped without throwing, `schemas/*.json` in step with zod, validation on produce, poison classification on consume, and the `/health` Kafka block only in Kafka mode.
* `test/kafka.verifier.test.ts` (10): per-client chain checks with usage counts and every offset committed, `hash_mismatch` for an edited event, `chain_broken` for an edited event with a recomputed hash, `chain_gap` for missing events, one `repeated_denials` alert for a burst, dead-lettering an unparseable message, no commit when an alert cannot be published and a single alert after redelivery, duplicates skipped, resuming from the state file and committed offsets, and anchoring when starting mid-stream.
* `test/kafka.tickets.test.ts` (12): `get_ticket_request` listed in Kafka mode only, no event for a dry run, `incident.requested` keyed by service with a request id, the worker end to end, idempotency on redelivery, the tracker's request-id index across a worker restart, retries with exponential backoff, dead-lettering after the last attempt with `incident.failed`, a poison command dead-lettered at once, `queue_unavailable` when the broker does not take the command, requests visible only to their owner, and status rebuilt from the topics in a restarted server.
* `test/kafka.adapter.test.ts` (6): the kafkajs adapter with a stubbed kafkajs object (idempotent producer, `acks=-1`, keys and headers; consumer with auto-commit off and explicit offset commits; next offset as an int64 string), settings defaults and validation, and commit only after the handler succeeded.
* `test/cli.test.ts` (3): `hash-key`, `verify-audit` on a missing file, and the stdio entrypoint driven by the SDK's `StdioClientTransport` (scopes, a tool call, the audit entry, and exit code 1 for a wrong key).

`npm run typecheck` checks sources, scripts, the example and the tests with `tsc --noEmit` (TypeScript 7, strict). `npm run schemas -- --check` exits 1 if a file under `schemas/` differs from what the zod schemas generate.

Broker integration tests (`test/kafka.integration.test.ts`, 2 tests): tool calls made over real HTTP are published, consumed by the verifier, and a forged event on the topic raises `hash_mismatch`; and the asynchronous ticket flow runs end to end (command, worker, `incident.created`, `get_ticket_request`). Each run creates its own topics and consumer groups and deletes them afterwards. To run them against a local single-node broker:

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:3.9.0
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:kafka
```

With the compose stack running instead, use `KAFKA_BOOTSTRAP_SERVERS=localhost:9094`.

These were not run here: there was no broker and no Docker daemon in the environment where this was written. Pointed at a closed port (`KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:1`), they fail within a few seconds with `KafkaJSNumberOfRetriesExceeded` rather than hanging.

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
  kafka/            types.ts (client interface), kafkajs.ts (adapter), memory.ts (in-memory broker), config.ts
  events/           schemas.ts (zod event schemas), publisher.ts (bounded buffer), toolCalls.ts, incidents.ts,
                    verifier.ts, ticketWorker.ts, consumer.ts (commit after processing, retries, DLQ), runtime.ts
  workers/          verifier.ts and ticketWorker.ts entrypoints, opsServer.ts (/health, /metrics)
  data/fixtures.ts  synthetic services, runbooks and incidents
  tools/            ops.ts (four tools plus get_ticket_request), summarize.ts, tickets.ts, types.ts, index.ts
  llm/              adapter.ts, stub.ts, openai.ts, anthropic.ts
scripts/            hash-key.ts, verify-audit.ts, gen-schemas.ts, kafka-demo.ts
schemas/            JSON Schema files generated from the zod event schemas
examples/client.ts  SDK client over Streamable HTTP
config/clients.json demo clients (hashes only)
test/               vitest suites and helpers; kafka.*.test.ts for Kafka
docker-compose.yml  Kafka, the server, the verifier and the ticket worker
docs/               architecture.png
```

## Built with AI assistance

This project was developed with Claude Code as an AI coding assistant. Every command and every number in this README was produced by running the code in this repository locally on the sample data. The Kafka code paths were tested with an in-memory fake broker and a stubbed kafkajs object, and the broker-down behaviour with the real kafkajs client against a closed port. They were never run against a live Kafka broker, and `docker-compose.yml` and the Docker image were not run.

## License

MIT, see [LICENSE](LICENSE).
