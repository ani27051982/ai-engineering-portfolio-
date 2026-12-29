# MCP Tool Server: Scoped, Rate Limited and Audited Tools for AI Assistants

[![nodejs / mcp-tool-server](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/nodejs-mcp-tool-server.yml/badge.svg?branch=main)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/nodejs-mcp-tool-server.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/nodejs-mcp-tool-server.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/nodejs-mcp-tool-server.yml)
![Node.js](https://img.shields.io/badge/Node.js-22-5FA04E?logo=nodedotjs&logoColor=white)
![TypeScript](https://img.shields.io/badge/TypeScript-Typed-3178C6?logo=typescript&logoColor=white)
![MCP](https://img.shields.io/badge/MCP-TypeScript%20SDK-000000?logo=modelcontextprotocol&logoColor=white)
![React](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Event%20Streaming-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Postgres-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Rate%20Limits-DC382D?logo=redis&logoColor=white)
![Vitest](https://img.shields.io/badge/Vitest-Automated%20Testing-6E9F18?logo=vitest&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Manifests-326CE5?logo=kubernetes&logoColor=white)

A reference implementation of a Model Context Protocol (MCP) server that gives AI assistants a small set of safe engineering-operations tools. Every client authenticates with its own API key (stored only as a SHA-256 hash) and holds scopes that decide which tools it can see and call. Each tool call passes one policy pipeline: token bucket rate limit, scope check, strict zod input validation, the tool itself, output schema and size checks, and finally a hash-chained audit entry with sensitive arguments redacted. The tools work on synthetic data for Tidewell Freight, a fictional parcel carrier: runbook search, service status, metric queries, a ticket write tool that defaults to a dry run, and an AI-backed incident summariser whose model output is validated before it is returned. It is served over Streamable HTTP (Express) and stdio, written in TypeScript on the official MCP SDK, and runs offline with a deterministic stand-in summariser.

With `DATABASE_URL` set, PostgreSQL is the system of record: clients (key digests, scopes, limits, a revoked flag), the audit log as an append-only, hash-chained table whose link from one row to the next is checked inside the database, incident tickets and ticket requests, and the audit verifier's per-client chain heads and usage counts. With `REDIS_URL` set, Redis holds the token buckets so that every server replica enforces one shared limit (an atomic Lua script), a short-TTL cache of client records that is dropped on revoke, and a dedupe key per ticket request in front of the Postgres unique constraint. Without either URL the server behaves as before: the clients file, a JSON Lines audit file and in-memory buckets, with no database needed.

With `KAFKA_ENABLED=true` the server also works through Kafka (kafkajs). Every audit entry is published as a `tool.called` event keyed by client id, with its hash-chain fields, and a separate verifier process (consumer group `mcp-audit-verifier`) checks each client's chain from the topic, counts usage and raises `audit.alert` events on tampering, gaps or bursts of denials. The write tool becomes asynchronous: a real ticket request is published as an `incident.requested` command, a ticket worker (group `mcp-ticket-worker`) creates the ticket idempotently with retries and a dead-letter topic, and the `get_ticket_request` tool reports the outcome. The Kafka paths are unit tested with an in-memory broker and were also run here against a local Apache Kafka 3.9.0 broker; Postgres 16 and Redis 7 were real local servers too. Docker, docker compose and Kubernetes were not run here.

A React web UI, MCP Admin (`frontend/`), shows the registered clients with their scopes and limits, the tool catalog with its JSON Schemas, a playground that calls a tool as a chosen client through the real `/mcp` endpoint, the audit log with a full hash-chain check, and the live rate-limit buckets. It reads a small read-only admin API (`/admin`, off unless `ADMIN_KEY_SHA256` is set); see [Web UI](#web-ui).

## Architecture

![Architecture: one tools/call from AI client to audited result](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    UI["MCP Admin UI<br/>React, served by nginx"] -->|"playground: POST /api/mcp<br/>with a client key"| AUTH
    UI -->|"GET /api/admin/*<br/>admin key"| ADM["Read-only admin API<br/>clients, tools, audit + verify,<br/>rate-limit levels"]
    ADM -.->|"reads"| PGC
    ADM -.->|"reads"| AUD
    ADM -.->|"bucket levels, no token taken"| RBUCK
    CL["AI client<br/>MCP SDK or desktop app"] -->|"POST /mcp<br/>Authorization: Bearer key"| AUTH{"Auth<br/>SHA-256 digest lookup"}
    AUTH -->|"no, wrong or revoked key"| E401["401, no MCP code runs"]
    AUTH -->|"principal"| SRV["Per-client MCP server<br/>stateless, any replica"]
    STDIO["stdio entrypoint<br/>MCP_API_KEY"] --> SRV
    AUTH <-->|"client record, TTL 60 s"| RCACHE[("Redis<br/>client cache")]
    AUTH <-->|"cache miss"| PGC[("Postgres clients<br/>or config/clients.json")]

    SRV -->|"tools/list"| LIST["only permitted tools"]
    SRV -->|"tools/call"| RL{"Rate limit<br/>client and tool buckets"}
    RL -->|"pass"| AZ{"Authorize<br/>scope + allowlist"}
    RL <-->|"Lua token bucket<br/>shared by replicas"| RBUCK[("Redis buckets<br/>or in-memory")]
    AZ -->|"pass"| VAL{"Validate input<br/>zod, strict"}
    VAL -->|"pass"| RUN["Run tool"]
    RUN --> OUT{"Output schema<br/>and size cap"}
    OUT --> RES["structuredContent<br/>or isError with a code"]

    RUN --> READ["search_runbooks<br/>get_service_status<br/>query_metrics"]
    RUN --> WRITE["create_incident_ticket<br/>dry_run defaults to true"]
    RUN --> SUM["summarize_incident"] --> LLM["LLM adapter<br/>stub, OpenAI or Anthropic"]
    WRITE -->|"no Kafka"| PGT[("Postgres incident_tickets<br/>or in-memory")]

    AZ -.->|"denied"| AUD[("Audit: Postgres audit_log<br/>or JSONL file<br/>prev_hash + hash")]
    RL -.->|"rate_limited"| AUD
    VAL -.->|"invalid"| AUD
    OUT -.->|"ok or error"| AUD
    AUD --> VER["npm run verify-audit<br/>file or --db"]
    SRV -.-> MET["/health, /livez, /metrics"]

    AUD -.->|"KAFKA_ENABLED: tool.called<br/>key = client id, buffered"| TC[["mcp.tool-calls"]]
    TC --> VERIF["Audit verifier<br/>group mcp-audit-verifier"]
    VERIF -->|"chain heads, usage"| PGV[("Postgres verifier state")]
    VERIF -->|"audit.alert"| ALERTS[["mcp.alerts"]]
    VERIF -.->|"unparseable"| DLQ1[["mcp.tool-calls.dlq"]]
    WRITE -->|"dry_run false, Kafka mode<br/>incident.requested, key = service"| CMD[["mcp.incident-commands"]]
    CMD --> WORKER["Ticket worker<br/>group mcp-ticket-worker"]
    WORKER <-->|"SET NX request id"| RDED[("Redis dedupe")]
    WORKER -->|"unique request_id"| PGW[("Postgres incident_tickets<br/>ticket_requests")]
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
| Rate limit | token bucket per client, optional bucket per (client, tool); a call to an unknown or hidden tool uses the client bucket only; in Redis when `REDIS_URL` is set | `rate_limited` with `retry_after_ms`; `rate_limiter_unavailable` only in the `closed` Redis failure mode | `rate_limited` |
| Scope and allowlist | `ToolGateway` | `tool_not_available` (same text for unknown tools) | `denied` |
| Input | the tool's zod schema (`.strict()`, enums, lengths, ranges) | `invalid_arguments` with up to 10 issues | `invalid` |
| Audit log writable (only for a tool that changes something) | the audit store answers, and the last write to it succeeded | `audit_unavailable`: the tool was not run | `error`, once it can be written again |
| Tool | the handler; known failures throw a `ToolError` with a reason code | `not_found`, `llm_output_invalid`, `llm_unavailable`, `internal_error` | `error` |
| Output | the tool's output schema and `MAX_OUTPUT_BYTES` | `output_invalid` or `output_too_large` | `error` |
| Audit write | the audit store (Postgres table or JSONL file) | `audit_unavailable`: the result is withheld because it could not be recorded | none (counted in `mcp_audit_write_failures_total`) |

Successful calls return `structuredContent` that matches the tool's declared `outputSchema`, plus the same JSON as text. Failures are MCP tool results with `isError: true` and a JSON body `{"error": "<code>", "message": "..."}`, so the model sees why the call failed and can react.

## Design decisions

* **One policy pipeline for every transport.** HTTP, stdio and the in-memory test transport all end in `ToolGateway.call`, which runs rate limiting, authorization, validation, the tool, output checks and the audit write in a fixed order. Each path through it writes exactly one audit entry and one metrics increment, so there is no transport that skips a check. Only `tools/call` goes through it: `tools/list`, the runbook resources and the prompt check the key and the scope, but they are not audited or rate limited, and a client's `allowedTools` does not narrow them (a client that may call only `get_service_status` and holds `runbooks:read` can still read every runbook).
* **Hidden means hidden.** `tools/list` is filtered per client, and calling a tool that exists but is out of scope returns the same `Tool not available: <name>` as calling a tool that does not exist. The audit log keeps the difference (`missing_scope` or `unknown_tool`), the client does not learn it. Such calls cost a token of the client bucket like any other; the entry of an unknown tool hides every argument that any tool marks sensitive.
* **Keys are stored as SHA-256 digests and compared in constant time.** The clients file and the `clients` table hold only the digest; anything that is not a 64 character hex digest is rejected (by startup for the file, by a check constraint for the table). With the file, a presented key is hashed and compared with `crypto.timingSafeEqual` against every registered digest without an early exit. With Postgres, the digest is the lookup key (a unique index), so no comparison against other clients' digests happens at all. Keys are 32 random bytes from `npm run hash-key`, so a fast hash is enough; this would not be acceptable for human passwords. Disabled clients get the same 401 as unknown keys.
* **Authentication happens before MCP.** The bearer check runs before the JSON body parser and before any MCP object exists, so an unauthenticated request costs one hash with the clients file. With Postgres it also costs a lookup of that hash, first in Redis when `REDIS_URL` is set and then in Postgres: unknown keys are not remembered and not limited, so put a limit on 401s at the proxy in front. Each authenticated POST gets a fresh stateless MCP server with the principal bound in a closure; there are no sessions to hijack or leak between clients.
* **Two levels of token buckets.** Every client has a bucket (`capacity`, `refillPerSecond`), and a client can have tighter buckets per tool, used here to keep the LLM-backed `summarize_incident` at 3 calls then one every 20 seconds for the ops client. A token is taken only when every applicable bucket has one, so a call refused by the tool bucket does not drain the client bucket. Rate limiting runs first, so malformed and refused calls also cost a token. Every answer is audited, `rate_limited` ones included, so the limit protects the tools and not the size of the log. A changed limit applies to the next call; the tokens left carry over. With Redis, both buckets of a call are checked and taken in one Lua script, so two replicas cannot both spend the last token.
* **The schemas are the contract.** Input schemas are zod objects with `.strict()`, enums, string lengths and numeric ranges; the JSON Schema shown in `tools/list` is generated from the same zod object at startup, so what the client sees cannot drift from what is enforced. Outputs are validated against each tool's output schema and capped at `MAX_OUTPUT_BYTES` (32 KB by default); `query_metrics` also caps a series at 120 points, counting the points at both ends of the window.
* **The write tool is safe by default.** `create_incident_ticket` has `dry_run: true` as its default, is annotated `readOnlyHint: false`, does not echo the reporter's email in its result, and its `reporter_email` argument is marked sensitive so the audit log stores `[REDACTED]` (also for another spelling such as `reporterEmail`). It runs only while the audit log can be written, so an outage of the log cannot leave unrecorded tickets behind. Keys that look like credentials (`password`, `token`, `api_key`, and so on) are redacted in every tool.
* **Model output is treated as untrusted.** `summarize_incident` puts the incident events between `<events>` markers, tells the model they are data, and parses the reply as JSON validated by a strict zod schema (impact, timeline, suspected cause, 1 to 6 next steps). Invalid output becomes `llm_output_invalid`, a failed call becomes `llm_unavailable`; nothing unvalidated reaches the client. Results say which provider and model produced them and whether it was the stand-in.
* **Offline by default, real models when keys are set.** With no key the summariser is a deterministic stand-in (`stub-summariser`, not a model) that applies fixed rules to the same prompt. `OPENAI_API_KEY` or `ANTHROPIC_API_KEY` switch to Chat Completions or the Messages API over plain `fetch`. The Anthropic adapter sends no sampling parameters, asks for server-side refusal fallback (`fallbacks: "default"` with the `server-side-fallback-2026-07-01` beta header), and treats a final `stop_reason: "refusal"` as an error.
* **A hash chain, with its limits stated.** Each audit line stores `prev_hash` and `hash = SHA-256(canonical JSON of the entry)`. Editing, deleting or reordering a line, or inserting one between others, is detected by `npm run verify-audit`. Three things a chain alone cannot catch. Truncating the tail, and recomputing every later hash after a change, are caught by recording the head hash somewhere else, which is why `/health` reports it; a running server also compares the file with the last entry it knows, so "Verify the whole chain" finds both until it is restarted. The third is an invented entry added at the end: the hash has no secret in it, so whoever can write the file can add one that fits, a running server takes it for the entry of another process and continues after it, and a recorded head does not show it either. What protects against that is who may write: the file is created readable and writable by its owner only (0600), and in Postgres only a role that may insert into `audit_log` could do it. Appends are synchronous so concurrent calls are chained in one order, and a restart continues the existing chain. In Postgres the same chain is enforced by the database as well: triggers refuse UPDATE, DELETE and TRUNCATE on `audit_log` and refuse an insert whose `prev_hash` is not the previous row's hash, and `verify-audit --db` recomputes every hash, so an edit made by someone who switched the triggers off is still found. It reads the rows and the head in one snapshot, so it can run while the servers go on writing. The tool name is the one text a caller chooses freely in its own column; characters that Postgres text cannot hold (NUL, half a surrogate pair) become U+FFFD before the entry is hashed. An earlier version hashed such a name as sent, and the check recognises those rows by their hash when one half of a pair was lost and the name holds at most three U+FFFD; any other such row reads as changed.
* **Several processes can share one audit file, and a crash does not break it.** The HTTP server and desktop clients over stdio may write the same file: an append takes a lock on `<file>.lock` and first reads what the others added. The lock lies next to the real file, so a process that opens it through a symlink takes the same one. A container must mount the directory and not the single file, or its lock is a file of its own. The lock is an operating system file lock (taken through `node:sqlite`, an empty database that is never written), so a killed process does not leave it behind. It works between processes and containers on one machine, not over a network file system: replicas on several machines use Postgres. A process of an earlier version does not take the lock, so stop those before starting this one on the same file. A write that fails half way, on a full disk for example, is taken back, and that call is answered with `audit_unavailable`. If a crash leaves half a line, `verify-audit` says so in a note and does not call it tampering, because it never was an entry; the next start moves it to `<file>.torn-<time>` and goes on. It first looks twice, 0.1 s apart: a last line that still grows belongs to a process that does not take the lock, so nothing is cut and the call is refused if that goes on. Lines are not forced to the disk one by one, so a power cut can lose the last ones, which looks like a truncated tail.
* **Replicas share Postgres and Redis, and the offline default stays.** Several server replicas can run behind one Service: they authenticate from one `clients` table, append to one audit chain, and draw from one set of token buckets in Redis. Each backend sits behind a small interface (`Authenticator`, `AuditStore`, `RateLimit`, `TicketSink`, `VerifierStateStore`), and `src/platform.ts` picks the Postgres and Redis versions only when `DATABASE_URL` or `REDIS_URL` is set. Without them nothing changes: the clients file, the JSONL audit file and in-memory buckets, which is what the offline tests and the Quick start use.
* **One audit chain across replicas, with a gapless sequence.** An append locks the single row of `audit_chain_head` (`SELECT ... FOR UPDATE`), reads the client's last entry for the per-client chain, inserts the row and moves the head in one transaction. A Postgres `SEQUENCE` was not used for `seq` because a rolled-back insert would leave a gap that the verifier would report as tampering. The cost is that appends are serialised on one row; in a local run the integration test that makes 40 concurrent appends from two pools, then verifies the table, took 156 ms in total, which is ample for this server's call rate, but it is the first thing to change (one chain per replica, anchored together) if it ever is not.
* **Redis is a fast path, never the only record.** Rate limit buckets are the only state that lives only in Redis, and losing them only resets limits. The client cache is a copy of a Postgres row with a 60 second TTL, replaced by a marker on revoke. The ticket dedupe key is a shortcut in front of the unique constraint on `incident_tickets.request_id`, which is what actually guarantees one ticket per request. See [Data stores](#data-stores) for what happens when Redis is down.
* **Kafka carries the audit stream and the ticket commands, and the audit store stays the source of truth.** A tool call never waits for Kafka: its event goes into a bounded buffer that a background sender drains, and drops or send errors are counted on `/metrics`. Each event carries the audit line unchanged plus the client's own chain position (`client_seq`, `client_prev_hash`), so a consumer can verify one client from one partition. The ticket command is different: it is the request itself, so the tool waits for the broker to acknowledge it (acks=all) and says `queue_unavailable` if it does not. Details in [Kafka design](#kafka-design).
* **Consumers are written for redelivery.** Offsets are committed only after a message is fully handled, so every handler is idempotent: the verifier skips an event whose `client_seq` it has already seen, the ticket worker looks up the request id (Redis, then Postgres) and the insert itself is `ON CONFLICT (request_id) DO NOTHING`, and the status read model only moves a request forward. Unusable messages go to a dead-letter topic with their origin and error in headers, so one bad record does not stop a partition.

## Data stores

Both stores are optional and independent: `DATABASE_URL` alone moves clients, the audit log, tickets and verifier state to Postgres; `REDIS_URL` alone moves rate limiting to Redis (client caching and ticket dedupe need Postgres behind them, so they are used only with both). Unset, the server uses the clients file, the JSONL audit file and in-memory structures, as in the Quick start.

### PostgreSQL

Postgres holds everything that must survive a restart and be the same for every replica. The schema is created by four plain-SQL migrations in `migrations/`, run with node-pg-migrate (`npm run db:migrate`, or on server start unless `DB_MIGRATE_ON_START=false`; the Kubernetes manifests run them in an init container instead). `DATABASE_SCHEMA` selects the schema, which is how each test run isolates itself.

| Table | Written by | Contents and constraints |
|-------|-----------|--------------------------|
| `clients` | `npm run db:seed-clients` (from `config/clients.json`), `npm run clients -- revoke` | `id` (primary key), `key_sha256` (`char(64)`, unique, checked to be lower-case hex), `scopes` (`text[]`, checked against the five known scopes), `allowed_tools`, `rate_capacity` and `rate_refill_per_sec` (both or neither), `tool_rate_limits` (`jsonb` object), `revoked` and `revoked_at` (checked to agree). A re-seed updates scopes and limits but never clears `revoked`. |
| `audit_log` | every server replica, one row per tool call | `seq` (`bigint` primary key, gapless), `ts`, `client_id`, `transport`, `tool`, `args` (`json`, not `jsonb`, so the stored text is byte for byte what was hashed), `outcome` (checked), `reason`, `latency_ms`, `prev_hash`, `hash` (unique), `client_seq` and `client_prev_hash` (the per-client chain the Kafka verifier checks; unique per client). |
| `audit_chain_head` | the same transaction as each append | one row (`id boolean primary key check (id)`) with the current `seq` and `hash`; appends lock it with `FOR UPDATE`, and `verify-audit --db` checks that it matches the last row. |
| `incident_tickets` | `create_incident_ticket` (no Kafka), the ticket worker (Kafka mode) | `id` (`INC-` and a number from a sequence starting at 3001), `request_id` (unique constraint `incident_tickets_request_id_unique`), `service`, `severity` (checked), `title` (5 to 120 characters), `description` (up to 2000), `created_by`, `created_at`. |
| `ticket_requests` | the ticket worker, and `create_incident_ticket` without Kafka | `request_id` (primary key), `status` (`created` or `failed`), the requested fields, `ticket_id` (foreign key; required when created), `attempts`, `error`. A `failed` row never overwrites a `created` one. `get_ticket_request` reads it for requests that are no longer in the server's memory. |
| `verifier_client_state` | the audit verifier | per consumer group and client: the last verified `client_seq`, its `hash` and the global `entry_seq`. Updated only forward, in the same step as the usage count. |
| `verifier_usage` | the audit verifier | calls per consumer group, client and outcome. |

Indexes beyond the primary and unique keys: a BRIN index on `audit_log(ts)` (rows arrive in time order, so a few pages of BRIN summaries cover time-range queries on a table that only grows), a partial index on `audit_log(outcome, ts)` for rows that are not `ok` (denials and errors are the rows people search for), `incident_tickets(service, created_at desc)` and `ticket_requests(requested_by, requested_at desc)`.

The audit table is append-only in the database, not only in the code. Two triggers raise an error for `UPDATE`, `DELETE` and `TRUNCATE`, and a `BEFORE INSERT` trigger rejects a row whose `seq` is not the next number or whose `prev_hash` is not the previous row's `hash`. A role that owns the table can still switch the triggers off, so `verify-audit --db` recomputes every hash and both chains from the rows, like the file check does. In production the server would connect as a role with only `INSERT` and `SELECT` on `audit_log`; the local setup uses one role for everything.

### Redis

| Key (after `REDIS_KEY_PREFIX`, default `mcp:`) | Type | TTL | Purpose |
|-----------------------------------------------|------|-----|---------|
| `rl:{<client>}:client` and `rl:{<client>}:tool:<tool>` | hash (`tokens`, `ts`) | time for an empty bucket to refill, plus 1 s, reset on every check | token buckets shared by all replicas. One Lua script reads the clock with `TIME`, refills, and takes a token from every bucket of the call only if all have one. The `{client}` hash tag keeps a call's buckets in one Redis Cluster slot. The script is called with `EVALSHA` and loaded with `EVAL` when Redis answers `NOSCRIPT`. |
| `client:<sha256 of key>` | string (JSON) | `CLIENT_CACHE_TTL_SECONDS`, 60 s | the authenticated client record, so a request does not need a Postgres query. Only active clients are cached, and only where nothing is stored (`SET NX`). `clients -- revoke` and `db:seed-clients` replace the entry by the text `changed` for 60 s, so a request that read the old row just before cannot put it back. Only commands of Redis 6.0 are used, the version Azure Cache for Redis has. A cached record is checked against the schema and its digest before use. |
| `ticket-req:<request id>` | string | `TICKET_DEDUPE_TTL_SECONDS`, 7 days | the ticket worker's dedupe set: written with `SET NX EX` after a ticket is created; a command whose id is already there is answered from the existing ticket without touching the tracker's insert path. |

Every key has a TTL, so the compose file runs Redis with no persistence and `maxmemory-policy volatile-ttl`.

### When a store is down

* **Redis down, rate limiting.** The behaviour is chosen with `RATE_LIMIT_REDIS_FAILURE`. The default, `local`, falls back to each replica's own in-memory buckets with the same limits: limits stay in force, but with N replicas a client can get up to N times its limit until Redis is back. `open` lets calls through without a limit; `closed` refuses every call with `rate_limiter_unavailable` (audited as `rate_limited`, reason `limiter_unavailable`). `local` is the default because the limits protect the tools and the LLM budget from one noisy client, and a short period of per-replica limits does that well enough, while refusing every call would turn a cache outage into a full outage. A deployment whose limit is a hard quota should set `closed`. Each fallback decision is counted in `mcp_rate_limit_redis_failures_total{fallback}`; Redis commands time out after `REDIS_COMMAND_TIMEOUT_MS` (250) so a hung Redis does not hold calls.
* **Redis down, client cache and dedupe.** Authentication goes straight to Postgres and the dedupe check falls through to the Postgres unique constraint. Nothing is refused.
* **Postgres down.** `/mcp` answers 503 (`Client registry unavailable; retry later`) when a key is not in the Redis cache; a call whose audit row cannot be written gets `audit_unavailable` and its result is withheld, because an unaudited result is not allowed. `create_incident_ticket` is not run at all then: the server first checks that the audit store answers, and after a write that failed it refuses the tool until one has succeeded, so retries during an outage create no tickets. One case remains: the store fails between that check and the write. The ticket may exist then, and the answer says so (`may_have_taken_effect: true`, with the `ticket_id` or, in Kafka mode, the `request_id` to look up with `get_ticket_request`). Statements are limited to 10 s, and a transaction left open by a replica that vanished is ended after 15 s, so it cannot keep the audit head locked. `/health` answers 503; the reason is in the server's log, because anyone can read `/health`. Kafka consumers do not commit, so their messages are processed again when Postgres is back; the ticket worker does not count an outage as a failed attempt and dead-letters nothing because of it.

### Walkthrough: two replicas on Postgres and Redis

All output below is from one local run against PostgreSQL 16 and Redis 7 on localhost, in a throwaway schema and key prefix that were dropped afterwards. Hashes, TTLs and `retry_after_ms` differ on every run.

```bash
export DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/mcp_server
export REDIS_URL=redis://localhost:6379/6 REDIS_KEY_PREFIX=mcp:readme: DATABASE_SCHEMA=readme

npm run --silent db:migrate
# applied: 1765900000001_clients, 1765900000002_audit-log, 1765900000003_tickets, 1765900000004_verifier-state
npm run --silent db:seed-clients
# seeded 3 clients from config/clients.json: 3 inserted, 0 updated
npm run --silent clients -- list
# assistant-readonly     active   runbooks:read,status:read,metrics:read
# ops-assistant          active   runbooks:read,status:read,metrics:read,incidents:read,incidents:write
# retired-bot            revoked  status:read

npm run build
PORT=3000 npm start &
PORT=3010 npm start &
# mcp-tool-server listening on http://127.0.0.1:3000/mcp (clients=postgres, llm=stub, audit=postgres, rate_limit=redis)
# mcp-tool-server listening on http://127.0.0.1:3010/mcp (clients=postgres, llm=stub, audit=postgres, rate_limit=redis)

curl -s localhost:3000/health
# {"status":"ok",...,"clients":3,"audit":{"entries":0,"head_hash":"0000...0000"},
#  "stores":{"clients":"postgres","audit":"postgres","rate_limit":"redis","postgres":"ok","redis":"ready"}}
```

`ops-assistant` may call `summarize_incident` 3 times in a burst. Two calls on the first replica and two on the second: the second replica refuses the fourth, because both use one bucket.

```bash
MCP_URL=http://127.0.0.1:3000/mcp MCP_API_KEY=$OPS_KEY npm run --silent example -- summarize_incident '{"incident_id":"INC-2042"}' 2
# [1] ok (922 bytes)
# [2] ok (922 bytes)
MCP_URL=http://127.0.0.1:3010/mcp MCP_API_KEY=$OPS_KEY npm run --silent example -- summarize_incident '{"incident_id":"INC-2042"}' 2
# [1] ok (922 bytes)
# [2] ERROR {"error":"rate_limited","message":"Rate limit exceeded for tool summarize_incident; retry in 18809 ms","retry_after_ms":18809,"limit":{"scope":"tool","capacity":3,"refill_per_sec":0.05}}
```

After one `get_service_status` call by the read-only client on the second replica and one real ticket on the first, both replicas' calls are in one chain:

```
 seq |     client_id      |          tool          |   outcome    |   reason    |     hash
-----+--------------------+------------------------+--------------+-------------+--------------
   1 | ops-assistant      | summarize_incident     | ok           |             | aaea4607e0f9
   2 | ops-assistant      | summarize_incident     | ok           |             | 239c6c0228f5
   3 | ops-assistant      | summarize_incident     | ok           |             | b6e6a6be7b65
   4 | ops-assistant      | summarize_incident     | rate_limited | tool_bucket | 2cebe6bf3a31
   5 | assistant-readonly | get_service_status     | ok           |             | fc1c00e7f707
   6 | ops-assistant      | create_incident_ticket | ok           |             | 79226e79db2b
```

The ticket row is `INC-3001` with its `request_id`, and the stored arguments have the email redacted: `{"service":"billing-worker","severity":"sev3","title":"Invoice queue backlog","reporter_email":"[REDACTED]","dry_run":false}`.

```bash
npm run --silent verify-audit -- --db
# OK: 6 entries, chain intact, head 79226e79db2b4c8c58828869ea037626e2e27930c2427ca51de00e476af5f412

psql "$DATABASE_URL" -c "SET search_path=readme; UPDATE audit_log SET outcome='ok' WHERE seq=4"
# ERROR:  audit_log is append-only: UPDATE is not allowed
psql "$DATABASE_URL" -c "SET search_path=readme; DELETE FROM audit_log WHERE seq=5"
# ERROR:  audit_log is append-only: DELETE is not allowed
# an INSERT with seq 7 and an all-zero prev_hash:
# ERROR:  audit_log: entry 7 does not link to entry 6

# the table owner switches the trigger off, rewrites the rate-limited call as ok, and switches it on again
npm run --silent verify-audit -- --db; echo "exit $?"
# TAMPERED: seq 4: hash does not match the entry contents (3 entries verified before it)
# exit 1
```

Redis held these keys right after the calls (`redis-cli -n 6 --scan --pattern 'mcp:readme:*'` with `PTTL`): two `client:<digest>` strings with about 50 s left, and the hashes `rl:{assistant-readonly}:client`, `rl:{ops-assistant}:client` and `rl:{ops-assistant}:tool:summarize_incident`, the last with about 51 s left (three tokens to refill at 0.05 per second). Revoking a client drops its cached record, so both replicas refuse it on the next request:

```bash
npm run --silent clients -- revoke assistant-readonly
# revoked assistant-readonly
# dropped 1 cached record(s)
# POST /mcp with the read-only key: 401 from port 3000, 401 from port 3010
npm run --silent clients -- revoke no-such-client; echo "exit $?"
# no client no-such-client
# exit 1
```

The client cache counters on the first replica at that point were `mcp_client_cache_total{result="hit"} 10` and `{result="miss"} 2`.

Two more instances pointed at a Redis port with nothing listening (`REDIS_URL=redis://127.0.0.1:6399/6`), one with the default failure mode and one with `RATE_LIMIT_REDIS_FAILURE=closed`:

```
redis: connect ECONNREFUSED 127.0.0.1:6399; falling back until it is reachable again
redis: not reachable at start; rate limits use the "local" fallback until it is
```

The first answered `get_service_status` as usual and reported `"redis":"reconnecting"` in `/health`; the second answered `{"error":"rate_limiter_unavailable","message":"The shared rate limiter is unavailable and this server refuses calls without it; retry later","retry_after_ms":1000}`, counted `mcp_rate_limit_redis_failures_total{fallback="closed"} 1`, and audited the call as `rate_limited` with reason `limiter_unavailable`.

## Kafka design

Kafka is used only when `KAFKA_ENABLED=true`. The client is kafkajs 2.2.4, loaded lazily so the default path never imports it, behind a small interface (`src/kafka/types.ts`) that the unit tests implement with an in-memory broker. The Kafka paths are unit tested with that in-memory broker and with fake kafkajs objects, and the broker integration tests (`npm run test:kafka`) and the combined platform test (`npm run test:platform`) were run here against a local single-node Apache Kafka 3.9.0 broker; both pass (see [Tests](#tests)). Those tests create their own topics and consumer groups with a random suffix and delete the topics afterwards.

### Topics, keys and ordering

| Topic | Key | Written by | Read by | Message (schema) |
|-------|-----|------------|---------|------------------|
| `mcp.tool-calls` | client id | MCP server, background buffer | `mcp-audit-verifier` | `tool.called` (`schemas/tool-called.v1.json`) |
| `mcp.alerts` | client id | verifier | downstream alerting (none here) | `audit.alert` (`schemas/audit-alert.v1.json`) |
| `mcp.tool-calls.dlq` | original key | verifier | operators | the original record plus `dlq-*` headers |
| `mcp.incident-commands` | service name | MCP server, awaited | `mcp-ticket-worker`; each server's status group | `incident.requested` (`schemas/incident-requested.v1.json`) |
| `mcp.incident-events` | service name | ticket worker | each server's status group | `incident.created`, `incident.failed` |
| `mcp.incident-commands.dlq` | original key | ticket worker | operators | the original record plus `dlq-*` headers |

`docker-compose.yml` creates each topic with 3 partitions. Keying by client id puts all of one client's events in one partition, which is what lets the verifier check a client's chain without coordinating across partitions. One server publishes them in order; several replicas each publish their own, so events can arrive slightly out of order, and the verifier waits for the missing ones (see below); the cost is that one very busy client is one hot partition. Keying commands and outcomes by service name means one worker handles a service's tickets in order. The producer uses kafkajs' Java-compatible murmur2 partitioner, `idempotent: true` (the broker drops a retried batch it already has, by producer id and sequence number, so a retry neither duplicates nor reorders within a producer session), `acks: -1` (all in-sync replicas) and one request in flight.

### Delivery semantics

* **`tool.called`: at least once while the server runs, bounded.** An event leaves the buffer only after the broker acknowledged it; a failed send is retried with backoff (200 ms doubling to 10 s). When the buffer is full (`KAFKA_BUFFER_MAX`) new events are dropped and counted, and on shutdown the buffer gets 5 seconds to flush. A dropped event shows up downstream as a `chain_gap` alert, and the JSONL file still has it. A duplicate (a resend after an unknown outcome) is recognised by `client_seq` and hash and skipped.
* **Events out of order: held, then reported.** An event that is ahead of its client's chain is held for up to `VERIFIER_REORDER_WAIT_SECONDS` (30). When the missing ones arrive, all of them are checked in order; when the wait ends, the verifier raises `chain_gap` and goes on. The offset committed is the one of the oldest held event, so a verifier that stops loses none of them, and `mcp_verifier_events_held` counts them. An event that arrives after its gap was reported is checked against its neighbours and counted as `late`. The newest 1,000 positions per client are remembered in memory, so a different entry at a position already seen raises `chain_broken`; after a restart only the chain head is known, and an old event that is internally valid passes as a duplicate. With Postgres the verifier reads a client's head again before it reports anything, because another verifier of the group may have moved it on (a rolling deploy, more than one replica).
* **Consumers: at least once with idempotent handlers.** `autoCommit` is off; the offset after a message is committed only when its handler returned. If the handler throws, nothing is committed and kafkajs restarts the consumer from the committed offset, so the message is processed again. The verifier writes its alerts before committing (an alert that cannot be written means the event is checked again) and alert ids are deterministic (`kind:client:client_seq`) so a downstream consumer can de-duplicate. The ticket worker looks the request id up before creating a ticket (the Redis dedupe key first, then the tracker: the `ticket_requests` and `incident_tickets` tables with `DATABASE_URL`, its JSONL tracker file without), and with Postgres the insert is `ON CONFLICT (request_id) DO NOTHING` under a unique constraint. A command that failed and is sent again after a repair creates the ticket, and `get_ticket_request` then says `created`. A command redelivered after a crash, or produced twice, republishes the existing ticket's `incident.created` instead of opening a second ticket; the platform integration test produces the same command twice against the local broker and finds one ticket row.
* **`incident.requested`: acknowledged or refused.** `create_incident_ticket` with `dry_run: false` waits up to `KAFKA_COMMAND_TIMEOUT_MS` for acks=all. If the broker does not answer it returns `queue_unavailable` with the `request_id`; the send may still complete later, so the message tells the client to check `get_ticket_request` before retrying.

### Retries, dead letters and poison messages

The ticket worker retries a failing tracker in process with exponential backoff (`TICKET_WORKER_BACKOFF_MS` 200: waits of 200, 400 and 800 ms over 4 attempts by default). After the last attempt it copies the original record (key, value and headers unchanged) to `mcp.incident-commands.dlq`, publishes `incident.failed` so the requester sees the failure, and commits. While the ticket database is down the worker does not count attempts and dead-letters nothing: the command stays uncommitted and comes back. A command that the ticket table can never hold is dead-lettered like any other failure, also when its failure cannot be stored either. A message that can never be processed (empty value, invalid JSON, an unknown schema version, a schema violation, a `tool.called` whose key is not its client id, or one with values the verifier's state table refuses) goes to the dead-letter topic at once with `dlq-attempts: 1`. Dead-letter headers: `dlq-original-topic`, `dlq-original-partition`, `dlq-original-offset`, `dlq-consumer-group`, `dlq-reason`, `dlq-error`, `dlq-attempts`, `dlq-failed-at`. If the dead-letter write itself fails, the handler throws and the message is retried rather than lost.

### Schemas and evolution

The zod schemas in `src/events/schemas.ts` are the source of truth. Producers validate before sending and consumers validate after reading; `npm run schemas` writes them as JSON Schema files under `schemas/` (the contract for consumers in other languages), and a test fails when the files drift from the code. The major version travels in the `schema-version` header and the `schema_version` field; version 1 consumers send other versions to the dead-letter topic. Within a version only optional fields are added and readers ignore fields they do not know, except inside the audit entry, which is kept whole because the hash covers every field. A breaking change becomes version 2, and consumers accept both until producers have moved. Every message also carries `content-type`, `event-type`, `producer`, `client-id` and `request-id` headers; for the ticket flow the request id is the ticket request id, so one id follows a request through command, outcome and dead-letter records.

### Metrics, lag and health

| Process | Series |
|---------|--------|
| MCP server (`/metrics`) | `mcp_kafka_events_published_total{topic}`, `mcp_kafka_events_dropped_total{reason=buffer_full,invalid,shutdown}`, `mcp_kafka_publish_errors_total{topic,kind=error,stalled}`, `mcp_kafka_buffer_depth`, `mcp_kafka_producer_connected`, `mcp_ticket_requests_total{result}`, and the consumer series below for its status group |
| Verifier (`:3001/metrics`) | `mcp_verifier_events_total{result=verified,anchored,late,duplicate,alerted,dead_lettered}`, `mcp_verifier_events_held`, `mcp_verifier_alerts_total{kind}`, `mcp_verifier_client_calls_total{client,outcome}` |
| Ticket worker (`:3002/metrics`) | `mcp_ticket_worker_commands_total{result=created,duplicate,failed,dead_lettered}`, `mcp_ticket_worker_dedupe_total{source=redis,tracker}` (which check recognised a duplicate), `mcp_ticket_worker_tickets` |
| Every consumer | `mcp_kafka_consumer_lag{group,topic,partition}` (from kafkajs' end-of-batch events), `mcp_kafka_consumer_messages_total`, `mcp_kafka_consumer_failures_total` |

In Kafka mode the server's `/health` adds a `kafka` block: `producer_connected`, `buffer_depth`, `status_consumer_running` and request counts by status.

kafkajs restarts a consumer by itself after an error it can retry. After any other, a rejected password for example, it only reports that it stopped: the verifier and the ticket worker then exit with code 1, so that Kubernetes or compose starts them again, and the server replaces its status consumer and shows `status_consumer_running: false` meanwhile.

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
#   "message": "The incident queue did not accept request req-89227fbd-efb4-43fa-bc1a-6a731fe4d901 (incident command send timed out after 5000 ms). It may still arrive; check get_ticket_request before retrying.",
#   "request_id": "req-89227fbd-efb4-43fa-bc1a-6a731fe4d901"
# }
curl -s localhost:3000/health
# {..., "audit":{"entries":2,...},"kafka":{"enabled":true,"producer_connected":false,"buffer_depth":2,
#  "status_consumer_running":false,"ticket_requests":{"publish_failed":1,"queued":0,"created":0,"failed":0}}}
sleep 15; curl -s localhost:3000/metrics | grep -E '^mcp_kafka_(publish|buffer|producer)'
# mcp_kafka_publish_errors_total{kind="error",topic="mcp.tool-calls"} 2
# mcp_kafka_publish_errors_total{kind="stalled",topic="mcp.tool-calls"} 1
# mcp_kafka_buffer_depth 2
# mcp_kafka_producer_connected 0
```

On SIGTERM the server stopped 5055 ms later, after logging `kafka publisher: 2 events not sent before shutdown`: the 5 second flush limit, with both events counted as `dropped{reason="shutdown"}`. Both events are still in the audit file.

## Quick start

Requires Node.js 22.13 or newer. Dependencies are listed in `package.json`.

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

For the web UI's read-only admin API, start the server with `ADMIN_KEY_SHA256` set. The demo admin key below matches the digest used in the compose file and the local Kubernetes overlay; like the client keys it is for local use only.

```bash
export ADMIN_KEY=mcp_L3hbUW93gMvsY_HAm689_r__JJ5XJfSZVetYW5KtQeg
ADMIN_KEY_SHA256=7892fc4e6baace579aeec8ac5460aa70633ccdaf938f24e46c77e112f90302c8 npm start
cd frontend && npm ci && npm run dev     # the UI on http://localhost:5173, see Web UI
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

The series is seeded per service, metric and minute and anchored at 2026-12-01 12:00 UTC, so it is the same on every run and a minute has the same value in every window. The default 60 minute window at 5 minute steps returns 13 points; for `route-planner` it contains the latency spike of incident INC-2041 (points from 11:20 to 11:40 are between 1709.55 and 2139.65 ms, the rest between 151.58 and 202.14 ms):

```json
"stats": { "min": 151.58, "max": 2139.65, "mean": 863.12, "p95": 2139.65, "last": 186.2, "change_pct": 1.6 }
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
#   "issues": [ { "path": "step_minutes", "message": "window_minutes / step_minutes must be below 120 (at most 120 points)" } ]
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

Without `DATABASE_URL` the ticket store is in memory and numbering starts at INC-3001 after each restart; with it, tickets go to `incident_tickets` and the numbers come from a sequence.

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

Desktop clients that launch MCP servers as a child process can use the stdio entrypoint. It reads the client key from `MCP_API_KEY` and applies the same scopes, rate limits and audit log; a missing or wrong key exits with code 1 before serving anything. With Postgres the key is looked up again for every request, so revoking a client also ends a session that is already open. When the client closes the connection or sends SIGTERM, the process answers what is in progress, sends its buffered Kafka events and exits. A generic configuration (the file name and top-level key depend on the client):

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

Several desktop clients and the HTTP server can use the same `AUDIT_LOG_FILE` on one machine: their entries form one chain.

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

Then add an entry with `id`, `keySha256`, `scopes` and optionally `allowedTools`, `rateLimit`, `toolRateLimits` and `disabled`, and restart. `npm run hash-key -- -` reads an existing key from stdin instead. With `DATABASE_URL` set, run `npm run db:seed-clients` after editing the file instead of restarting: it inserts or updates the rows and, with `REDIS_URL` set, drops the seeded clients' cached records, so the change applies to the next request. Revoke with `npm run clients -- revoke <id>`: the next request with that key is refused. If the command cannot reach Redis it says so, and a cached record can then live for up to `CLIENT_CACHE_TTL_SECONDS`.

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

## Web UI

`frontend/` is MCP Admin, a React app for the people who operate this server. It talks only to the server's HTTP API through `/api` on its own origin: in development the Vite dev server forwards `/api/*` to the server, and in the container nginx does. Everything it shows comes from the API, and when the API does not answer it says so instead of showing anything.

Stack: React 19, TypeScript (strict), Vite 8, React Router 8, TanStack Query 5, Tailwind CSS 4. ESLint (typescript-eslint strict type-checked, react-hooks) and Prettier; Vitest with Testing Library and jsdom for the tests, with `fetch` mocked.

Two kinds of key are entered on the Keys page and kept in the browser tab's `sessionStorage` only (never in the build, a URL or `localStorage`): the admin key, which reads `/admin` and cannot call tools, and any number of client API keys, which the playground uses to call tools exactly as an AI assistant would.

| Screen | What it shows | API |
|--------|---------------|-----|
| Overview | server name and version, client count, audit chain length and head hash, the summariser ("stand-in" when it is the rule-based `stub-summariser`), the stores, the Kafka block, and the latest audited calls with outcome counts | `GET /health`, `GET /admin/audit` |
| Clients | every client: active or revoked, scopes, tool allowlist, its rate limit (or the server default), per-tool limits, and the tools it can see and call. Key digests are never returned | `GET /admin/clients` |
| Tool catalog | every tool with title, description, scope, annotations (read only, writes, calls a model), the fields redacted in the audit log, the clients allowed to call it, an argument table with constraints, and the input and output JSON Schemas | `GET /admin/tools` |
| Playground | choose a stored client key; the tool list comes from that key's own `tools/list`, so out-of-scope tools are hidden. Arguments are prefilled from the input schema with synthetic values. Calls go to `POST /mcp` as JSON-RPC `tools/call` with that key, optionally several times in a row, and show the HTTP status, response headers, `structuredContent`, or the error code with `retry_after_ms` and the refusing bucket; with the admin key, also the audit entries of this run (this client, this tool, written after it started; with redacted arguments) and the client's bucket levels after the call. If the connection breaks during a repeated run, the answers received so far stay and the page says which call got none | `POST /mcp`, `GET /admin/audit`, `GET /admin/rate-limits` |
| Audit log | the newest 25 to 500 entries, filtered by client, tool and outcome, each with its stored arguments and hashes; an entry whose `prev_hash` does not match the entry below it is marked. "Verify the whole chain" recomputes every hash from the genesis value on the server and reports the first entry that does not fit | `GET /admin/audit`, `GET /admin/audit/verify` |
| Rate limits | one meter per bucket (client and per tool) with tokens left, capacity and refill rate, refreshed every 2 s | `GET /admin/rate-limits` |
| Keys | the admin key and client keys for this tab, shown masked | none |

The server sends no rate-limit headers: a refused call is an MCP tool result with `isError` and a body that carries `retry_after_ms` and the bucket (see [Rate limit hit](#rate-limit-hit)). The playground shows the response headers as they are, and shows the limit from that body and from `/admin/rate-limits`.

The read-only admin API was added to the server for the UI (`src/admin.ts`, tests in `test/admin.test.ts` and in the Postgres and Redis integration files); see [HTTP endpoints](#http-endpoints). It needs `Authorization: Bearer <admin key>`, compared in constant time with `ADMIN_KEY_SHA256` like client keys; it has no write routes, answers `Cache-Control: no-store`, and is not mounted at all when `ADMIN_KEY_SHA256` is unset. Reading bucket levels takes no token (a read-only Lua script in Redis).

```bash
# the server on :3000 with the admin API (see Quick start for the demo key)
ADMIN_KEY_SHA256=7892fc4e6baace579aeec8ac5460aa70633ccdaf938f24e46c77e112f90302c8 npm run dev
# the UI on :5173, forwarding /api to http://127.0.0.1:3000 (API_PROXY_TARGET changes it)
cd frontend
npm ci
npm run dev
npm run lint && npm run format:check && npm run typecheck && npm test && npm run build
```

`npm test` in `frontend/` runs 41 tests in 14 files (an earlier local run: `Test Files 12 passed (12)`, `Tests 33 passed (33)`): the HTTP and MCP clients (headers, JSON-RPC body, 401, error results), the key store (sessionStorage only), the schema helpers, the header, and every page, including the admin key's 401 and 404 messages, a broken chain link, an intact and a broken full verification, a burst in the playground that ends in `rate_limited`, a run while other clients are active, a run that loses the connection, a refused client key and a hidden tool. With the server and the Vite dev server running locally, `/health`, `/admin/tools` and four `summarize_incident` calls as `ops-assistant` were also sent through the dev proxy: three passed and the fourth was refused with `rate_limited` by the tool bucket of 3.

In Docker Compose the `ui` service builds `frontend/Dockerfile` (a Node 22 build stage, then `nginxinc/nginx-unprivileged:1.27-alpine` as uid 101 on port 8080 with a `HEALTHCHECK` on `/healthz`) and serves the app on http://localhost:8080. nginx serves the build with a fallback to `index.html` for client-side routes, long caching for hashed assets, gzip, and security headers (a Content-Security-Policy that allows only the page's own origin, `X-Frame-Options: DENY`, `nosniff`, `no-referrer`), and proxies `/api/admin/`, `/api/mcp` and `/api/health` to `API_UPSTREAM` (default `mcp-server:3000`). Anything else under `/api/` is 404, `/api/metrics` included: the metrics name the clients and need no key. The proxied requests carry `Host: mcp-server`, which is why `mcp-server` is in `ALLOWED_HOSTS` in the compose file and the ConfigMap.

There are no screenshots: no browser was available to take them here.

## Run on Docker and Kubernetes

None of this section was run here: there was no Docker daemon or kind cluster in the environment where this was written. The files were checked by parsing every YAML file, and later with `docker compose config --quiet` and `kubectl kustomize` on the base and every overlay (local, aws, azure, gcp). Two of the commands the containers run, `node dist/src/main.js` and `node dist/src/db/cli.js migrate`, were run locally from a normal `npm run build` against the local Postgres and Redis; the worker entrypoints were built but only their classes were exercised, by the tests.

### Docker image

```bash
docker build -t mcp-tool-server:local .
docker build -t mcp-tool-server-ui:local frontend    # the web UI, see Web UI
```

The `Dockerfile` has three stages on `node:22.23.5-bookworm-slim`: `build` (`npm ci`, `npm run build`), `prod-deps` (`npm ci --omit=dev`) and the runtime, which copies `dist/`, the production `node_modules`, `migrations/` and `config/` (owned by root, so the app cannot change them), runs as the non-root `node` user and has a `HEALTHCHECK` on `/livez`. `.dockerignore` keeps `node_modules`, `dist`, `data`, tests, docs, `k8s` and local env files out of the build context. One image runs every process: the server (default command), `node dist/src/workers/verifier.js`, `node dist/src/workers/ticketWorker.js` and `node dist/src/db/cli.js`.

### docker compose

```bash
docker compose up --build
# optional: make the worker reject route-planner tickets to see the dead-letter flow
TICKET_WORKER_FAIL_SERVICES=route-planner docker compose up --build
```

`docker-compose.yml` starts `pgvector/pgvector:pg16` (database `mcp_server`, data on a volume), `redis:7-alpine` (no persistence, `volatile-ttl` eviction), `apache/kafka:3.9.0` as a single-node KRaft broker, and `kafka-init`, from the same Kafka image, which creates the six topics with 3 partitions each. The app containers share one image: `db-init` runs the migrations and seeds the demo clients, then the MCP server (port 3000, with the demo `ADMIN_KEY_SHA256` unless you set your own), the audit verifier (3001) and the ticket worker (3002) start with `DATABASE_URL`, `REDIS_URL` and `KAFKA_ENABLED=true`, and the web UI (`ui`, port 8080) once the server is healthy. Every service has a health check, and `depends_on` waits for healthy stores and for the init containers to finish. From the host, Postgres is on `localhost:5432`, Redis on `localhost:6379` and Kafka on `localhost:9094`; stop a local Postgres or Redis first, or change the host ports. The database password in the compose file (`mcp-local-only`) is for local use only.

### Kubernetes (kind)

```bash
kind create cluster --name mcp
docker build -t mcp-tool-server:local .
docker build -t mcp-tool-server-ui:local frontend
kind load docker-image mcp-tool-server:local --name mcp
kind load docker-image mcp-tool-server-ui:local --name mcp
kubectl apply -k k8s/overlays/local
kubectl -n mcp-tool-server wait --for=condition=complete job/kafka-topics job/mcp-db-seed --timeout=300s
kubectl -n mcp-tool-server port-forward svc/mcp-server 3000:3000
curl -s localhost:3000/health
kubectl -n mcp-tool-server port-forward svc/mcp-tool-server-ui 8080:80   # the web UI on http://localhost:8080
```

`k8s/base` is what a real environment would start from: Deployments for `mcp-server` (2 replicas, an init container that runs the migrations, readiness probe on `/health`, liveness probe on `/livez`; on SIGTERM it takes no new connections, answers the calls in progress for up to 20 s, closes each connection after its answer, sends its buffered events and exits within the 30 s Kubernetes allows; a model call may take 30 s, so a `summarize_incident` that is still waiting for its model after 20 s is cut), `audit-verifier` and `ticket-worker` (probes on their own `/health`), each with resource requests and limits and a `securityContext` with `runAsNonRoot`, `readOnlyRootFilesystem` (writable `emptyDir` only for `/app/data` and `/tmp`), no privilege escalation and all capabilities dropped; a Service for each; the `mcp-tool-server-config` ConfigMap; the `mcp-tool-server-secrets` Secret, named in the base with placeholder values only; a HorizontalPodAutoscaler on CPU for the server (2 to 6 replicas at 70%); and PodDisruptionBudgets for the server and the consumers. `ui.yaml` adds the web UI: Deployment `mcp-tool-server-ui` (2 replicas, uid 101, read-only root filesystem with `emptyDir` volumes for the rendered nginx config and `/tmp`, probes on `/healthz`), a Service on port 80 and a PodDisruptionBudget; its nginx proxies those three `/api/` paths to the `mcp-server` Service. The base sets no `ADMIN_KEY_SHA256`, so `/admin` is off unless an overlay or a secret manager provides one. Several server replicas are safe because the rate limit, clients and audit chain are shared through Redis and Postgres.

`k8s/overlays/local` adds the namespace, single-replica StatefulSets with Services for Postgres (pgvector image, 1 GiB volume), Redis and Kafka (KRaft), a Job that creates the topics and a Job that seeds the clients, the local Secret values through `secretGenerator`, the images `mcp-tool-server:local` and `mcp-tool-server-ui:local` with `imagePullPolicy: IfNotPresent` (kind has them loaded), the demo `ADMIN_KEY_SHA256` in the local Secret, one server and one UI replica and an HPA of 1 to 2. A production setup would use managed PostgreSQL, Redis and Kafka services instead of these StatefulSets, and a secret manager instead of literal values.

### Managed services: Kafka, Redis and PostgreSQL over TLS

Locally everything is plaintext (`PLAINTEXT` Kafka, `redis://`, a `DATABASE_URL` without `sslmode`), and those stay the defaults. Managed services need these settings, which the Terraform runtime secret provides:

| Variable | Default | Meaning |
|----------|---------|---------|
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL` |
| `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | unset | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` with the user and password; required with a `SASL_*` protocol |
| `KAFKA_SSL_CA_LOCATION` | unset | CA bundle for the broker certificate (PEM text or a file path); without it the system CAs are used |
| `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR` | `3`, `1` | used by `npm run kafka:topics` (`node dist/src/kafka/cli.js create-topics`) when it creates the six topics |
| `REDIS_URL` | unset | `rediss://` turns on TLS with certificate verification (ElastiCache, Azure Cache for Redis on 6380, Memorystore on 6378) |
| `REDIS_CA_CERT` | unset | CA for `rediss://` (PEM text or a file path), for Memorystore's server CA |
| `DATABASE_URL` | unset | `?sslmode=require` (the Terraform URL) connects over TLS; `disable`, `prefer`, `require`, `verify-ca` and `verify-full` mean what they mean in libpq |
| `DATABASE_CA_CERT` | unset | CA for `verify-ca` and `verify-full` (PEM text or a file path) |

Every producer, consumer and admin client gets the same TLS and SASL settings. A setting that cannot work stops the process at startup with the variable named and never the password: an unknown protocol or mechanism (`OAUTHBEARER` and `AWS_MSK_IAM` are refused, kafkajs ships no signer for them), a `SASL_*` protocol without a mechanism, user or password, a CA with a plaintext protocol, a partition count or replication factor below 1, an unreadable CA file, a `REDIS_URL` that is not `redis://` or `rediss://`, or an unknown `sslmode`. `test/cloud.test.ts` (14) covers the mapping into the kafkajs, ioredis and pg configs, the validation and topic creation. Here the integration tests also ran against a TLS stack started for the purpose with a self-signed CA: Kafka 3.9 with a SASL_SSL listener (SCRAM-SHA-512 and PLAIN), Redis with TLS and Postgres 16 with `ssl=on`, using `sslmode=verify-full`, `rediss://` and the CA variables (`test:integration` 21 passed, `test:kafka` 3 passed, `test:platform` 4 passed); `create-topics` with a wrong password stopped with exit 1 and an authentication error that did not contain the password.

### Run on AWS, Azure or Google Cloud

```text
k8s/overlays/aws    EKS: IRSA, ALB ingress, ExternalSecret from AWS Secrets Manager, ECR images,
                    RDS (sslmode=require), ElastiCache rediss://, MSK SASL/SCRAM-SHA-512 on 9096
k8s/overlays/azure  AKS: workload identity (client-id annotation, pod label), web app routing
                    ingress, ExternalSecret from Key Vault, ACR images, Flexible Server
                    (sslmode=require), Azure Cache for Redis rediss://...:6380,
                    Event Hubs Kafka endpoint :9093 with SASL_SSL PLAIN and $ConnectionString
k8s/overlays/gcp    GKE: Workload Identity (iam.gke.io/gcp-service-account), gce ingress with a
                    ManagedCertificate and BackendConfigs, ExternalSecret from Secret Manager,
                    Artifact Registry images, Cloud SQL (sslmode=require), Memorystore with
                    REDIS_CA_CERT, Managed Kafka bootstrap...managedkafka...cloud.goog:9092 with SASL/PLAIN
```

The overlays expect the infrastructure from `infra/terraform/` and use its names: namespace `mcp-tool-server`, database `mcp_server`, and the runtime secret it writes to each cloud's secret store. The cloud identity trusts `system:serviceaccount:mcp-tool-server:mcp-tool-server`, so each overlay adds a ServiceAccount named `mcp-tool-server`, annotated with the workload identity, and runs the server, the verifier, the ticket worker and the topics Job under it. A SecretStore and an ExternalSecret sync the runtime secret (`DATABASE_URL`, `REDIS_URL`, `KAFKA_*`) and an operator-managed secret (optionally `ADMIN_KEY_SHA256` and a model API key) into `mcp-tool-server-secrets`, and the base's placeholder Secret is removed. The ConfigMap gets the public host name in `ALLOWED_HOSTS`, the bootstrap servers, the security protocol and a replication factor of 3 (1 on Event Hubs, which replicates internally). The ingress sends `/mcp` to the server and everything else to the web UI, whose nginx proxies `/api/admin/`, `/api/mcp` and `/api/health` to the server. The web UI and `/health` have no login (`/mcp` and `/admin` ask for a key), so each ingress admits only the address ranges you fill in: `inbound-cidrs` on the ALB, `whitelist-source-range` on NGINX and a Cloud Armor policy (`REPLACE_WITH_CLOUD_ARMOR_POLICY`) on both GKE backends. Include the ranges of your MCP clients. The init container still runs the migrations; clients are not seeded, so load your own with `node dist/src/db/cli.js seed-clients <file>`. Values that depend on your account are placeholders such as `<account-id>` and `REPLACE_WITH_IMAGE_TAG`.

- **AWS:** MSK with SASL/SCRAM on port 9096 (the Terraform default). MSK does not create topics on first use, so the `kafka-topics` Job runs `create-topics`, which creates the six topics that are missing (3 partitions, replication factor 3) and leaves existing ones alone. TLS-only (9094) is a config change; IAM auth (9098) is not supported by kafkajs.
- **Azure:** Event Hubs exposes Kafka on 9093 with SASL_SSL PLAIN, user `$ConnectionString` and the connection string as the password. The `kafka-topics` Job creates the six event hubs when the SAS rule may manage them; otherwise create them with Terraform's `kafka_topics`.
- **GCP:** the Terraform runtime secret sets `KAFKA_SASL_MECHANISM=OAUTHBEARER`, which kafkajs does not implement (startup would stop with that message). The overlay overrides it in every container that talks to Kafka with SASL/PLAIN, the service account email and a service account key from the secret `mcp-tool-server-kafka-gcp`, which Managed Kafka accepts. Memorystore's CA arrives as `REDIS_CA_CERT`.

Every overlay renders with `kubectl kustomize` (base 14 objects, local 23, aws 19, azure 19, gcp 22), and the workflow renders all five; none was applied to a real cluster, and no managed service was contacted.

## API

### HTTP endpoints

| Method | Path | Auth | Purpose |
|--------|------|------|---------|
| POST | `/mcp` | Bearer key | MCP Streamable HTTP, stateless, JSON responses; body limit `MAX_REQUEST_BYTES`. The `X-MCP-Client` response header names the client the key belongs to |
| GET, DELETE | `/mcp` | Bearer key | 405: no server-initiated streams or sessions in stateless mode |
| GET | `/health` | none | server info, LLM provider, client count, audit entry count and head hash; with Postgres or Redis a `stores` block (`clients`, `audit`, `rate_limit` backends, `postgres` `ok` or `error`, Redis connection status). It needs no key, so errors and broker addresses are left to the log. 503 when Postgres cannot be read. Used as the readiness probe |
| GET | `/livez` | none | `{"status":"ok"}` without touching any store; the liveness probe and the image `HEALTHCHECK`, so a store outage takes a replica out of the Service without restarting it |
| GET | `/admin/clients` | admin key | every client: `id`, `description`, `scopes`, `allowed_tools`, `disabled`, `rate_limit` (`capacity`, `refill_per_sec`, `source` `client` or `default`), `tool_rate_limits`, `tools` it can call; never a key digest. Only when `ADMIN_KEY_SHA256` is set (404 otherwise), like every `/admin` route; 401 for a missing or wrong key, client keys included; 503 with the reason when a store fails |
| GET | `/admin/tools` | admin key | the tool catalog: name, title, description, scope, annotations, `sensitive_fields`, `input_schema`, `output_schema` and the client ids allowed to call it |
| GET | `/admin/audit?limit=` | admin key | the newest entries first (`limit` 1 to 500, default 50), with `backend`, `chain_length` and `head_hash` |
| GET | `/admin/audit/verify` | admin key | recomputes the whole chain (file or table): `ok`, `entries`, `head_hash`, `duration_ms`, and `error` `{position, reason}` for the first entry that does not fit |
| GET | `/admin/rate-limits` | admin key | tokens left in every client's client and per-tool buckets (a missing bucket is full), with capacity and refill rate; reading takes no token |
| GET | `/metrics` | none | Prometheus text: tool calls by client, tool and outcome; latency sum and count; auth failures (with reason `store_unavailable` when Postgres is down); audit entries and audit write failures; `mcp_client_cache_total{result}` and `mcp_rate_limit_redis_failures_total{fallback}` with Redis; in Kafka mode also the `mcp_kafka_*` and `mcp_ticket_*` series listed under Kafka design |

In Kafka mode `/health` gains a `kafka` block: `producer_connected`, `buffer_depth`, `status_consumer_running` and `ticket_requests` (counts by status). The audit verifier (default port 3001) and the ticket worker (default port 3002) each serve their own `GET /health` (`status` is `starting` until the consumer runs, then `ok`) and `GET /metrics`, with no authentication. They bind to `HOST`, which defaults to `127.0.0.1`. The verifier's `/health` says where its state lives (`state`: `postgres`, `file` or `memory`), the ticket worker's says `tracker` (`postgres` or `file`) and `dedupe` (`redis (<status>)` or `none`).

### Command line

| Command | Does | Exit codes |
|---------|------|------------|
| `npm run db:migrate` (`node dist/src/db/cli.js migrate`) | applies pending migrations to `DATABASE_SCHEMA`; `migrate down` reverts the last one | 0 ok, 1 failed, 2 usage |
| `npm run db:seed-clients [file]` | inserts or updates clients from `config/clients.json` (or the given file); never clears `revoked` | 0, 1, 2 |
| `npm run clients -- list` | lists clients with status and scopes | 0, 1 |
| `npm run clients -- revoke <id>` | sets `revoked`, and with `REDIS_URL` drops the client's cached record | 0, 1 when there is no such client |
| `npm run verify-audit [file]` | checks the JSONL chain (reports `line N`); notes an unfinished last line | 0 intact, 1 tampered, 2 unreadable |
| `npm run verify-audit -- --db` | checks the `audit_log` table, both chains and the head row (reports `seq N`) | 0, 1, 2 |
| `npm run hash-key` | makes a new key and its SHA-256 digest | 0 |
| `npm run kafka:topics` (`node dist/src/kafka/cli.js create-topics`) | creates the six topics that do not exist yet, with `KAFKA_PARTITIONS` and `KAFKA_REPLICATION_FACTOR`, using the Kafka TLS and SASL settings | 0 ok, 1 broker error or bad settings, 2 usage |

### MCP tools

| Tool | Scope | Arguments (limits) | Notes |
|------|-------|--------------------|-------|
| `search_runbooks` | `runbooks:read` | `query` (2 to 200 chars), `service?` (enum), `limit` (1 to 10, default 5) | keyword scoring over six runbooks |
| `get_service_status` | `status:read` | `service` (enum of five services) | status, version, last deploy, open incidents, dependencies |
| `query_metrics` | `metrics:read` | `service`, `metric` (`latency_p95_ms`, `error_rate_pct`, `requests_per_sec`, `cpu_pct`), `window_minutes` (5 to 1440, default 60), `step_minutes` (1 to 60, default 5), at most 120 points | seeded synthetic series with min, max, mean, p95, last, change_pct |
| `create_incident_ticket` | `incidents:write` | `service`, `severity` (`sev1` to `sev4`), `title` (5 to 120), `description` (up to 2000), `reporter_email` (sensitive), `dry_run` (default true) | default mode: in-memory store, ids from INC-3001. Kafka mode with `dry_run: false`: publishes `incident.requested` and returns `status: "queued"` and a `request_id`; the ticket worker creates the ticket |
| `get_ticket_request` | `incidents:read` | `request_id` (`req-` and a UUID) | Kafka mode only; 10,000 requests are kept in memory (when there are more, the oldest with an outcome goes first), others are read from `ticket_requests` with Postgres and are `not_found` without: `queued`, `created` (with `ticket_id`), `failed` (with `error`) or `publish_failed`; a client sees only its own requests, others read as `not_found` |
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
| `ADMIN_KEY_SHA256` | unset | SHA-256 hex digest of the admin key (`npm run hash-key`); turns on the read-only `/admin` API for the web UI. A plaintext key is refused at startup |
| `CLIENTS_FILE` | `config/clients.json` | client ids, key hashes, scopes, allowlists, rate limits (ignored when `DATABASE_URL` is set; the seed command reads it) |
| `AUDIT_LOG_FILE` | `data/audit.jsonl` | audit log path (created with mode 0600; gitignored; not used when `DATABASE_URL` is set) |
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

PostgreSQL and Redis settings. Read by the server, the CLI and both workers.

| Variable | Default | Meaning |
|----------|---------|---------|
| `DATABASE_URL` | unset | PostgreSQL connection string; set, clients, audit log, tickets and verifier state live in Postgres |
| `DATABASE_SCHEMA` | `public` | schema for every table (lower-case letters, digits and `_`); created by the migrations if missing |
| `DATABASE_POOL_MAX` | `10` | connections per process |
| `DB_MIGRATE_ON_START` | `true` | run pending migrations when the server or a worker starts; the compose file and Kubernetes set `false` and migrate in a separate step |
| `REDIS_URL` | unset | Redis connection string, including the logical database (`redis://host:6379/6`); set, rate limits are shared in Redis |
| `REDIS_CA_CERT`, `DATABASE_CA_CERT` | unset | CA certificates for TLS (see [Managed services](#managed-services-kafka-redis-and-postgresql-over-tls)) |
| `REDIS_KEY_PREFIX` | `mcp:` | prefix for every key |
| `REDIS_COMMAND_TIMEOUT_MS` | `250` | a Redis command slower than this counts as Redis being down |
| `RATE_LIMIT_REDIS_FAILURE` | `local` | what rate limiting does when Redis is down: `local` (per-replica in-memory buckets), `open` (no limit) or `closed` (refuse with `rate_limiter_unavailable`) |
| `CLIENT_CACHE_ENABLED` | `true` | cache client records in Redis (needs `DATABASE_URL` and `REDIS_URL`) |
| `CLIENT_CACHE_TTL_SECONDS` | `60` | client cache TTL; a revoke also replaces the entry at once |
| `TICKET_DEDUPE_TTL_SECONDS` | `604800` | how long the ticket worker remembers a request id in Redis (7 days) |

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
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*`, `KAFKA_SSL_CA_LOCATION`, `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR` | `PLAINTEXT`, unset, unset, `3`, `1` | TLS, SASL and topic creation (see [Managed services](#managed-services-kafka-redis-and-postgresql-over-tls)) |
| `KAFKA_VERIFIER_GROUP` | `mcp-audit-verifier` | verifier consumer group |
| `KAFKA_TICKET_WORKER_GROUP` | `mcp-ticket-worker` | ticket worker consumer group |
| `KAFKA_STATUS_GROUP_PREFIX` | `mcp-ticket-status` | each server instance reads ticket status with its own group, this prefix plus a random suffix |
| `VERIFIER_PORT` | `3001` | verifier `/health` and `/metrics` |
| `VERIFIER_STATE_FILE` | unset | file where the verifier keeps chain heads and usage counts when `DATABASE_URL` is not set; with neither they are kept in memory only |
| `VERIFIER_REORDER_WAIT_SECONDS` | `30` | how long the verifier holds an event that arrived before the ones it follows |
| `VERIFIER_DENIAL_THRESHOLD` | `5` | denied or rate-limited calls by one client that raise `repeated_denials` |
| `VERIFIER_DENIAL_WINDOW_SECONDS` | `60` | window for that count |
| `TICKET_WORKER_PORT` | `3002` | ticket worker `/health` and `/metrics` |
| `TICKETS_FILE` | `data/tickets.jsonl` | the worker's ticket store when `DATABASE_URL` is not set (stands in for a ticket tracker) |
| `TICKET_WORKER_MAX_ATTEMPTS` | `4` | attempts per command before it is dead-lettered |
| `TICKET_WORKER_BACKOFF_MS` | `200` | base of the exponential backoff between attempts |
| `TICKET_WORKER_FAIL_SERVICES` | unset | comma separated services the worker always fails (fault injection for demos and tests) |

## Tests

```bash
npm test
```

194 tests (vitest) run offline, with no database, Redis or broker; 41 integration tests in five more files are skipped unless their store is configured. Earlier local run: `Test Files 14 passed | 4 skipped (18)`, `Tests 127 passed | 28 skipped (155)`. The web UI's 41 tests are described in [Web UI](#web-ui). The Kafka unit tests run against `InMemoryKafka` (`src/kafka/memory.ts`), an in-memory broker with partitions, keys, per-group committed offsets, redelivery from the last commit, a down switch and a way to hold sends open:

* `test/tools.test.ts` (20): the SDK `Client` against the server over `InMemoryTransport`: per-client tool lists and allowlists, JSON Schemas derived from zod, hidden and unknown tools denied the same way and audited, runbook ranking and service filter, service status, deterministic metric series and stats, validation failures (bad enum, unknown key, long string, too many points), ticket dry run and real creation with the email redacted in the audit file, the stand-in summaries for both incidents, invalid or failing model output, the output size cap, resources and the scoped prompt; calls to tools the client cannot use rate limited, stored under a clean name and without sensitive arguments; and at most 120 metric points with one value per minute.
* `test/platform.test.ts` (20): the Postgres and Redis code paths that need no server: no store used unless its URL is set, settings defaults and validation, the three Redis failure modes for rate limiting (`local`, `open`, `closed`, the last audited as `rate_limited`), `NOSCRIPT` answered with `EVAL`, both bucket keys in one cluster slot, `audit_unavailable` when the audit write fails, authentication from Postgres when the cache cannot be reached, a cached record with the wrong digest ignored, dedupe failing open, the verifier state step, and the migration files' order and up and down sections; a write tool that is not run while the audit log is down, and at most once when only writing fails; and a revoke that a slower request cannot undo in the cache, with commands Redis 6.0 knows; and the table check on names with replaced characters, answered soon whatever the caller chose.
* `test/http.test.ts` (9): real Streamable HTTP on an ephemeral port: `/health`, 401 for missing, malformed, wrong and revoked keys with nothing audited, the SDK client failing with a 401, scoped listing and denial over HTTP, 405 for GET, 413 for oversized bodies, 403 for a foreign Host header, a rate-limit hit with `retry_after_ms`, and an end-to-end audit chain checked by `verify-audit`, then tampered and detected; the `X-MCP-Client` header, and a `/health` that names no host when a store is down.
* `test/audit.test.ts` (27): redaction, canonical JSON, chain links, detection of an edited field, a deleted line, reordered lines, a forged link and a non-JSON line, and continuing the chain after a restart; a file written by the earlier version; two logs and four processes writing one file, one of them killed, checked while they write; one lock for a file and a symlink to it; the first read made before the lock is taken; a lock held too long; a last line that somebody is still writing; half lines, zero bytes and a lost newline after a crash; and a tail cut off or a chain computed again under a running server.
* `test/llm.test.ts` (8): provider selection, OpenAI and Anthropic request shapes and response parsing with a stubbed `fetch`, HTTP errors, Anthropic refusals, `summarize_incident` end to end through the Anthropic adapter, and summary validation.
* `test/clients.test.ts` (6): key hashing, authentication, disabled clients, rejection of plaintext keys and duplicate ids, bearer header parsing, and that the README demo keys match `config/clients.json`.
* `test/rateLimit.test.ts` (6): burst and refusal, refill, per-tool buckets that do not drain the client bucket, and client isolation; a changed limit used at once, and tools named like object methods.
* `test/kafka.publisher.test.ts` (11): every audit entry published keyed by client id with chain fields and headers, client chains continued across a restart, tool calls unaffected while the broker is down with the buffer delivered in order afterwards, drops counted when the buffer is full, a stalled send counted and not sent twice, flush on close with unsent events counted, an invalid event dropped without throwing, `schemas/*.json` in step with zod, validation on produce, poison classification on consume, and the `/health` Kafka block only in Kafka mode.
* `test/kafka.verifier.test.ts` (16): per-client chain checks with usage counts and every offset committed, `hash_mismatch` for an edited event, `chain_broken` for an edited event with a recomputed hash, `chain_gap` for missing events, one `repeated_denials` alert for a burst, dead-lettering an unparseable message, no commit when an alert cannot be published and a single alert after redelivery, duplicates skipped, resuming from the state file and committed offsets, and anchoring when starting mid-stream; events out of order held and not committed past, read again after a crash, counted when they come late; forged events at old positions; a hand-over between two verifiers; and values the state table refuses.
* `test/kafka.tickets.test.ts` (18): `get_ticket_request` listed in Kafka mode only, no event for a dry run, `incident.requested` keyed by service with a request id, the worker end to end, idempotency on redelivery, the tracker's request-id index across a worker restart, retries with exponential backoff, dead-lettering after the last attempt with `incident.failed`, a poison command dead-lettered at once, `queue_unavailable` when the broker does not take the command, requests visible only to their owner, and status rebuilt from the topics in a restarted server; a failed request that is created later, a database outage that uses up no attempt, a tickets file cut off by a crash, titles the table cannot hold, retries while the audit log fails, and the bounded status memory that keeps queued requests.
* `test/kafka.adapter.test.ts` (9): the kafkajs adapter with a stubbed kafkajs object (idempotent producer, `acks=-1`, keys and headers; consumer with auto-commit off and explicit offset commits; next offset as an int64 string), settings defaults and validation, and commit only after the handler succeeded; and a consumer that kafkajs gave up on reported and replaced, once per stop also after failed starts.
* `test/admin.test.ts` (12): the read-only admin API: `ADMIN_KEY_SHA256` read as a digest and a plaintext key refused, no `/admin` without it, 401 for no key, a wrong key and a client key (counted on `/metrics`), the admin key refused on `/mcp`, POST answered 404 and `Cache-Control: no-store`, the clients listing with effective limits and callable tools and no digests, the catalog with schemas and redacted fields, audit entries newest first and a full verification, a `limit` outside 1 to 500, an edited audit file reported at its position, bucket levels before and after calls with a manual clock, and 503 when a store fails.
* `test/cloud.test.ts` (14): Kafka security defaults, the mapping of `SSL`, `SASL_SSL` with PLAIN and SCRAM and a CA into the kafkajs config, every validation error without the password in it, `create-topics` against a fake admin (only missing topics, partitions and replication factor), `rediss://` with and without a CA in the ioredis options, `sslmode` mapped to the pg `ssl` option for the pool and the migration runner, and PEM text or a file path for each CA; and what the web UI's nginx forwards and which addresses each cloud ingress admits.
* `test/cli.test.ts` (3): `hash-key`, `verify-audit` on a missing file, and the stdio entrypoint driven by the SDK's `StdioClientTransport` (scopes, a tool call, the audit entry, and exit code 1 for a wrong key).
* `test/shutdown.test.ts` (7): SIGTERM during a slow model call (the caller gets the answer, the audit log the entry), connections cut after the limit, clients that keep their connections busy, the stdio process ending on end of input and on SIGTERM with a Redis it cannot reach, and an open connection that loses its tools, runbooks and prompt when its key is revoked.
* `test/entrypoints.test.ts` (8): the workers' health and metrics server, whole numbers read from the environment, a failing start retried with a capped delay, one clean stop on the first signal, and the Kafka topics and database commands refusing bad input, and exit code 1 when a consumer stopped for good.

`npm run typecheck` checks sources, scripts, the example and the tests with `tsc --noEmit` (TypeScript 7, strict). `npm run schemas -- --check` exits 1 if a file under `schemas/` differs from what the zod schemas generate.

### Integration tests

Each is gated with `describe.skipIf` on its environment variables, and each run isolates itself: a new Postgres schema `it_<run id>` that is migrated, used and dropped; Redis keys under `mcp:<run id>:` that are deleted afterwards (never `FLUSHALL`); Kafka topics and consumer groups with a random suffix, with the topics deleted afterwards. All of these were run here, against PostgreSQL 16, Redis 7 and Apache Kafka 3.9.0 on localhost, with these results:

| Command | Tests | Local result |
|---------|-------|--------------|
| `DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/mcp_server REDIS_URL=redis://localhost:6379/6 npm run test:integration` | `test/postgres.integration.test.ts` (21) and `test/redis.integration.test.ts` (9) | 30 passed |
| `KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:kafka` | `test/kafka.integration.test.ts` (3) | 3 passed |
| `DATABASE_URL=... REDIS_URL=redis://localhost:6379/6 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:platform` | `test/platform.integration.test.ts` (4) | 4 passed |

* **Postgres (21):** `sslmode=disable` connects in plaintext and `sslmode=require` over TLS (or is refused by a server without TLS); migrations create every table and a second run applies nothing; seeding, authentication by digest, and a re-seed that never un-revokes; calls over HTTP land in one chain that verifies from the table, with the ticket in `incident_tickets` and the email redacted; 40 concurrent appends from two pools give one gapless chain; `UPDATE`, `DELETE` and a row that does not link are refused, and an edit made with the triggers off is found by the verifier; `verify-audit --db` and the clients CLI (`list`, `revoke`, exit 1 for an unknown id); two trackers racing on one request id create one ticket; a failed request never overwrites a created one; the ticket worker on the in-memory broker creates once for a duplicated command; verifier state per consumer group, counted once on a repeated event and resumed after a restart; the admin API lists clients from the table and reads and verifies the audit chain in Postgres; any tool name or argument stored and verified, rows with names an earlier version hashed differently, 100 checks while a replica appends, a deleted tail, a deleted row and a row behind the head found; five processes migrating at once; statement limits and a connection that breaks in the middle of a transaction; commands the table can never hold dead-lettered, an outage told apart from them, and the verifier state read back per client.
* **Redis (9):** one bucket shared by two limiters on separate connections; 50 concurrent checks against a bucket of 10 let exactly 10 through; a tool-bucket refusal leaves the client bucket alone; refill by the Redis clock; the gateway's `rate_limited` answer from the shared bucket; the client cache's TTL, hit, invalidation and a corrupt entry ignored; a duplicate ticket command recognised from the dedupe key; bucket levels read for the admin API without taking a token, the same from both limiters; every key under the run prefix.
* **Kafka (3):** `create-topics` makes the six topics with `KAFKA_PARTITIONS` partitions and a second run makes none; tool calls made over real HTTP are published, consumed by the verifier, and a forged event on the topic raises `hash_mismatch`; the asynchronous ticket flow runs end to end (command, worker, `incident.created`, `get_ticket_request`).
* **Platform (4), everything real at once:** two server instances built by `createPlatformServices`, on separate ports, sharing one schema, one Redis prefix and one set of topics. The read-only client gets a bucket of 3; three calls spread over both replicas pass and the fourth, on the second replica, is refused with a `retry_after_ms` of over 900 s. The five calls of both replicas are rows 1 to 5 of one chain that `verifyAuditTable` accepts, both `/health` answers show the same head, and five `tool.called` events reach the topic. The ticket worker (Postgres tracker, Redis dedupe) receives the original command and a re-produced duplicate: one `created`, one `duplicate` recognised by Redis, one `incident_tickets` row (`INC-3001`), and `get_ticket_request` on the other replica says `created`. Revoking a client returns 401 from both replicas on the next request.
* **Command lines (4, `test/cli.integration.test.ts`, run by `npm test` when its variables are set):** the database command migrates one step down and back up, seeds, lists and revokes clients, and exits with 1 on a failure; `create-topics` creates the missing topics once.

The Kafka integration file's `afterAll` used to time out at the 10 s hook default during teardown (seen in a local run before this change). Teardown now stops all consumers and producers in parallel, each step with its own time limit, then deletes the run's topics, with a 60 s hook timeout; a local run measured 4942 ms for the whole teardown, and the file passed in each of five local runs.

The broker tests also take `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*` and `KAFKA_SSL_CA_LOCATION`, and the store tests `DATABASE_CA_CERT` and `REDIS_CA_CERT`, so they run unchanged against TLS endpoints (see [Managed services](#managed-services-kafka-redis-and-postgresql-over-tls)).

With the compose stack running instead of local servers, use `KAFKA_BOOTSTRAP_SERVERS=localhost:9094`, `DATABASE_URL=postgresql://mcp:mcp-local-only@localhost:5432/mcp_server` and `REDIS_URL=redis://localhost:6379/6` (not run here).

## Project structure

```
src/
  main.ts           HTTP entrypoint
  stdio.ts          stdio entrypoint (key from MCP_API_KEY)
  http.ts           Express app: bearer auth, /mcp, /health, /livez, /metrics, mounts /admin
  admin.ts          read-only admin API for the web UI (admin key, clients, tools, audit, rate limits)
  mcp.ts            per-principal McpServer: tool handlers, runbook resources, prompt
  gateway.ts        policy pipeline: authorize, rate limit, validate, run, check output, audit
  clients.ts        clients file schema, key hashing, constant-time authentication, Authenticator interface
  rateLimit.ts      in-memory token buckets per client and per tool, RateLimit interface
  audit.ts          redaction, canonical JSON, chain checker, hash-chained JSONL writer, AuditStore interface
  fileLock.ts       lock between processes that ends with its holder (node:sqlite)
  jsonl.ts          whole-line appends and setting a cut-off line aside
  shutdown.ts       answers calls in progress before the process exits
  metrics.ts        Prometheus text counters
  app.ts            wiring of the default (file and in-memory) services
  platform.ts       wiring with Postgres and Redis when DATABASE_URL or REDIS_URL is set
  config.ts         settings from environment variables
  db/               config.ts, pool.ts, migrate.ts (node-pg-migrate), clients.ts (store, authenticator),
                    audit.ts (PgAuditStore, verifyAuditTable), tickets.ts, verifierState.ts, errors.ts, cli.ts
  redis/            config.ts, client.ts (connection, Lua script loader), rateLimit.ts (shared token bucket),
                    clientCache.ts, dedupe.ts
  kafka/            types.ts (client interface), kafkajs.ts (adapter), memory.ts (in-memory broker), config.ts
                    (including TLS and SASL), topics.ts and cli.ts (create-topics)
  tls.ts            CA certificates as PEM text or a file path
  events/           schemas.ts (zod event schemas), publisher.ts (bounded buffer), toolCalls.ts, incidents.ts,
                    verifier.ts, ticketWorker.ts, consumer.ts (commit after processing, retries, DLQ), runtime.ts
  workers/          verifier.ts and ticketWorker.ts entrypoints, opsServer.ts (/health, /metrics)
  data/fixtures.ts  synthetic services, runbooks and incidents
  tools/            ops.ts (four tools plus get_ticket_request), summarize.ts, tickets.ts, types.ts, index.ts
  llm/              adapter.ts, stub.ts, openai.ts, anthropic.ts
migrations/         four plain-SQL node-pg-migrate migrations (clients, audit log, tickets, verifier state)
scripts/            hash-key.ts, verify-audit.ts (file or --db), gen-schemas.ts, kafka-demo.ts
schemas/            JSON Schema files generated from the zod event schemas
examples/client.ts  SDK client over Streamable HTTP
config/clients.json demo clients (hashes only); the seed source for the clients table
test/               vitest suites and helpers; kafka.*.test.ts for Kafka, *.integration.test.ts for real
                    Postgres, Redis and Kafka, integration.ts for per-run isolation and cleanup
Dockerfile          multi-stage, non-root image with a HEALTHCHECK
.dockerignore       keeps dependencies, build output, data and tests out of the build context
docker-compose.yml  Postgres (pgvector), Redis, Kafka, init steps, the server, the verifier, the ticket worker and the UI
k8s/base/           Deployments (server, verifier, ticket worker, UI), Services, ConfigMap, Secret (placeholders), HPA, PDBs
k8s/overlays/local/ kind overlay: namespace, Postgres, Redis and Kafka StatefulSets, topic and seed Jobs, local secrets
k8s/overlays/aws/, azure/, gcp/  EKS, AKS and GKE: workload identity, ExternalSecret, ingress, topics Job, managed services
docs/               architecture.png
frontend/           MCP Admin web UI (React, Vite, TanStack Query, Tailwind)
  src/api/          typed clients: /health and /admin, and a small MCP JSON-RPC client for the playground
  src/pages/        overview, clients, tool catalog, playground, audit log, rate limits, keys
  src/components/   layout, outcome and scope badges, bucket meters, shared UI pieces
  src/lib/          sessionStorage key store, example arguments from a JSON Schema, formatting
  nginx/            nginx config template: SPA fallback, security headers, /api/ proxy
  Dockerfile        Node build stage, unprivileged nginx runtime on port 8080
```

## Built with AI assistance

Every command and every number in this README (test counts aside) was produced by running the code in this repository locally on the synthetic data. The Postgres, Redis and Kafka code was run against local PostgreSQL 16, Redis 7 and Apache Kafka 3.9.0 servers: the integration tests, the two-replica walkthrough and the Redis-down checks above. The Docker images (server and UI), `docker-compose.yml` and the Kubernetes manifests were written but not run, because there was no Docker daemon or Kubernetes cluster available; they were checked with `docker compose config` and `kubectl kustomize`. The web UI was tested with Vitest and jsdom and its requests were checked through the Vite dev proxy against a local server; it was not opened in a browser.

## License

MIT, see [LICENSE](LICENSE).
