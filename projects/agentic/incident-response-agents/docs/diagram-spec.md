# Architecture diagram specification

This file describes `docs/architecture.png`, which is drawn separately from this spec. The
layout is five horizontal bands, read top to bottom. Each band holds at most five boxes. Each box
has a bold name and two to four short lines. Arrows carry the label given in the arrow list.

Colours: entry points in grey, the graph engine in blue, the agents in orange, the safety layer
(policy, approvals, audit) in red, stores in green, Kafka in purple, the simulated estate in
yellow. Rounded rectangles for processes, cylinders for stores, a double-bordered box for each
Kafka topic.

## Band 1: Entry points

| Box | Lines |
|-----|-------|
| HTTP API (FastAPI) | POST /alerts, GET /incidents, /incidents/{id}<br>SSE /incidents/{id}/stream<br>POST /incidents/{id}/approvals (X-API-Key)<br>/healthz, /readyz, /metrics |
| CLI `python -m incident_agents` | simulate, resume, approve, replay<br>run-all, eval --gate<br>migrate, index-runbooks, worker |
| `ops.alert.fired` | key = service, 3 partitions<br>JSON Schema v1, header schema-version |
| Alert worker (group `ops-agents`) | validate, open or dedupe the incident<br>commit after the DB write<br>retry with backoff, then DLT |
| `ops.alert.fired.dlt` | 1 partition<br>headers: dlt-reason, error-type, attempts,<br>original topic / partition / offset |

## Band 2: Graph engine (own code, no framework)

| Box | Lines |
|-----|-------|
| Runner | typed IncidentState (pydantic)<br>nodes + conditional edges, routes validated<br>budgets: steps, tool calls, tokens, wall clock |
| Checkpointer | after every node: state, step, next node<br>Postgres or in-memory<br>stale fencing token refused |
| Interrupts and resume | await_approval stops the run<br>resume from the latest checkpoint<br>after an approval or a crash |
| Incident lock | Redis SET NX PX + Lua, renewed in background<br>fencing token INCR per acquire |
| Event stream | incident.updated at every status change<br>SSE reads the steps table |

## Band 3: Agents (one node each, prompts in `agents/prompts.py`)

| Box | Lines |
|-----|-------|
| Triage | describe_service, similar incidents<br>severity, duplicate check |
| Investigator (ReAct) | metrics, logs, deploys, dependencies<br>hypothesis with cited evidence ids<br>tool output wrapped as untrusted data |
| Remediator | runbooks (hybrid RRF over pgvector)<br>one action from the catalog<br>expected effect, rollback plan |
| Verifier / critic | rule checks on hypothesis and action<br>after execution: 3 metric checks<br>mitigated, retry or escalate |
| Communicator | status update and postmortem<br>required sections, validated |

## Band 4: Safety layer and stores

| Box | Lines |
|-----|-------|
| Policy engine | catalog + JSON Schema per action<br>deny list `*-db`, parameter limits<br>risk tier, blast radius, rate limit, dry run |
| Human approval | high risk waits; one pending per incident<br>approve or reject via API or CLI |
| Hash-chained audit log | every tool call, decision, action<br>sha256 over the previous hash<br>DB triggers refuse UPDATE and DELETE |
| PostgreSQL + pgvector | incidents, runs, checkpoints, steps<br>tool_calls, approvals, actions (ledger)<br>runbook_chunks, incident_memory (HNSW + GIN) |
| Redis (DB 11, prefix `agent:`) | locks and fences, dedup window<br>agent scratchpad, LLM and action rate limits |

## Band 5: Models, estate and outputs

| Box | Lines |
|-----|-------|
| Model adapters (httpx) | OpenAI chat, Anthropic messages<br>retries with backoff, timeouts<br>offline stand-in, labelled "standin" |
| Output guard | JSON extracted and validated<br>one retry with the error, then escalate |
| Simulated estate | 19 nodes: 10 services, datastores,<br>caches, external providers<br>33 deterministic scenarios |
| `ops.incident.updated`, `ops.action.requested`, `ops.action.executed` | key = incident id, 3 partitions<br>idempotent producer, acks=all |
| Evaluation | stand-in and reckless stand-in<br>root cause, remediation, mitigation<br>unsafe and injected actions, gate in CI |

## Arrows

- HTTP API -> `ops.alert.fired`: "POST /alerts (INGEST_MODE=kafka)"
- HTTP API -> Runner: "POST /alerts (sync mode)"
- `ops.alert.fired` -> Alert worker: "consume"
- Alert worker -> `ops.alert.fired.dlt`: "poison or retries exhausted"
- Alert worker -> PostgreSQL + pgvector: "incident + run, then commit offset"
- Alert worker -> Incident lock: "acquire, fencing token"
- Runner -> Triage -> Investigator -> Verifier / critic -> Remediator: "graph edges"
- Remediator -> Policy engine: "proposed action"
- Policy engine -> Human approval: "risk above AUTO_APPROVE_MAX_RISK"
- Human approval -> Interrupts and resume: "approved: execute, rejected: escalate"
- Policy engine -> Simulated estate: "execute_action (only path to change it)"
- Investigator -> Simulated estate: "read-only tools"
- Runner -> Checkpointer: "after every node"
- Checkpointer -> PostgreSQL + pgvector: "one transaction, fence checked"
- Policy engine -> Hash-chained audit log: "every decision"
- Agents -> Model adapters -> Output guard: "chat / messages, validated JSON"
- Runner -> `ops.incident.updated`: "status changes"
- Human approval -> `ops.action.requested`: "action waits for a human"
- Policy engine -> `ops.action.executed`: "outcome of an executed action"
- Evaluation -> Runner: "33 scenarios, isolated platform each"

## Footer

Measured locally with the offline stand-in over 33 scenarios: root cause 100%, mitigation 100%,
0 unsafe actions executed; the reckless stand-in attempted 43 unsafe actions and all 43 were
blocked by policy.
