# LLM Eval and Observability Toolkit (Java): Traces, Online Evaluators, Alerts and an Offline Gate

[![java / llm-eval-observability-toolkit](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-llm-eval-observability-toolkit.yml/badge.svg)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-llm-eval-observability-toolkit.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/java-llm-eval-observability-toolkit.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-llm-eval-observability-toolkit.yml)
![Java 21](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot 3.4](https://img.shields.io/badge/Spring%20Boot-3.4-6DB33F?logo=springboot&logoColor=white)
![Maven build](https://img.shields.io/badge/Maven-build-C71A36?logo=apachemaven&logoColor=white)
![OpenTelemetry GenAI spans](https://img.shields.io/badge/OpenTelemetry-GenAI%20spans-000000?logo=opentelemetry&logoColor=white)
![Prometheus metrics](https://img.shields.io/badge/Prometheus-metrics-E6522C?logo=prometheus&logoColor=white)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Redis 7](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
![Apache Kafka 3.9](https://img.shields.io/badge/Apache%20Kafka-3.9-231F20?logo=apachekafka&logoColor=white)
![React 19](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)
![TypeScript 5](https://img.shields.io/badge/TypeScript-5-3178C6?logo=typescript&logoColor=white)
![Docker non-root](https://img.shields.io/badge/Docker-non--root-2496ED?logo=docker&logoColor=white)
![Kubernetes kustomize](https://img.shields.io/badge/Kubernetes-kustomize-326CE5?logo=kubernetes&logoColor=white)
![JUnit 5](https://img.shields.io/badge/JUnit-5-25A162?logo=junit5&logoColor=white)
![Vitest UI tests](https://img.shields.io/badge/Vitest-UI%20tests-6E9F18?logo=vitest&logoColor=white)

A reference implementation of the observability side of LLM applications joined to their evaluation, written in Java 21 with Spring Boot. An in-process SDK wraps every model call in a span that uses OpenTelemetry GenAI attribute names (`gen_ai.system`, `gen_ai.request.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, `gen_ai.response.finish_reasons`, ...), nests it under agent, tool and retrieval spans through context propagation, redacts emails, phone numbers and card numbers before anything leaves the process, and exports batches to a collector. The collector validates each span against a JSON Schema (a bad span is rejected with reasons, the rest of the batch is kept), stores it once per `span_id`, prices it from a price table and writes a `span.ingested` event to a transactional outbox that a relay publishes to Kafka. Online evaluators sample live spans per route with a deterministic hash and score them: JSON Schema validity, forbidden content, PII leaks, refusals, groundedness against the retrieved documents, a latency SLO and an LLM-as-judge whose verdicts are cached in Redis. A query API serves per-window metrics (request count, error rate, p50/p95/p99 latency, tokens, cost, pass rate per evaluator) by model or route, span trees and trace searches, and the same counters as Prometheus metrics. An alert engine evaluates YAML rules (p95 latency for N minutes, error rate, daily cost budget per app, judge pass-rate drop against a trailing baseline, PII leak count) through a pending, firing, resolved state machine and publishes transitions to Kafka. Offline dataset runs go through the same SDK and evaluators, compare model variants on quality, cost and latency, and a CI gate fails when a candidate regresses. A React console in `frontend/` shows all of it.

Everything runs offline by default, with no API key, database, Redis or broker: the model and the judge are deterministic stand-ins that are labelled as such (they are not models), the store is in memory and sampled spans are evaluated in process. `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` switch each part to Postgres, Redis and Kafka. All data is synthetic, and the three apps (`support-bot`, `invoice-extractor`, `docs-assistant` of the fictional store Brightfield Outfitters) are invented.

There is a Python implementation of the same project in `projects/python/llm-eval-observability-toolkit`. Both read the same shared files (schemas, price table, evaluator and alert rules, gate thresholds, dataset, variants, demo scenario), expose the same HTTP API, span format, evaluator set and alert rules, and give the same numbers on the demo day; `docs/contract.md` is the contract between them. The regression tests of this build compare every report with the Python build's goldens, and a test ingests a span batch produced by the Python SDK.

### How this differs from `llm-eval-harness`

[`projects/python/llm-eval-harness`](../../python/llm-eval-harness) is a pre-release test harness: YAML suites of cases are run against an agent several times, scored by rule checks and a judge, and a gate compares the run with a committed baseline. It answers "is this agent build good enough to ship?". This toolkit answers "what is my LLM traffic doing, and is it getting worse?": it instruments the application itself, collects spans from live traffic, prices them, evaluates a sample of them continuously, aggregates metrics and raises alerts. Its offline runs exist so that the same evaluators and the same span format cover both pre-release datasets and production traffic, and its gate compares two variants on cost and latency as well as quality. The harness has no tracing SDK, collector, metrics, sampling or alerting; this toolkit has no YAML test suites, trials or flakiness detection.

## Architecture

![Architecture: from an instrumented call to metrics, evaluator results and alerts](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph SDK["Instrumented app (dev.akdubey.llmobs.sdk, in process)"]
        APP["App code<br/>support-bot, invoice-extractor,<br/>docs-assistant"] --> TR["Tracer<br/>agent > tool, retrieval, llm<br/>per-thread current span"]
        TR --> IC["InstrumentedLlmClient<br/>gen_ai.* attributes"]
        IC <--> PROV["LlmProvider<br/>stand-in, OpenAI or Anthropic"]
        IC --> RED["Redactor<br/>email, phone, card (Luhn)"]
        RED --> EXP["BatchingHttpExporter<br/>batches, retries,<br/>bounded drop-oldest queue"]
    end

    EXP -->|"POST /v1/traces<br/>X-API-Key"| COL

    subgraph COLLECT["Collector (Spring Boot API)"]
        COL["Validate per span<br/>span.v1 JSON Schema"] --> PRICE["Price<br/>config/prices.yaml"]
        PRICE --> STORE["Store + outbox<br/>one transaction,<br/>idempotent by span_id"]
        STORE --> RELAY["Outbox relay<br/>one at a time, in id order"]
    end

    RELAY -->|"key trace_id"| SPANS[["llmobs-java.spans.v1<br/>3 partitions"]]
    SPANS --> OE["Online evaluators<br/>group llmobs-java.online-evals<br/>sampling per route"]
    OE --> JUDGE["LLM-as-judge<br/>stand-in, cached by hash"]
    JUDGE <--> REDIS[("Redis<br/>token bucket per key,<br/>judge cache")]
    OE -->|"bad message, or 3 attempts"| DLT[["llmobs-java.online-evals.dlt"]]
    OE --> PG[("Postgres<br/>spans, eval_results, alerts,<br/>alert_events, offline_runs, outbox")]
    STORE --> PG

    PG --> AGG["Queries<br/>/v1/metrics/summary,<br/>/v1/traces, /metrics"]
    PG --> ALERT["Alert engine<br/>pending > firing > resolved"]
    ALERT -->|"outbox, key fingerprint"| ALERTS[["llmobs-java.alerts.v1<br/>3 partitions"]]

    subgraph OFF["Offline runs and the gate"]
        DS[("offline_eval.jsonl<br/>48 items, 3 routes")] --> RUN["evals run<br/>pro, lite, lite-v2"]
        RUN --> REP["report:<br/>quality, cost, latency"]
        REP --> GATE{"evals gate"}
    end
    RUN -.->|"same SDK"| EXP

    UI["Console (React + TanStack Query)"] --> AGG
```

</details>

One jar plays three roles: the API (collector, queries, outbox relay and the alert schedule), the online-evals consumer (the same jar with `LLMOBS_CONSUMER_ENABLED=true`) and the CLI (`java -jar ... evals run | evals gate | demo`). Compose and Kubernetes run the API and the consumer as separate Deployments from one image.

## Design decisions

* **One span format for live traffic and offline runs.** The SDK records every LLM call with OpenTelemetry GenAI attribute names plus `app.name`, `app.route` and `user.id` tags, the retrieved documents (`llmobs.retrieval.documents`) for the groundedness check, and the redacted prompt and completion. Offline dataset runs go through the same `InstrumentedLlmClient` and are scored from the exported span, so an evaluator cannot behave differently on a dataset than on production traffic. `schemas/span.v1.schema.json` documents the payload, a simplified OTLP-JSON shape (a `resource` and a list of `spans` with nanosecond start and end times). `gen_ai.system`, `gen_ai.prompt` and `gen_ai.completion` are names of earlier versions of the conventions: today `gen_ai.provider.name` replaces the first and the other two are gone. They are kept as the names of this format, so a current OpenTelemetry backend needs a mapping for them.
* **Redaction happens in the SDK, before export, on every text.** Card numbers (Luhn checked), emails and phone numbers become `[REDACTED:CARD]`, `[REDACTED:EMAIL]`, `[REDACTED:PHONE]` in the prompt, the completion, the documents, error messages, span names and every other text attribute; `user.id` is exported as a hash. A phone number needs a separator, brackets or a leading `+`, so a plain 10-digit order number or a Unix timestamp stays as it is; about one in ten 13 to 19 digit numbers passes the Luhn check by chance and is masked as a card. The span records how many were masked (`llmobs.redactions.prompt`, `llmobs.redactions.completion`), so the `pii_leak` evaluator still sees that the model produced some, which is what the PII alert is about. The patterns live in `config/evaluators.yaml`, shared with the Python build. They find these three kinds only: names, addresses and other personal data are not recognised.
* **The exporter never blocks the app.** Spans go into a bounded queue (2,048 by default) that drops the oldest span when it is full and counts the drop; a virtual-thread worker sends batches of 100 every second or when a batch is full, and retries connection errors, 429 and 5xx three times with exponential backoff from 200 ms, or after the collector's `Retry-After`. When the collector stays away the worker puts the batch back at the head of the queue and pauses, so an outage costs spans only once the queue is full. A batch the collector finds too large (413) is sent in halves. Another 4xx is not retried and its batch is counted as failed; spans that the collector rejects inside a 200 answer are counted as rejected. Closing the exporter wakes the worker and waits for the batch in flight instead of interrupting it, then flushes the rest. Losing telemetry under pressure is preferred to slowing down or crashing the application.
* **Per-span validation.** A batch with one malformed span is not rejected as a whole: every span is validated separately against the JSON Schema plus a few checks the schema cannot express (end not before start, a span that is not its own parent, token usage on a successful LLM span, no NUL character or half a surrogate pair, no NaN, at most 900,000 bytes for one span), and the response lists each rejected span with its index and reasons. Everything Postgres or Kafka would refuse is refused here, because one such span would otherwise fail its whole batch. Prompt and completion may have 200,000 characters each; the SDK cuts longer texts.
* **Idempotent by `span_id`, at every hop.** The store inserts spans with `ON CONFLICT (span_id) DO NOTHING`, so only spans that are really new get an outbox event; evaluator results are keyed by `(span_id, evaluator)`, alert events by `(alert_id, state)` and offline runs by `run_id`. A retried batch or a redelivered Kafka message adds nothing (measured below: replaying the demo day's spans counted 3,584 duplicates and left `spans` and `eval_results` unchanged).
* **Transactional outbox instead of a direct idempotent send.** The online evaluators must see exactly the spans the store kept. A send after the commit loses the event when the process dies in between, and a send before the commit publishes spans that a failed transaction never stored. So the span row and its `span.ingested` event are written in one transaction, and `OutboxRelay` publishes the outbox in id order with an idempotent producer (`enable.idempotence=true`, `acks=all`), marking rows only after the broker acknowledged them. One relay publishes at a time (a Postgres advisory lock held for one round), so `firing` always reaches the topic before `resolved` however many API replicas run. A message the broker can never take (too large) is marked as failed, counted in `llmobs_outbox_failed_total`, and the relay goes on. Settled rows are deleted after 7 days (`LLMOBS_OUTBOX_RETENTION`). The same outbox carries the alert transitions.
* **Deterministic sampling.** A span is evaluated when `unit(trace_id) < sample_rate` of its route, where `unit()` is a SHA-256 based number in [0, 1). All spans of a trace get the same decision, a replay samples the same spans, and the Python build samples exactly the same ones.
* **Cost from a config table, never guessed.** `config/prices.yaml` gives USD per 1M input and output tokens per model. The model that answered is looked up first, then the requested one. When neither is listed the span gets `cost_usd: null` and increments `llmobs_unpriced_spans_total`; summaries count `unpriced_requests`, so a missing price is visible instead of silently lowering the cost. The prices in that file are illustrative values for the demo, not published rates.
* **Percentiles and rounding are specified.** Latency percentiles are nearest rank, rates are rounded half up to 4 decimals and costs to 8 (`BigDecimal`, not `double`, for cost sums), all written down in `docs/contract.md`, so the two implementations return identical JSON for the same data.
* **The judge must answer strict JSON and is cached by everything it saw.** The rubric prompt asks for `{"score": 1-5, "reason": "..."}`; a malformed reply gets one retry, a second one is recorded as `judge_error`. A provider that fails (429, 5xx, no connection, a cut-off or refused reply) says nothing about the answer: the call is tried 3 times, and if it stays down that span gets no `llm_judge` result (the others are stored, `llmobs_judge_unavailable_total` counts it). Verdicts are cached under a SHA-256 of judge, model, rubric, prompt, completion, documents and whether a refusal was expected (Redis with a 7 day TTL when `REDIS_URL` is set, memory otherwise), and a cache error is a cache miss, never a failed evaluation. The offline stand-in judge scores content-word coverage and says "stand-in" in its verdict.
* **Alerts are a state machine with dedup.** Each rule is `inactive`, `pending` (breached, waiting for `for`), `firing` or `resolved`; a breach that clears while pending goes back to `inactive` without an alert. Transitions to firing and resolved are written with their `alert.v1` event in one transaction, and only if the stored state is still the one the engine read (compare and set), so two API replicas that both run the schedule publish each transition once, and a write that fails is simply tried again a minute later. A partial unique index allows one open alert per rule. Every replica sets `llmobs_alerts_firing` from the stored state. Offline runs sent to a collector (`app.name` `offline-eval`) stay out of the live metrics and alerts.
* **Ingest is rate limited with a shared token bucket.** `redis/token_bucket.lua` keeps one bucket per API key (50 batches per second, burst 100 by default) in Redis, so the limit holds for the whole fleet instead of being multiplied by the number of replicas. The Redis key holds a hash of the API key, never the key. When Redis fails or times out (250 ms), the batch is checked against a local bucket instead of being refused, and Redis is left alone for 5 seconds, so a Redis that hangs does not slow down every request. Without `LLMOBS_API_KEYS` all callers share one bucket.
* **Simulated clocks make the demo reproducible.** The demo day and the offline runs use a simulated clock that the stand-in model advances by its latency, and every random choice is a `unit()` hash of a seed and a counter. The same day therefore gives the same spans, metrics and alert timeline on every run, on Postgres and in memory, and in the Python build; the regression goldens pin that.
* **Profiles from URLs, not flags.** `StoreProfiles` (an `EnvironmentPostProcessor`) turns `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` into the `postgres`, `redis` and `kafka` Spring profiles and their connection properties, including `sslmode`, `rediss://` with `REDIS_CA_CERT`, and the `KAFKA_SECURITY_PROTOCOL` / `KAFKA_SASL_*` settings of a managed broker. The same environment variables work for this build and the Python one, and nothing needs a profile name.
* **Raw HTTP adapters.** The OpenAI Chat Completions and Anthropic Messages adapters are plain `java.net.http` calls behind the `LlmProvider` interface. The judge switches to one of them with `LLMOBS_JUDGE=openai|anthropic` with its API key; an unknown value or a missing key stops the start. The Anthropic request carries no `temperature`, which current models refuse. Tests run them against a mocked transport only; nothing here calls a real model.

## Quick start

Requires JDK 21 and Maven 3.9; the console needs Node 22.

```bash
make test          # mvn -B verify: 151 tests (141 unit, 10 regression)
make demo          # the demo day in memory: reports/demo.json
make gate-good     # three offline runs, then lite-v2 vs pro: the gate passes (exit 0)
make gate-bad      # lite vs pro: the gate fails (the CLI exits 1, so make stops with Error 1)
make run-demo      # API on http://localhost:8080 with the demo day and the offline runs seeded in memory
make ui-install ui-dev   # the console on http://localhost:5173 (second shell), proxying /api/ to :8080
```

Every number below comes from local runs of this code on the committed sample data, with the stand-in model and judge (OpenJDK 21.0.13, Maven 3.9.11).

### The demo day

`java -jar target/llm-eval-observability-toolkit-0.1.0.jar demo --out reports/demo.json` replays one simulated day (`data/scenarios/demo_day.yaml`, 2026-12-01) of 1,440 requests from the three apps through the SDK, with five incidents: an error burst on invoice extraction (09:00 to 09:45), leaked phone numbers in support answers (11:00 to 11:30), a 7x latency spike on support answers (13:00 to 13:45), invented claims that the judge marks down (15:00 to 17:00) and a 12x verbose docs assistant that blows its daily budget (18:00 to 21:00). The alert engine is evaluated once per simulated minute.

```text
requests 1440, spans 3584 (agent 728, chain 344, llm 1440, retrieval 344, tool 728)
apps: support-bot 728 requests, 0 errors; invoice-extractor 368, 7 errors; docs-assistant 344, 0 errors
exporter: sent 3584, dropped 0, rejected 0
wall time: 1.7 s for the whole command, JVM start included (in memory, one run here)
```

Every rule fires once and resolves (17 transitions in total, including pending states that cleared before firing):

| Rule | Severity | Pending | Firing | Resolved |
|------|----------|---------|--------|----------|
| `invoice-error-rate` (error rate > 0.10 over 15m, for 5m) | critical | 09:01 | 09:06 | 09:50 |
| `pii-leak` (PII leaks in 1h > 0) | critical | 11:16 | 11:16 | 12:29 |
| `support-p95-latency` (p95 > 2500 ms over 15m, for 10m) | warning | 13:01 | 13:11 | 13:56 |
| `judge-pass-rate-drop` (judge pass rate 2h vs trailing 12h, drop > 0.15, for 10m) | warning | 15:51 | 16:01 | 17:48 |
| `docs-assistant-daily-budget` (cost > $0.20 per day) | warning | 19:54 | 19:54 | 00:00 next day |

The other transitions: `invoice-error-rate` went pending again at 09:52 and cleared at 09:56, and `judge-pass-rate-drop` was pending from 15:44 to 15:50 before the breach that fired.

Metrics for the whole day (`GET /v1/metrics/summary?window=1d&group_by=route`):

| Route | Requests | Errors | p50 / p95 / p99 ms | Cost USD | Evaluator pass rates (sampled spans) |
|-------|----------|--------|--------------------|----------|--------------------------------------|
| `extract.invoice` | 368 | 7 (0.019) | 434 / 483 / 491 | 0.01046235 | json_schema 1.0, latency_slo 1.0, pii_leak 1.0 (361 evaluated) |
| `rag.answer` | 344 | 0 | 1295 / 3776 / 4682 | 0.2813525 | groundedness 1.0, latency_slo 0.9038, llm_judge 1.0, pii_leak 1.0, refusal 1.0 (156) |
| `support.answer` | 728 | 0 | 1244 / 1609 / 9233 | 0.2493744 | forbidden_content 1.0, latency_slo 0.9658, llm_judge 0.8775, pii_leak 0.9886, refusal 0.9259 (351) |

By model: `standin-lite` 669 requests, 7 errors, p95 512 ms, $0.02045925; `standin-pro` 771 requests, 0 errors, p95 3309 ms, $0.52073. During the latency spike (1h window ending 13:30) the p95 of `standin-pro` is 9667 ms.

### Offline runs and the gate

The dataset `data/datasets/offline_eval.jsonl` has 48 synthetic items, 16 per route (support answer, invoice JSON extraction, RAG answer). `data/variants.yaml` defines three stand-in variants: `pro` (accurate, slower, the baseline), `lite` (cheap and fast, breaks the JSON of about 15 percent of extractions) and `lite-v2` (lite with a fixed extraction prompt, a little terse on support answers). Each run scores every item with the online evaluators plus `reference_match`.

```bash
JAR=target/llm-eval-observability-toolkit-0.1.0.jar
java -jar $JAR evals run --variant pro --out reports/offline_pro.json
java -jar $JAR evals run --variant lite --out reports/offline_lite.json
java -jar $JAR evals run --variant lite-v2 --out reports/offline_lite-v2.json
java -jar $JAR evals gate --baseline reports/offline_pro.json --candidate reports/offline_lite-v2.json   # exit 0
java -jar $JAR evals gate --baseline reports/offline_pro.json --candidate reports/offline_lite.json      # exit 1
```

| Variant | Items passed | json_schema | llm_judge (mean score) | Cost USD (48 items) | p95 ms |
|---------|--------------|-------------|------------------------|---------------------|--------|
| `pro` (baseline) | 48 / 48 (1.0) | 16 / 16 | 32 / 32 (4.5) | 0.02371 | 1478 |
| `lite` | 45 / 48 (0.9375) | 13 / 16 | 32 / 32 (4.5) | 0.001395 | 457 |
| `lite-v2` | 46 / 48 (0.9583) | 16 / 16 | 31 / 32 (4.4063) | 0.0013884 | 475 |

The gate (`config/gate.yaml`) fails when the item pass rate drops by more than 0.05, any evaluator's pass rate by more than 0.10, the cost rises by more than 20 percent or the p95 latency by more than 25 percent. `lite-v2` passes (pass rate -0.0417, judge -0.0312, reference_match -0.0417, cost -94 percent, p95 -68 percent). `lite` fails on `pass_rate` (-0.0625) and `evaluator:json_schema` (-0.1875), even though it is 94 percent cheaper and 69 percent faster: the gate is what keeps the cheaper model from shipping while it still breaks JSON. The gate compares only reports over the same dataset and the same items, and refuses anything else as bad input (exit 2); a cost nobody knows (a model without a price) fails the cost check. With `--collector URL` a run also sends its spans and its report to a running collector, so offline runs show up in the trace explorer (each run as new traces) and on the comparison page (the latest report per variant).

### With Postgres, Redis and Kafka

```bash
export DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/llmobs_java
export REDIS_URL=redis://localhost:6379/14 KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export LLMOBS_API_KEYS=ingest-local-key LLMOBS_ALERTS_ENABLED=false
java -jar target/llm-eval-observability-toolkit-0.1.0.jar                      # API: Flyway, relay, topics
LLMOBS_CONSUMER_ENABLED=true PORT=8081 java -jar target/llm-eval-observability-toolkit-0.1.0.jar   # optional second process
java -jar target/llm-eval-observability-toolkit-0.1.0.jar demo --collector http://localhost:8080 --api-key ingest-local-key
```

Measured here against Postgres 16.16, Redis 7.4.12 and Kafka 3.9.0 on localhost, with one API process (relay and consumer both on) and the CLI demo against it:

```text
start-up: profiles postgres, redis, kafka; Flyway applied 2 migrations; started in 6.5 s
demo day over HTTP: 40.7 s wall (1,440 requests, the exporter flushed every 20 requests,
                    1,440 calls of POST /v1/alerts/evaluate)
exporter: sent 3584, dropped 0, failed 0
Postgres: spans 3584, eval_results 3618, alerts 5, alert_events 10, outbox 3594 (0 unpublished)
report: alert timeline, alerts and 1d metrics by model and route identical to the in-memory run
POST /v1/traces without the API key: 401
```

The 3,594 outbox rows are the 3,584 span events plus 10 alert events (firing and resolved for each of the 5 alerts). Sending the same day's spans again counted `llmobs_spans_duplicate_total` 3584 and left `spans` and `eval_results` unchanged. The three offline runs with `--collector` gave the same numbers as in memory, and `GET /v1/offline/compare?baseline=offline-pro&candidate=offline-lite` returned `passed: false` with the failures `pass_rate` and `evaluator:json_schema`. The API runs with `LLMOBS_ALERTS_ENABLED=false` here because the demo evaluates the alerts at simulated times; for live traffic leave the schedule on.

## Web UI: the console

`frontend/` is a React 19 and TypeScript single-page app built with Vite, TanStack Query and Tailwind. It only talks to the HTTP API (under `/api/`, proxied by Vite in development; the nginx of the image forwards only `/api/v1/` and `/api/readyz`, not `/metrics` or `/actuator`), with four screens:

* **Overview:** requests, error rate, p95 latency, cost and eval pass rate per model or route, for a 5m, 1h or 1d window; the cost says how many requests have no price.
* **Traces:** filters (route, status, minimum latency), the trace list, and a trace page with the span waterfall and the evaluator results of each span.
* **Alerts:** firing, pending and resolved alerts with their values, thresholds and times.
* **Offline runs:** pick a baseline and a candidate, see the gate verdict and the change of pass rate, cost and latency per metric.

```bash
make run-demo                       # API on :8080 with the demo day and offline runs seeded
cd frontend && npm ci && npm run dev   # http://localhost:5173
```

Its 33 tests (Vitest with Testing Library, the API mocked with msw, which fails on any unmocked request) use response bodies trimmed from the seeded service. `npm run build` produced a 379.85 kB bundle (116.48 kB gzip).

## HTTP API

The full contract, including field lists and error codes, is in `docs/contract.md`.

| Method and path | Purpose |
|-----------------|---------|
| `POST /v1/traces` | Ingest a span batch (span.v1); `X-API-Key` required when `LLMOBS_API_KEYS` is set, rate limited per key |
| `GET /v1/traces?route=&app=&model=&status=&min_latency_ms=&limit=` | Recent traces, newest first |
| `GET /v1/traces/{trace_id}` | Span tree, depth first, with offsets and evaluator results |
| `GET /v1/metrics/summary?window=5m\|1h\|1d&group_by=model\|route&end=` | Per group: requests, errors, error rate, p50/p95/p99, tokens, cost, pass rate per evaluator |
| `GET /v1/alerts?state=&rule=` | Alerts, newest first |
| `POST /v1/alerts/evaluate?at=` | Evaluate every rule now or at `at`; returns the transitions |
| `POST /v1/offline/runs`, `GET /v1/offline/runs`, `GET /v1/offline/runs/{run_id}` | Store and read offline run reports |
| `GET /v1/offline/compare?baseline=&candidate=` | The gate verdict between two stored runs |
| `GET /healthz`, `GET /readyz` | Liveness; readiness (the store answers; Redis and the outbox backlog are reported) |
| `GET /metrics` | Prometheus exposition (also at `/actuator/prometheus`) |

Every write endpoint requires the API key when keys are configured. **Reads have no login**: prompts, completions, documents and costs are readable by anyone who reaches the API or the console, and without `LLMOBS_API_KEYS` writes are open too, so keep both inside your network or behind an allow list, as the cloud overlays do. An empty parameter (`?route=`) means no filter. Without `end` the summary ends at the newest live span that is not more than 10 minutes ahead of the server's clock. Every request gets a correlation id (`X-Request-Id`, or a new one) that appears in its log lines and in the outbox event headers. Ingest returns 400 for a body without a `spans` array, 413 above 1,000 spans or 8 MiB (`LLMOBS_MAX_BODY_BYTES`, counted while the body is read), 401 for an unknown key (before the body is read) and 429 with `Retry-After` over the per-key rate. Comparing two runs that cannot be compared is 422.

Prometheus metrics: `llmobs_spans_ingested_total`, `llmobs_spans_rejected_total`, `llmobs_spans_duplicate_total`, `llmobs_unpriced_spans_total`, `llmobs_tokens_total`, `llmobs_cost_usd_total`, `llmobs_llm_latency_seconds` (histogram), `llmobs_eval_results_total`, `llmobs_judge_calls_total`, `llmobs_judge_unavailable_total`, `llmobs_alerts_firing`, `llmobs_outbox_pending`, `llmobs_outbox_failed_total`, `llmobs_ingest_rate_limited_total`, `llmobs_ingest_batch_spans`, plus the JVM, HTTP and Kafka client metrics of Micrometer. The labels stay few: only configured routes, priced models and the first 50 apps get their own, everything else is `other` (stored data keeps the real values). The SDK exporter keeps its own `sent`, `dropped`, `rejected`, `failed` and `retries` counters.

## Data stores

### Postgres: the system of record

Flyway applies `src/main/resources/db/migration/` at start-up (`V1__spans_evals_alerts_outbox.sql`, `V2__outbox_failed_messages.sql`). Tables: `spans` (primary key `span_id`, attributes as JSONB, indexes on trace, end time, and route and app with end time; the window queries read only the columns they need, not the prompts), `eval_results` (primary key `(span_id, evaluator)`), `alerts` (a partial unique index allows one pending or firing alert per rule) and `alert_events` (unique `(alert_id, state)`), `offline_runs` (report as JSONB) and `outbox` (a partial index on unpublished rows). `JdbcStore` and `InMemoryStore` implement the same `Store` interface with the same idempotency, and an integration test runs the demo day on Postgres and compares it with the in-memory golden.

### Redis: shared state

With `REDIS_URL` set (keys under `llmobs-java:`): the ingest token bucket per API key (`redis/token_bucket.lua`, one script call per batch, shared by all API replicas) and the judge verdict cache. Timeouts are short (250 ms command, 500 ms connect) and Redis being down never stops ingest or evaluation: the limiter falls back to a local bucket, the judge is called without the cache, and `/readyz` stays 200 and only reports it. In a password inside `REDIS_URL` or `DATABASE_URL`, write `/` as `%2F`; a `+` may stand as it is. `rediss://` URLs use TLS, and `REDIS_CA_CERT` (PEM text or a file path) adds a CA outside the system trust store.

## Kafka design

### Topics and keys

| Topic | Partitions | Key | Message | Producer | Consumer |
|-------|-----------|-----|---------|----------|----------|
| `llmobs-java.spans.v1` | 3 | `trace_id` | `span.ingested` (`schemas/span.ingested.v1.schema.json`) | outbox relay | group `llmobs-java.online-evals` |
| `llmobs-java.alerts.v1` | 3 | alert fingerprint (the rule) | `alert` (`schemas/alert.v1.schema.json`) | outbox relay | your pager or chat bridge |
| `llmobs-java.online-evals.dlt` | 1 | original key | the original message with error headers | online-evals consumer | an operator |

Keying spans by `trace_id` keeps all spans of a trace on one partition in order; keying alerts by fingerprint keeps the transitions of one rule in order. The API creates the topics at start-up (`KAFKA_CREATE_TOPICS=true`, replication from `KAFKA_REPLICATION_FACTOR`); set it to `false` where topics are managed elsewhere, as on Event Hubs, which also needs `KAFKA_COMPRESSION_TYPE=gzip`. The prefix comes from `KAFKA_TOPIC_PREFIX` (default `llmobs-java`, so this build and the Python one can share a broker).

### Delivery semantics

* **Producer side:** the relay claims unpublished rows in id order, sends them with the idempotent producer, waits for the acknowledgements and only then sets `published_at`. Rows the broker did not acknowledge stay unpublished and are sent on the next round (every 200 ms). A crash between the acknowledgement and the update publishes those rows again: at-least-once, deduplicated downstream.
* **Consumer side:** the online-evals listener has auto commit off and acknowledges each record (`MANUAL_IMMEDIATE`) only after the verdicts are committed to Postgres. While the database is down the record is tried again with growing pauses (up to 10 s) until it can be stored: no attempt is used up and nothing is dead-lettered. A crash before the acknowledgement re-evaluates the span and the keyed insert changes nothing. At-least-once delivery, exactly-once effect in the tables. Listener concurrency is 3, one per partition.
* **Without Kafka** the collector hands new spans to an in-process worker with a bounded queue that runs the same `OnlineEvaluator`; when it falls behind, evaluation is skipped and logged, never ingest, and while the database is down the worker waits with the span in hand.

### Retries, dead letters and poison messages

A record whose evaluation fails for another reason than a database outage is retried by the container's error handler with backoff (3 attempts in total, from 200 ms); after the last failure it goes to `llmobs-java.online-evals.dlt` with the same key and the headers `error`, `attempts`, `original-topic`, `original-partition` and `original-offset`, and its offset is committed so the partition is not blocked. A record with no room left for these headers is cut and marked `truncated`. A record that is not valid JSON or fails its schema throws `PoisonMessageException` and is dead-lettered at once, since retrying cannot fix it. The integration test sends a poison message and checks that it lands in the DLT while the valid spans around it are evaluated.

### Schemas and versioning

Every message has a JSON Schema in `schemas/`, is checked against it before it goes into the outbox and after it is read, and carries the headers `schema-version` and `correlation-id`. A breaking change gets a new topic (`spans.v2`) so old consumers keep working while new ones move over.

### When the broker is down

Ingest keeps working: spans and their events go into Postgres, `llmobs_outbox_pending` grows, and the relay catches up when the broker is back (the producer gives up on a round after `max.block.ms` 2 s and `delivery.timeout.ms` 30 s, so a request thread never waits on Kafka). Online evaluation pauses with it; the alert rules that do not depend on evaluator results keep evaluating, because they read Postgres, not Kafka.

## Run on Docker and Kubernetes

Both images were built here and the whole Compose stack was started once: all services became healthy, the API seeded the demo day and the offline runs, and the console served them through its nginx. The Kubernetes manifests were rendered with `kustomize build` but not applied: there is no cluster in the environment where this README was written.

### Docker Compose

`docker-compose.yml` starts Postgres with pgvector (`localhost:5435`, database `llmobs_java`), Redis 7 (`localhost:6382`), Kafka 3.9.0 (single-node KRaft, `localhost:9095`), a one-shot `kafka-init` that creates the three topics, the API (`localhost:8080`, relay on, the demo day and offline runs seeded into an empty database), the `online-evals` consumer and the console (`localhost:4200`).

```bash
docker compose up --build -d
open http://localhost:4200
docker compose down -v
```

The API image is multi-stage (Maven build, then the JRE with the jar extracted into layers), runs as uid 10001 and has a health check. The console image is a static build served by unprivileged nginx, which proxies `/api/v1/` to the API so the browser talks to one origin.

### Kubernetes

`k8s/base` (9 objects): a ConfigMap, the API Deployment with Service, HorizontalPodAutoscaler and PodDisruptionBudget, the online-evals Deployment with its PodDisruptionBudget, and the console Deployment and Service. Containers run as non-root with a read-only root filesystem and all capabilities dropped; the API has startup, readiness and liveness probes on the Spring Boot health groups (`/actuator/health/readiness` includes the database). `k8s/overlays/local` (18 objects) adds the namespace `llmobs-java`, the Secret, single-node Postgres, Redis and Kafka StatefulSets and a topics Job, for kind. The wall-clock alert schedule is off there, as in Compose, because the demo day is evaluated at its simulated times:

```bash
docker build -t llm-eval-observability-toolkit-java:local .
docker build -t llm-eval-observability-toolkit-java-ui:local frontend
kind create cluster --name llmobs
kind load docker-image llm-eval-observability-toolkit-java:local llm-eval-observability-toolkit-java-ui:local --name llmobs
kubectl apply -k k8s/overlays/local
kubectl -n llmobs-java port-forward svc/llmobs-ui 4200:8080
```

### Run on AWS, Azure or Google Cloud

```text
k8s/overlays/aws    EKS: IRSA, ALB ingress, ExternalSecret from AWS Secrets Manager, RDS (sslmode=require),
                    ElastiCache rediss://, MSK with SASL/SCRAM over TLS                          (14 objects)
k8s/overlays/azure  AKS: workload identity, web app routing ingress, ExternalSecret from Key Vault,
                    Flexible Server (sslmode=require), Azure Cache for Redis rediss://,
                    Event Hubs Kafka endpoint with SASL_SSL PLAIN, topics not created by the app (14 objects)
k8s/overlays/gcp    GKE: Workload Identity, gce ingress with a ManagedCertificate, ExternalSecret from
                    Secret Manager, Cloud SQL through the Auth Proxy, Memorystore with REDIS_CA_CERT,
                    Managed Service for Apache Kafka with SASL/PLAIN                              (18 objects)
```

Each overlay uses the namespace `llmobs-java`, a ServiceAccount named `llm-eval-observability-toolkit` that carries the cloud identity, and syncs the runtime secret (`DATABASE_URL`, `REDIS_URL`, the `KAFKA_*` client settings) and an operator secret (`LLMOBS_API_KEYS`, any provider key) into the Secret `llmobs-secrets`. Kafka topics get replication factor 3. Values that depend on your account are placeholders such as `REPLACE_WITH_REGION`; the comments at the top of each `kustomization.yaml` say where Terraform outputs them. **The API and the console have no login**, so each ingress admits only the address ranges you put in: `inbound-cidrs` on AWS, `whitelist-source-range` on Azure, a Cloud Armor policy on Google Cloud (all `REPLACE_WITH_` placeholders; include the apps that send spans). Put your own access control in front before widening them. The project has to be added to the Terraform projects list with the namespace `llmobs-java` first. Managed Kafka credentials (`KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CA_LOCATION`) are passed to every producer, consumer and admin client and are never logged.

## CLI

```text
java -jar target/llm-eval-observability-toolkit-0.1.0.jar                 the API (collector, queries, relay, alert schedule)
  ... evals run --variant pro|lite|lite-v2 [--dataset F] [--out F] [--collector URL] [--api-key K]
  ... evals gate --baseline F --candidate F [--out F]
  ... demo [--out F] [--collector URL] [--api-key K]
```

Exit codes: 0 ok, 1 gate failed, 2 bad input. The service also ends with 2 when a setting or a rule file is wrong. Without `--collector` everything runs in process on an in-memory store; with it, spans go to the collector through the SDK exporter, offline reports are stored with `POST /v1/offline/runs`, and the demo drives `POST /v1/alerts/evaluate` for every simulated minute.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `DATABASE_URL` | unset (memory) | Postgres, the system of record (`postgresql://user:pass@host:port/db?sslmode=...`) |
| `REDIS_URL`, `REDIS_CA_CERT` | unset (memory) | token bucket, judge cache |
| `REDIS_KEY_PREFIX` | `llmobs-java:` | key prefix |
| `KAFKA_BOOTSTRAP_SERVERS` | unset (in process) | Kafka for span and alert events |
| `KAFKA_TOPIC_PREFIX` | `llmobs-java` | topic and group prefix |
| `KAFKA_REPLICATION_FACTOR`, `KAFKA_CREATE_TOPICS` | `1`, `true` | topic creation at start-up |
| `KAFKA_COMPRESSION_TYPE` | `lz4` | `none`, `gzip`, `snappy`, `lz4` or `zstd`; Event Hubs takes only `gzip` and `none` |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CA_LOCATION` | unset | managed broker settings |
| `LLMOBS_API_KEYS` | unset | comma-separated keys; when set, every write needs `X-API-Key` |
| `LLMOBS_INGEST_RATE`, `LLMOBS_INGEST_BURST` | 50, 100 | ingest batches per second and burst, per key |
| `LLMOBS_MAX_BODY_BYTES` | 8388608 | largest body of a write request |
| `LLMOBS_OUTBOX_RETENTION` | `7d` | settled outbox rows are deleted after this time |
| `LLMOBS_ALERTS_ENABLED` | `true` | evaluate the alert rules every `evaluation_interval_s` (60) |
| `LLMOBS_RELAY_ENABLED`, `LLMOBS_CONSUMER_ENABLED` | `true`, `true` | outbox relay and online-evals consumer in this process (with Kafka) |
| `LLMOBS_SEED_DEMO` | `false` | play the demo day and the offline runs into an empty store at start-up |
| `LLMOBS_JUDGE`, `LLMOBS_JUDGE_MODEL` | `standin`, provider default | `standin`, `openai` or `anthropic`; a real judge needs its key |
| `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL` | unset, the public endpoints | real judge adapters (tested with a mocked transport only) |
| `LLMOBS_HOME` | the packaged copies | folder with `config/` and `data/` to read instead; a file missing there stops the start |
| `PORT` | 8080 | HTTP port |

The rule files are validated when they load, so a typo (an unknown key, a missing field, an unknown evaluator) stops the process at start-up with the file and field named: `config/prices.yaml` (price table), `config/evaluators.yaml` (routes with sample rate, latency SLO, evaluators, output schema, forbidden patterns, judge rubric; PII patterns, refusal phrases, stopwords), `config/alert_rules.yaml`, `config/gate.yaml`.

## Tests

197 tests in total: 141 unit, 10 regression, 13 integration and 33 for the console.

```bash
mvn -B verify                    # 151 tests (141 unit + 10 regression) (make test)
DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/llmobs_java REDIS_URL=redis://localhost:6379/14 \
  KAFKA_BOOTSTRAP_SERVERS=localhost:9092 mvn -B verify -Pintegration   # 13 tests, BUILD SUCCESS (make integration)
cd frontend && npm test          # 33 tests in 7 files (make ui-test)
cd frontend && npm run typecheck && npm run lint && npm run format:check   # clean (make ui-check)
```

* **Unit (141):** `SdkTest` (13: context propagation across nested spans, exceptions, redaction of every text with Luhn and phone rules, texts cut to the limits, hash values and ids equal to the Python build's, the wire batch), `ExporterTest` (12: batching, drop-oldest counting, retries with backoff and `Retry-After`, no retry on 4xx, halves after a 413, a batch kept during an outage, close waiting for the batch in flight but not for a long `Retry-After`, an answer that never ends), `ProvidersTest` (7: both HTTP adapters against a mocked transport, the GenAI attributes of the instrumented client, the stand-in model), `WireCompatTest` (2: a batch from the Python SDK ingests here, and this SDK's batch validates against the shared schema), `IngestTest` (13: per-span validation, spans Postgres or Kafka could not take, pricing and unpriced models, idempotency, the outbox message, metrics and their bounded labels), `EvaluatorsTest` (13: every evaluator, sampling, the judge's strict JSON, retry and `judge_error`, a provider that is down, the cache), `BackgroundEvaluationTest` (4: a store or a judge that is down, a span without a completion, a redelivered span), `AlertEngineTest` (10: the state machine, a pending alert that clears, the minimum request guard, every rule type, two replicas publishing each transition once, a failed write made up for, a slow replica, the gauge on every replica, the alert schema), `QueriesTest` (10: trace list filters, the span tree, a child that starts before its root, cycles and very deep traces, summaries, the default window, nearest-rank percentiles), `OfflineTest` (9: reproducible runs, one trace per item, new traces per collector run, gate pass and fail, different items, unknown costs, bad input), `CliTest` (3: exit codes), `CliAgainstCollectorTest` (3), `ApiTest` (9: every endpoint, API keys, the body limit, NaN in one span of a batch, parameters Postgres could not take, 400/401/404/413/422/429), `KafkaUnitTest` (6: poison detection, the relay marks only acknowledged messages, passes over one that is too large and keeps the order of a key, outages told apart from bad data, the consumer acknowledges after evaluating), `BoundedProbeTest` (2), `RuleFilesTest` (5: typos in every rule file), `StoreProfilesTest` (9), `KafkaSecurityTest` (7), `RedisTlsTest` (4).
* **Regression (10, `RegressionTest`):** goldens in `src/test/resources/golden/` pin the three offline reports, both gate verdicts, the demo day (alert timeline, alerts, metrics by route and by model) and one full trace, compared exactly with this build's goldens and number for number with the Python build's (`golden/python/`); a further three check that the offline reports are unchanged after the demo day has filled the judge cache. Any change in behaviour fails CI. To regenerate this build's goldens after an intended change: `make goldens` (`mvn -B test -Dtest=RegressionTest -Dllmobs.updateGoldens=true`), then review the diff.
* **Integration (13, profile `integration`):** against the real services, each run in its own Postgres schema, Redis key prefix and Kafka topic prefix (under `llmobs-java`), removed afterwards: `PostgresIntegrationTest` (5: ingest is idempotent and queries read Postgres, offline runs are stored and compared, an alert transition is recorded once across two engine replicas, one relay publishes at a time and old outbox rows are deleted, the demo day on Postgres equals the in-memory golden), `RedisIntegrationTest` (4: replicas share one token bucket per key, the judge cache is shared and expires, readiness does not depend on Redis, a Redis that hangs costs one request), `KafkaIntegrationTest` (4: spans flow through the outbox to the online evaluators, poison messages go to the dead-letter topic, a database outage is waited out, a message over the broker's limit does not stop the relay).
* **Console (33, `frontend/src`):** the formatting helpers (5), the API client (5), the query client (3) and the four pages (Overview 4, Traces 6, Alerts 3, Offline runs 7), with data, without data and with API errors.

CI (`.github/workflows/java-llm-eval-observability-toolkit.yml`): `build` (`mvn -B verify`, the three offline runs, the gate, which must pass for `lite-v2` and exit 1 for `lite`, and the demo day), `frontend` (lint, format check, typecheck, tests with a 90% line coverage gate, production build), `integration` (Postgres, Redis and Kafka service containers, all Java tests with `mvn -B verify -Dsurefire.excludedGroups=` and a 90% line coverage gate) and `container` (both images built, the CLI run inside the API image, `docker compose config`, every kustomization rendered); `coverage` publishes the coverage badges.

## Project structure

```text
src/main/java/dev/akdubey/llmobs/
  sdk/          Tracer, Span, Redactor, BatchingHttpExporter, SpanWire; llm/ with the instrumented client,
                the stand-in model and the OpenAI and Anthropic adapters
  ingest/       Collector (validation, pricing, store + outbox), SpanValidator, rate limiters, metrics
  evals/        evaluators, sampler, stand-in and model judges, judge caches, OnlineEvaluator
  query/        metric summaries, trace list, span tree
  alerts/       AlertEngine (state machine), AlertScheduler
  kafka/        topics, OutboxRelay, OnlineEvalsConsumer, DLT handling
  offline/      OfflineRunner and Gate
  demo/         demo day traffic, runner and start-up seeder
  store/        Store interface, InMemoryStore, JdbcStore
  api/          REST controllers, API key guard, body limit, correlation id filter, error handler
  config/       shared rule files, StoreProfiles, Kafka and Redis security
  cli/          evals run, evals gate, demo
src/main/resources/   application*.yml, Flyway migrations, token bucket script
src/test/             unit, regression (goldens) and integration tests
config/, data/, schemas/   shared with the Python build
docs/                 contract.md (shared API and arithmetic), architecture.png
frontend/             React console and its tests
k8s/                  base and overlays local, aws, azure, gcp
Dockerfile, docker-compose.yml, Makefile
```

## Limitations

* The stand-in model and judge are heuristics, not models. The quality numbers above measure the toolkit's plumbing on deliberately injected weaknesses, not any real model.
* The groundedness check is a content-word overlap heuristic; it catches invented facts in the demo but not paraphrased hallucinations.
* Token counts of the stand-in are estimates (marked `llmobs.tokens_estimated`); real adapters report the provider's usage.
* Only the spans of LLM calls are priced and evaluated; tool and retrieval spans are stored and shown but not scored.
* Alert ids are derived from the rule and the start time, and the engine assumes time only moves forward. Replaying the demo day's alert evaluation over a day that was already evaluated (measured here with a second `demo --collector` run against the same database) keeps the first alerts and opens a second one per rule that starts a minute later (5 alerts became 10, 10 alert events became 20). Spans and evaluator results were not affected. Clear `alerts` and `alert_events` before replaying a day.
* Metrics are computed from the stored spans per query; there are no pre-aggregated rollups, which is fine for the demo volume but would need them for high traffic.
* Every API replica evaluates the alert rules on its own schedule; the compare and set dedups the recorded transitions, not the evaluation work.
* There is no login. The API key protects writes only; see the note under HTTP API.
* The SDK always exports the (redacted) prompt, completion and documents of an instrumented call; there is no switch to leave them out, as the Python SDK has.
* The SDK keeps the current span per thread; work handed to another thread has to pass the parent span explicitly.
* The Kubernetes manifests were rendered, not applied (see above).

## Built with AI assistance

Every command and every number in this README (test counts aside) was produced by running the code in this repository locally on the synthetic sample data, with the stand-in model and judge. Postgres 16.16, Redis 7.4.12 and Apache Kafka 3.9.0 ran on localhost for the integration tests and the services walkthrough, and the images and the Compose stack were built and started. Not run here: applying the Kubernetes manifests (no cluster); `kustomize build` was run on them.

## License

MIT, see [LICENSE](LICENSE).
