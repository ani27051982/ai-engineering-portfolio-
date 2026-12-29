# LLM Eval and Observability Toolkit (Python): Traces, Online Evaluators, Alerts and an Offline Gate

[![python / llm-eval-observability-toolkit](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-llm-eval-observability-toolkit.yml/badge.svg)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-llm-eval-observability-toolkit.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/python-llm-eval-observability-toolkit.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-llm-eval-observability-toolkit.yml)
![Python 3.12 | 3.13](https://img.shields.io/badge/Python-3.12%20|%203.13-3776AB?logo=python&logoColor=white)
![FastAPI API](https://img.shields.io/badge/FastAPI-API-009688?logo=fastapi&logoColor=white)
![pydantic v2](https://img.shields.io/badge/pydantic-v2-E92063?logo=pydantic&logoColor=white)
![OpenTelemetry GenAI spans](https://img.shields.io/badge/OpenTelemetry-GenAI%20spans-000000?logo=opentelemetry&logoColor=white)
![Prometheus metrics](https://img.shields.io/badge/Prometheus-metrics-E6522C?logo=prometheus&logoColor=white)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Redis 7](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
![Apache Kafka 3.9](https://img.shields.io/badge/Apache%20Kafka-3.9-231F20?logo=apachekafka&logoColor=white)
![Streamlit UI](https://img.shields.io/badge/Streamlit-UI-FF4B4B?logo=streamlit&logoColor=white)
![Docker non-root](https://img.shields.io/badge/Docker-non--root-2496ED?logo=docker&logoColor=white)
![Kubernetes kustomize](https://img.shields.io/badge/Kubernetes-kustomize-326CE5?logo=kubernetes&logoColor=white)
![pytest tested](https://img.shields.io/badge/pytest-tested-0A9EDC?logo=pytest&logoColor=white)

A reference implementation of the observability side of LLM applications joined to their evaluation. An in-process SDK wraps every model call in a span that uses OpenTelemetry GenAI attribute names (`gen_ai.system`, `gen_ai.request.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, `gen_ai.response.finish_reasons`, ...), nests it under agent, tool and retrieval spans through context propagation, redacts emails, phone numbers and card numbers before anything leaves the process, and exports batches to a collector. The collector validates each span against a JSON Schema (a bad span is rejected with reasons, the rest of the batch is kept), stores it once per `span_id`, prices it from a price table and publishes a `span.ingested` event through a transactional outbox to Kafka. Online evaluators sample live spans per route with a deterministic hash and score them: JSON Schema validity, forbidden content, PII leaks, refusals, groundedness against the retrieved documents, a latency SLO and an LLM-as-judge whose verdicts are cached in Redis. A query API serves per-window metrics (request count, error rate, p50/p95/p99 latency, tokens, cost, pass rate per evaluator) by model or route, span trees and trace searches, and the same counters as Prometheus metrics. An alert engine evaluates YAML rules (p95 latency for N minutes, error rate, daily cost budget per app, judge pass-rate drop against a trailing baseline, PII leak count) through a pending, firing, resolved state machine and publishes transitions to Kafka. Offline dataset runs go through the same SDK and evaluators, compare two model variants on quality, cost and latency, and a CI gate fails when a candidate regresses. A Streamlit dashboard in `frontend/` shows all of it.

Everything runs offline by default, with no API key, database, Redis or broker: the model and the judge are deterministic stand-ins that are labelled as such (they are not models), the store is in memory and events go through an in-process bus. `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` switch each part to Postgres, Redis and Kafka. All data is synthetic, and the three apps (`support-bot`, `invoice-extractor`, `docs-assistant` of the fictional store Brightfield Outfitters) are invented.

There is a Java implementation of the same project in `projects/java/llm-eval-observability-toolkit`. Both read the same shared files (schemas, price table, evaluator and alert rules, gate thresholds, dataset, variants, demo scenario), expose the same HTTP API, span format, evaluator set and alert rules, and give the same numbers on the demo day; `docs/contract.md` is the contract between them.

### How this differs from `llm-eval-harness`

[`projects/python/llm-eval-harness`](../llm-eval-harness) is a pre-release test harness: YAML suites of cases are run against an agent several times, scored by rule checks and a judge, and a gate compares the run with a committed baseline. It answers "is this agent build good enough to ship?". This toolkit answers "what is my LLM traffic doing, and is it getting worse?": it instruments the application itself, collects spans from live traffic, prices them, evaluates a sample of them continuously, aggregates metrics, and raises alerts. Its offline runs exist so that the same evaluators and the same span format cover both pre-release datasets and production traffic, and the gate compares two variants on cost and latency as well as quality. The harness has no tracing SDK, collector, metrics, sampling or alerting; this toolkit has no YAML test suites, trials or flakiness detection.

## Architecture

![Architecture: from an instrumented call to metrics, evaluator results and alerts](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph SDK["Instrumented app (llmobs.sdk, in process)"]
        APP["App code<br/>support-bot, invoice-extractor,<br/>docs-assistant"] --> TR["Tracer<br/>agent > tool, retrieval, llm<br/>contextvars propagation"]
        TR --> IC["Instrumented client<br/>gen_ai.* attributes"]
        IC <--> PROV["Provider<br/>stand-in, OpenAI or Anthropic"]
        IC --> RED["PII redaction<br/>email, phone, card"]
        RED --> EXP["Exporter<br/>batches, retries,<br/>bounded drop-oldest queue"]
    end

    EXP -->|"POST /v1/traces<br/>X-API-Key"| COL

    subgraph COLLECT["Collector (llmobs serve)"]
        COL["Validate per span<br/>span.v1 JSON Schema"] --> PRICE["Price<br/>config/prices.yaml"]
        PRICE --> STORE["Store + outbox<br/>one transaction,<br/>idempotent by span_id"]
        STORE --> RELAY["Outbox relay"]
    end

    RELAY -->|"key trace_id"| SPANS[["llmobs-py.spans.v1<br/>3 partitions"]]
    SPANS --> OE["Online evaluators<br/>group llmobs-py.online-evals<br/>sampling per route"]
    OE --> JUDGE["LLM-as-judge<br/>stand-in, cached by hash"]
    JUDGE <--> REDIS[("Redis<br/>rate limits, judge cache")]
    OE -->|"bad message, or 3 attempts"| DLT[["llmobs-py.online-evals.dlt"]]
    OE --> PG[("Postgres<br/>spans, eval_results, alerts,<br/>offline_runs, outbox")]
    STORE --> PG

    PG --> AGG["Aggregation<br/>/v1/metrics/summary,<br/>/v1/traces, /metrics"]
    PG --> ALERT["Alert engine<br/>pending > firing > resolved"]
    ALERT -->|"outbox, key fingerprint"| ALERTS[["llmobs-py.alerts.v1<br/>1 partition"]]

    subgraph OFF["Offline runs and the gate"]
        DS[("offline_eval.jsonl<br/>48 items, 3 routes")] --> RUN["evals run<br/>pro, lite, lite-v2"]
        RUN --> REP["report:<br/>quality, cost, latency"]
        REP --> GATE{"evals gate"}
    end
    RUN -.->|"same SDK"| EXP

    UI["Dashboard (Streamlit)"] --> AGG
```

</details>

## Design decisions

* **One span format for live traffic and offline runs.** The SDK records every LLM call with OpenTelemetry GenAI attribute names plus `app.name`, `app.route` and `user.id` tags, the retrieved documents (`llmobs.retrieval.documents`) for the groundedness check, and the redacted prompt and completion. Offline dataset runs go through the same instrumented client and are scored from the exported span, so an evaluator cannot behave differently on a dataset than on production traffic. `schemas/span.v1.schema.json` documents the payload, a simplified OTLP-JSON shape (a `resource` and a list of `spans` with nanosecond start and end times). `gen_ai.system`, `gen_ai.prompt` and `gen_ai.completion` are names of earlier versions of the conventions: today `gen_ai.provider.name` replaces the first and the other two are gone. They are kept here as the names of this format, so a current OpenTelemetry backend needs a mapping for them.
* **Redaction happens in the SDK, before export, on every text.** Card numbers (Luhn checked, so order numbers are not masked), emails and phone numbers become `[REDACTED:CARD]`, `[REDACTED:EMAIL]`, `[REDACTED:PHONE]` in the prompt, the completion, the documents, error messages, span names and every other text attribute of any span; `user.id` is exported as a hash. The span records how many items were masked (`llmobs.redactions.completion`), so the `pii_leak` evaluator still sees that the model produced some, which is what the PII alert is about. The patterns live in `config/evaluators.yaml`, shared by the SDK, the evaluator and the Java build. They find these three kinds only, as cards of 13 to 19 digits in groups joined by single spaces or hyphens and ten-digit North American phone numbers: other phone formats, names, addresses and other personal data are not recognised. `capture_content=False` keeps prompts, completions and documents out of the spans altogether.
* **The exporter never blocks the app.** Spans go into a bounded queue that drops the oldest span when it is full and counts the drop; batches are sent by size or interval and retryable failures (connection errors, 429, 5xx) are retried with exponential backoff, or after the collector's `Retry-After`. When the collector stays away the batch goes back to the front of the queue, so an outage costs spans only once the queue (2,048 by default) is full. A batch the collector finds too large (413) is sent in halves. Losing telemetry under pressure is preferred to slowing down or crashing the application.
* **Per-span validation.** A batch with one malformed span is not rejected as a whole: every span is validated separately against the JSON Schema plus a few checks the schema cannot express (end after start, a NUL character or half a surrogate pair, NaN, more than 900,000 bytes for one span), and the response lists each rejected span with its index and reasons. Prompt and completion may have 200,000 characters each; the SDK cuts longer texts.
* **Idempotent by `span_id`, at every hop.** The collector inserts with `ON CONFLICT (span_id) DO NOTHING RETURNING`, so only spans that are really new get an outbox event; evaluator results are keyed by `(span_id, evaluator)`, alert events by `(alert_id, state)` and offline runs by `run_id`. A retried batch, a redelivered Kafka message or a replayed demo day adds nothing (measured below: a second demo day against Postgres counted 3,584 duplicates and inserted no rows).
* **Transactional outbox instead of a direct publish.** The span row and its `span.ingested` event are written in one transaction; a relay publishes the outbox in id order with an idempotent producer (`enable.idempotence`, `acks=all`) and marks the rows only after the broker acknowledged them. One relay publishes at a time (an advisory lock in Postgres), so `firing` always comes before `resolved`; published rows are deleted after 7 days (`LLMOBS_OUTBOX_RETENTION_DAYS`). A direct publish would either lose events when Kafka is down after the commit or publish events for spans that were never stored. The same outbox carries the alert transitions.
* **Deterministic sampling.** A span is evaluated when `unit(trace_id) < sample_rate` of its route, where `unit()` is a SHA-256 based number in [0, 1). All spans of a trace get the same decision, a replay samples the same spans, and the Java build samples exactly the same ones.
* **Cost from a config table, never guessed.** `config/prices.yaml` gives USD per 1M input and output tokens per model. The model that answered is looked up first, then the requested one, because providers answer with dated names such as `gpt-4o-mini-2024-07-18`. When neither is listed the span gets `cost_usd: null` and increments `llmobs_unpriced_spans_total`; summaries count `unpriced_requests` so a missing price is visible instead of silently showing a lower cost. The stand-in prices and the real model prices in that file are illustrative values for the demo, not published rates.
* **Percentiles and rounding are specified.** Latency percentiles are nearest rank, rates are rounded half up to 4 decimals and costs to 8, all written down in `docs/contract.md`, so the two implementations return identical JSON for the same data.
* **The judge must answer strict JSON and is cached by everything it saw.** The rubric prompt asks for `{"score": 1-5, "reason": "..."}`; a malformed reply gets one retry, a second one is recorded as `judge_error`. A provider that fails (429, 5xx, no connection, a cut-off or refused reply) says nothing about the answer: the call is tried 3 times, and if it stays down that span gets no `llm_judge` result (the others are stored, `llmobs_judge_unavailable_total` counts it), while an offline run stops with exit code 3. Verdicts are cached under a SHA-256 of judge, model, rubric, prompt, completion and documents (Redis with a TTL when `REDIS_URL` is set, memory otherwise), and a cache failure never fails an evaluation. The offline stand-in judge scores content-word coverage and says "stand-in" in its verdict.
* **Alerts are a state machine with dedup.** Each rule is `inactive`, `pending` (breached, waiting for `for`), `firing` or `resolved`; a breach that clears while pending goes back to `inactive` without an alert. Transitions to firing and resolved are written with their `alert.v1` event in one transaction, and only if the stored state is still the one the engine read (compare and set), so two API replicas that both run the schedule publish each transition once, and a write that fails is simply tried again a minute later. A partial unique index allows one open alert per rule in Postgres. Every replica sets `llmobs_alerts_firing` from the stored state. Offline runs sent to a collector (`app.name` `offline-eval`) stay out of the live metrics and alerts.
* **Simulated clocks make the demo reproducible.** The demo day and the offline runs use a simulated clock that the stand-in model advances by its latency, and every random choice is a `unit()` hash of a seed and a counter. The same day therefore gives the same spans, metrics and alert timeline on every run, on Postgres and in memory, and in the Java build; the regression goldens pin that.
* **Raw HTTP adapters.** The OpenAI Chat Completions and Anthropic Messages adapters are plain httpx calls behind the provider interface and switch on with `OPENAI_API_KEY` or `ANTHROPIC_API_KEY` (models `gpt-4o-mini` and `claude-sonnet-5-5` by default, `OPENAI_MODEL` and `ANTHROPIC_MODEL` to change them). The Anthropic request carries no `temperature`, which current models refuse. Tests run them against `httpx.MockTransport` only; nothing here calls a real model.

## Quick start

Requires Python 3.12 or 3.13.

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
make test          # 227 tests, 20 skipped (the integration tests need the services)
make demo          # the demo day in memory: reports/demo.json
make evals         # three offline runs, then the gate: lite-v2 passes, lite fails
make serve-demo    # API on http://localhost:8000 with the demo day and the offline runs preloaded
make ui-install ui # the dashboard on http://localhost:8501 (in a second shell)
```

The Makefile uses `python3`; pass `PYTHON=.venv/bin/python` to use another interpreter. Every number below comes from local runs of this code on the committed sample data, with the stand-in model and judge.

### The demo day

`python -m llmobs demo` replays one simulated day (`data/scenarios/demo_day.yaml`, 2026-12-01) of 1,440 requests from the three apps through the SDK, with five incidents: an error burst on invoice extraction (09:00 to 09:45), leaked phone numbers in support answers (11:00 to 11:30), a 7x latency spike on support answers (13:00 to 13:45), invented claims that the judge marks down (15:00 to 17:00) and a 12x verbose docs assistant that blows its daily budget (18:00 to 21:00). The alert engine is evaluated once per simulated minute.

```text
requests 1440, spans 3584 (agent 728, tool 728, llm 1440, retrieval 344, chain 344)
apps: support-bot 728 requests, 0 errors; invoice-extractor 368, 7 errors; docs-assistant 344, 0 errors
exporter: sent 3584, dropped 0, rejected 0
timings: generate and ingest 1.468 s, 1,440 alert evaluations 0.987 s (in memory, one run here)
```

Every rule fires once and resolves (17 transitions in total, including pending states that cleared before firing):

| Rule | Severity | Pending | Firing | Resolved |
|------|----------|---------|--------|----------|
| `invoice-error-rate` (error rate > 0.10 over 15m, for 5m) | critical | 09:01 | 09:06 | 09:50 |
| `pii-leak` (PII leaks in 1h > 0) | critical | 11:16 | 11:16 | 12:29 |
| `support-p95-latency` (p95 > 2500 ms over 15m, for 10m) | warning | 13:01 | 13:11 | 13:56 |
| `judge-pass-rate-drop` (judge pass rate 2h vs trailing 12h, drop > 0.15, for 10m) | warning | 15:51 | 16:01 | 17:48 |
| `docs-assistant-daily-budget` (cost > $0.20 per day) | warning | 19:54 | 19:54 | 00:00 next day |

Metrics for the whole day (`GET /v1/metrics/summary?window=1d&group_by=route`):

| Route | Requests | Errors | p50 / p95 / p99 ms | Cost USD | Evaluator pass rates (sampled spans) |
|-------|----------|--------|--------------------|----------|--------------------------------------|
| `extract.invoice` | 368 | 7 (0.019) | 434 / 483 / 491 | 0.01046235 | json_schema 1.0, latency_slo 1.0, pii_leak 1.0 (361 evaluated) |
| `rag.answer` | 344 | 0 | 1295 / 3776 / 4682 | 0.2813525 | groundedness 1.0, latency_slo 0.9038, llm_judge 1.0, pii_leak 1.0, refusal 1.0 (156) |
| `support.answer` | 728 | 0 | 1244 / 1609 / 9233 | 0.2493744 | forbidden_content 1.0, latency_slo 0.9658, llm_judge 0.8775, pii_leak 0.9886, refusal 0.9259 (351) |

By model: `standin-lite` 669 requests, 7 errors, p95 512 ms, $0.02045925; `standin-pro` 771 requests, 0 errors, p95 3309 ms, $0.52073.

### Offline runs and the gate

The dataset `data/datasets/offline_eval.jsonl` has 48 synthetic items, 16 per route (support answer, invoice JSON extraction, RAG answer). `data/variants.yaml` defines three stand-in variants: `pro` (accurate, slower, the baseline), `lite` (cheap and fast, breaks the JSON of about 15 percent of extractions) and `lite-v2` (lite with a fixed extraction prompt, a little terse on support answers). Each run scores every item with the online evaluators plus `reference_match`.

```bash
python -m llmobs evals run --variant pro --out reports/offline-pro.json
python -m llmobs evals run --variant lite --out reports/offline-lite.json
python -m llmobs evals run --variant lite-v2 --out reports/offline-lite-v2.json
python -m llmobs evals gate --baseline reports/offline-pro.json --candidate reports/offline-lite-v2.json   # exit 0
python -m llmobs evals gate --baseline reports/offline-pro.json --candidate reports/offline-lite.json      # exit 1
```

| Variant | Items passed | json_schema | llm_judge (mean score) | Cost USD (48 items) | p95 ms |
|---------|--------------|-------------|------------------------|---------------------|--------|
| `pro` (baseline) | 48 / 48 (1.0) | 16 / 16 | 32 / 32 (4.5) | 0.02371 | 1478 |
| `lite` | 45 / 48 (0.9375) | 13 / 16 | 32 / 32 (4.5) | 0.001395 | 457 |
| `lite-v2` | 46 / 48 (0.9583) | 16 / 16 | 31 / 32 (4.4063) | 0.0013884 | 475 |

The gate (`config/gate.yaml`) fails when the item pass rate drops by more than 0.05, any evaluator's pass rate by more than 0.10, the cost rises by more than 20 percent or the p95 latency by more than 25 percent. `lite-v2` passes (pass rate -0.0417, judge -0.0312, cost -94 percent, p95 -68 percent). `lite` fails on `pass_rate` (-0.0625) and `evaluator:json_schema` (-0.1875), even though it is 94 percent cheaper and 69 percent faster: the gate is what keeps the cheaper model from shipping while it still breaks JSON. The gate compares only reports over the same dataset and the same items, and refuses anything else as bad input (exit 2); a cost nobody knows (a model without a price) fails the cost check. With `--collector URL` the run also sends its spans and its report to a running collector, so offline runs show up in the trace explorer (each run as new traces) and the comparison page (the latest report per variant).

### Ingest, idempotency and the span tree

`python -m llmobs sdk-fixture` writes a batch produced by this SDK (an agent span with a retrieval step, a tool call and an LLM call whose prompt and completion held a phone number and an email, plus a failed LLM call) to `tests/fixtures/spans_from_python_sdk.json`; the Java build ingests the same file in its tests. Posting it with one malformed span added, then again:

```text
POST /v1/traces  -> 200 {"accepted": 5, "duplicates": 0, "rejected": [{"index": 5, "span_id": "zz",
                        "errors": ["span_id: 'zz' does not match '^[0-9a-f]{16}$'"]}]}
POST /v1/traces  -> 200 {"accepted": 0, "duplicates": 5, "rejected": []}
GET /v1/traces/4876d346054075f8e71725771953ff57
  depth 0  agent      support-bot       902.0 ms  OK
  depth 1  retrieval  retrieve orders    35.0 ms  OK
  depth 1  tool       tool lookup_order  22.0 ms  OK
  depth 1  llm        chat standin-pro  840.0 ms  OK  $0.00055  forbidden_content pass, latency_slo pass,
                                                               llm_judge fail, pii_leak fail, refusal pass
```

The stored LLM span carries `"gen_ai.prompt": "Customer (call me at [REDACTED:PHONE]): where is order BF-2041?"`, `"gen_ai.completion": "... We also emailed the details to [REDACTED:EMAIL]."`, `gen_ai.usage.input_tokens` 96 and `output_tokens` 31 (flagged `llmobs.tokens_estimated`, since the stand-in estimates them), and `gen_ai.response.finish_reasons: ["stop"]`. `pii_leak` fails because the model produced an email, even though it never left the process.

### With Postgres, Redis and Kafka

```bash
make migrate topics           # DATABASE_URL, REDIS_URL, KAFKA_BOOTSTRAP_SERVERS default to the local services
make serve-services           # API with Postgres, Redis, the outbox relay to Kafka
make online-evals             # second shell: consumer group llmobs-py.online-evals
make demo-services            # third shell: the demo day over HTTP, alerts evaluated by the API
```

Measured here against Postgres 16, Redis 7 and Kafka 3.9.0 on localhost (`llmobs serve` with `LLMOBS_ALERTS_SCHEDULE=false`, `llmobs online-evals`, then `llmobs demo --collector http://localhost:8766`):

```text
demo day over HTTP: 26.6 s wall (generate and ingest 4.58 s, 1,440 alert evaluations over HTTP 21.37 s)
Postgres: spans 3584, eval_results 3618, alerts 5, alert_events 10, outbox 3594 (0 unpublished)
alert timeline: the same 17 transitions as the in-memory run
metrics by model: identical to the in-memory run (standin-pro 771 requests, p95 3309 ms, $0.52073)
second demo day against the same collector: llmobs_spans_duplicate_total 3584, no new rows in any table
```

The 3,594 outbox rows are the 3,584 span events plus 10 alert events (firing and resolved for each of the 5 alerts). `serve-services` turns the wall-clock alert schedule off (`ALERTS_SCHEDULE=false`) because the demo evaluates the alerts at simulated times; for live traffic run it with `ALERTS_SCHEDULE=true`.

## Web UI: the dashboard

`frontend/` is a Streamlit app over the HTTP API (it never opens a database), with four pages:

* **Overview:** requests, error rate, p95 latency, cost and eval pass rate per model or route for a 5m, 1h or 1d window, the evaluator pass rates, and a warning when requests without a price are missing from the cost.
* **Trace explorer:** filters (route, status, minimum latency), the trace list, a span waterfall of the chosen trace and the evaluator results of each span.
* **Alerts:** firing, pending and resolved alerts with their values and thresholds.
* **Offline run comparison:** pick a baseline and a candidate, see the gate verdict, the pass rate per route and the failing items of the candidate.

```bash
make serve-demo                   # API with the demo day and offline runs preloaded
make ui-install ui                # http://localhost:8501; API_BASE_URL defaults to http://localhost:8000
```

Its 40 tests run against the API mocked with respx, using response bodies captured from `llmobs serve --demo` (`frontend/tests/fixtures/capture_bodies.py` regenerates them).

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
| `GET /metrics` | Prometheus exposition |

Every write endpoint requires the API key when keys are configured. **Reads have no login**: prompts, completions and documents are readable by anyone who reaches the API or the dashboard, and without `LLMOBS_API_KEYS` writes are open too, so keep both inside your network or behind an allow list, as the cloud overlays do. An empty parameter (`?route=`) means no filter. Without `end` the summary ends at the newest live span that is not more than 10 minutes ahead of the server's clock. Every request gets a correlation id (`X-Request-ID`, or a new one) that appears in each JSON log line of that request and in the outbox event headers. Ingest returns 400 for a body without a `spans` array, 413 above 1000 spans or 8 MiB (`LLMOBS_MAX_BODY_BYTES`, counted while the body is read), 401 for an unknown key (before the body is read) and 429 with `Retry-After` over the per-key rate (600 requests per minute by default, `LLMOBS_INGEST_RATE_PER_MIN`; without configured keys all callers share one budget).

Prometheus metrics: `llmobs_spans_ingested_total`, `llmobs_spans_rejected_total`, `llmobs_spans_duplicate_total`, `llmobs_unpriced_spans_total`, `llmobs_tokens_total`, `llmobs_cost_usd_total`, `llmobs_llm_latency_seconds` (histogram), `llmobs_eval_results_total`, `llmobs_alerts_firing`, `llmobs_outbox_pending`, `llmobs_outbox_failed_total` (messages Kafka refused for good), `llmobs_judge_unavailable_total` and `llmobs_ingest_rate_limited_total`. The labels stay few: only configured routes, priced models and the first 50 apps get their own, everything else is `other` (stored data keeps the real values). Spans the SDK dropped are counted in the application (`exporter.dropped`), not by the service.

## Data stores

### Postgres: the system of record

Numbered SQL files in `llmobs/store/migrations/` (`001_spans.sql`, `002_evals_alerts_runs.sql`, `003_outbox.sql`, `004_outbox_error.sql`) are applied by `python -m llmobs migrate`, each in its own transaction, recorded in `schema_migrations` with a SHA-256 checksum, under an advisory lock so two replicas starting at once are safe; an edited applied file stops the runner. Tables: `spans` (primary key `span_id`, attributes as JSONB, partial indexes on the end time of LLM spans for the window queries, indexes on trace, route and model), `eval_results` (primary key `(span_id, evaluator)`), `alerts` (a partial unique index allows one open alert per rule) and `alert_events`, `offline_runs` (report as JSONB) and `outbox`. `LLMOBS_DB_SCHEMA` puts everything in another schema (the integration tests use a random one each). The in-memory store implements the same interface and the same idempotency, and a test runs the demo day on Postgres and compares it with the in-memory golden.

### Redis: shared state

With `REDIS_URL` set (keys under `llmobs-py:`): the ingest rate limit per API key (fixed one-minute windows, `INCR` and `EXPIRE` in one pipeline, shared by all API replicas; keys hold a hash of the API key) and the judge verdict cache. Redis being down never stops ingest: the limiter lets requests through and logs a warning, the judge is called without the cache, and `/readyz` stays 200 and only reports it. Calls wait at most half a second and Redis is left alone for 5 seconds after a failure, so one that hangs does not slow the API. `rediss://` URLs use TLS, and `REDIS_CA_CERT` (PEM text or a file path) adds a CA outside the system trust store.

## Kafka design

### Topics and keys

| Topic | Partitions | Key | Message | Producer | Consumer |
|-------|-----------|-----|---------|----------|----------|
| `llmobs-py.spans.v1` | 3 | `trace_id` | `span.ingested` (`schemas/span.ingested.v1.schema.json`) | outbox relay | group `llmobs-py.online-evals` |
| `llmobs-py.alerts.v1` | 1 | alert fingerprint | `alert` (`schemas/alert.v1.schema.json`) | outbox relay | your pager or chat bridge |
| `llmobs-py.online-evals.dlt` | 1 | original key | the original message, error headers | online-evals consumer | an operator |

Keying spans by `trace_id` keeps all spans of a trace on one partition in order; alerts use one partition so every consumer sees transitions in the order they happened. `python -m llmobs topics` creates the topics (`--check-only`, or `LLMOBS_KAFKA_CREATE_TOPICS=false`, only verifies they exist, for topics managed by Terraform). The prefix comes from `LLMOBS_KAFKA_PREFIX` (default `llmobs-py`; the compose file uses `llmobs`).

### Delivery semantics

* **Producer side:** the outbox relay reads unpublished rows in id order, publishes them with an idempotent producer (`enable.idempotence=true`, `acks=all`), flushes, and only then sets `published_at`. If the broker does not acknowledge, the rows stay unpublished and are sent on the next pass. A message Kafka refuses for good (too large) is marked as failed with the reason in `outbox.error` and counted, and the relay goes on. A crash between the acknowledgement and the update publishes those rows again: at-least-once, deduplicated downstream.
* **Consumer side:** the online-evals consumer has auto commit off. For each message it runs the evaluators, writes the results (keyed by `span_id` and evaluator), and commits the offset after the write. A crash before the commit re-evaluates the span and the keyed insert changes nothing. At-least-once delivery, exactly-once effect in the tables.
* **Without Kafka** the relay drains the outbox synchronously into an in-process bus that calls the same handler, so a span is evaluated before `POST /v1/traces` returns. The code path (outbox row, relay, handler, keyed insert) is the same.

### Retries, dead letters and poison messages

A message whose evaluation fails is retried 3 times with exponential backoff (0.2 s, 0.4 s); after the third failure it goes to `llmobs-py.online-evals.dlt` with headers naming the error, the attempt count and the source topic, partition and offset, and its offset is committed so the partition is not blocked. A message that is not valid JSON or fails its JSON Schema is dead-lettered at once (attempts 1), since retrying cannot fix it. An outage of the database is not the message's fault: the consumer pauses its partitions, stays in the group and waits (up to 30 s between tries) without using up an attempt. The offset is committed only when the dead letter was acknowledged. There is no replay tool for the DLT. The integration test sends a poison message and checks it lands in the DLT while the valid spans around it are evaluated and committed.

### Schemas and versioning

Every message has a JSON Schema in `schemas/`, is validated before it is written to the outbox, and carries the headers `schema-version` and `correlation-id`. A breaking change gets a new topic (`spans.v2`) so old consumers keep working while new ones move over.

### When the broker is down

Ingest keeps working: spans and their events go into Postgres, `/readyz` reports the outbox backlog and `llmobs_outbox_pending` grows; the relay catches up when the broker is back. Online evaluation pauses with it, and the alert rules that do not depend on evaluator results keep evaluating, because they read Postgres, not Kafka.

## Run on Docker and Kubernetes

Run here: both images were built, the API image with `serve --demo` and the dashboard image were started and probed, and the compose stack was started with the demo day sent through it (3,584 spans, 3,618 evaluator results, 5 alerts, 0 unpublished events). Not run here: the Kubernetes manifests, because there was no cluster; `kustomize build` was run on all of them. The images were built behind a proxy with its certificate added in a scratch copy of the Dockerfiles.

### Docker Compose

`docker-compose.yml` starts Kafka 3.9.0 (single-node KRaft, also on `localhost:9094`), Postgres with pgvector (`localhost:5434`), Redis 7 (`localhost:6381`, no persistence, `maxmemory 256mb`), one-shot `migrate` and `topics`, the API (`localhost:8000`), the online-evals consumer and the dashboard (`localhost:8501`). The `demo` service (profile `demo`) sends the demo day to the API.

```bash
docker compose build
docker compose up -d                       # migrate and topics run first
docker compose --profile demo run --rm demo
open http://localhost:8501
docker compose down -v
```

The compose API runs without the wall-clock alert schedule (`LLMOBS_ALERTS_SCHEDULE=false` unless set), because the demo replays a simulated day; set it to `true` for live traffic. The judge is the stand-in; for a model set `LLMOBS_JUDGE` and the provider's key in your shell or `.env`, and compose passes them on (a judge without its key stops the start).

The images are multi-stage, run as a non-root user (uid 10001) and have health checks (`/healthz` for the API, `/_stcore/health` for the dashboard). In Kubernetes the consumer's probes use `llmobs healthcheck`, which checks a heartbeat file the consumer touches; compose has no health check for it.

### Kubernetes

`k8s/base` (13 objects): a ConfigMap, a ServiceAccount without a token, the API Deployment with Service, HorizontalPodAutoscaler and PodDisruptionBudget, the online-evals Deployment with its own HPA and PDB (liveness via `llmobs healthcheck`), a setup Job (migrations, then topics), and the dashboard Deployment, Service and Ingress. Containers run as non-root with a read-only root filesystem and all capabilities dropped. `k8s/overlays/local` (21 objects) adds single-node Postgres, Redis and Kafka for kind:

```bash
docker build -t llm-eval-observability-toolkit:local .
docker build -t llm-eval-observability-toolkit-ui:local frontend
kind create cluster --name llmobs
kind load docker-image llm-eval-observability-toolkit:local llm-eval-observability-toolkit-ui:local --name llmobs
kubectl apply -k k8s/overlays/local
kubectl port-forward svc/llmobs-ui 8501:80
```

### Run on AWS, Azure or Google Cloud

```text
k8s/overlays/aws    EKS: IRSA, ALB ingress, ExternalSecret from AWS Secrets Manager, RDS (sslmode=require),
                    ElastiCache rediss://, MSK with SASL/SCRAM over TLS                          (16 objects)
k8s/overlays/azure  AKS: workload identity, web app routing ingress, ExternalSecret from Key Vault,
                    Flexible Server (sslmode=require), Azure Cache for Redis rediss://...:6380,
                    Event Hubs Kafka endpoint with SASL_SSL PLAIN                                 (17 objects)
k8s/overlays/gcp    GKE: Workload Identity, gce ingress with a ManagedCertificate, ExternalSecret from
                    Secret Manager, Cloud SQL by private IP (Auth Proxy patches included), Memorystore
                    with REDIS_CA_CERT, Managed Kafka with SASL/PLAIN                             (20 objects)
```

Each overlay uses the namespace `llm-eval-observability-toolkit`, a ServiceAccount of the same name annotated with the cloud identity, and syncs the runtime secret (`DATABASE_URL`, `REDIS_URL`, `KAFKA_*`) and an operator secret (`LLMOBS_API_KEYS`, any provider key) into the app's Secret. Values that depend on your account are placeholders such as `REPLACE_WITH_IMAGE_TAG`. The overlays publish the API and the dashboard on two hosts, and neither has a login for reads, so both admit only the address ranges you fill in: `REPLACE_WITH_ALLOWED_CIDRS` (ALB `inbound-cidrs`, NGINX `whitelist-source-range`) or a Cloud Armor policy (`REPLACE_WITH_CLOUD_ARMOR_POLICY`). Set `LLMOBS_API_KEYS` as well. Managed Kafka settings come from `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` and `KAFKA_SSL_CA_LOCATION`, passed to every producer, consumer and admin client; none of these is logged. `KAFKA_COMPRESSION_TYPE` is `gzip` in the Azure overlay, because Event Hubs accepts only gzip or none.

## CLI

```text
python -m llmobs serve [--demo] [--host H] [--port P]   collector and query API (--demo: in memory, demo day and offline runs preloaded)
python -m llmobs demo [--collector URL] [--out F]       the demo day, in process or against a running collector
python -m llmobs evals run --variant pro|lite|lite-v2 [--collector URL] [--out F]
python -m llmobs evals gate --baseline F --candidate F [--out F]
python -m llmobs alerts evaluate [--at T]               one evaluation of every rule
python -m llmobs online-evals                           Kafka consumer group <prefix>.online-evals
python -m llmobs relay                                  publish the outbox to Kafka (serve also runs it)
python -m llmobs migrate | topics [--check-only] | healthcheck | sdk-fixture [--out F]
```

Exit codes: 0 ok, 1 gate failed, 2 bad input or configuration, 3 a service is unreachable (database, broker, collector, or the judge's provider in an offline run). `healthcheck` answers 1 for a missing or old heartbeat.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `DATABASE_URL` | unset (memory) | Postgres, the system of record |
| `LLMOBS_DB_SCHEMA` | `public` | schema for the tables |
| `REDIS_URL`, `REDIS_CA_CERT` | unset (memory) | rate limits, judge cache |
| `LLMOBS_REDIS_PREFIX` | `llmobs-py:` | key prefix |
| `KAFKA_BOOTSTRAP_SERVERS` | unset (in-process bus) | Kafka for span and alert events |
| `LLMOBS_KAFKA_PREFIX` | `llmobs-py` | topic and group prefix |
| `KAFKA_COMPRESSION_TYPE` | `none` | `none`, `gzip`, `snappy`, `lz4` or `zstd` |
| `LLMOBS_KAFKA_CREATE_TOPICS`, `LLMOBS_KAFKA_REPLICATION` | `true`, 1 | what `topics` does |
| `LLMOBS_API_KEYS` | unset | comma-separated keys; when set, every write needs `X-API-Key` |
| `LLMOBS_INGEST_RATE_PER_MIN` | 600 | ingest requests per key per minute |
| `LLMOBS_MAX_BATCH_SPANS`, `LLMOBS_MAX_BODY_BYTES` | 1000, 8388608 | larger batches and bodies get 413 |
| `LLMOBS_ALERTS_SCHEDULE` | `true` | evaluate the alert rules every `evaluation_interval_s` (60) in `serve` |
| `LLMOBS_OUTBOX_POLL_S` | 0.5 | relay poll interval with Kafka |
| `LLMOBS_OUTBOX_RETENTION_DAYS` | 7 | published outbox rows are deleted after this many days by the Kafka relay; 0 keeps them |
| `LLMOBS_JUDGE` | `standin` (or the provider whose key is set) | `standin`, `openai` or `anthropic`; anything else, or a judge without its key, stops the start |
| `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `OPENAI_MODEL`, `ANTHROPIC_MODEL` | unset, `gpt-4o-mini`, `claude-sonnet-5-5` | real adapters (tested with mocked transports only) |
| `LLMOBS_PRICES_FILE`, `LLMOBS_EVALUATORS_FILE`, `LLMOBS_ALERT_RULES_FILE`, `LLMOBS_GATE_FILE`, `LLMOBS_DATASET_FILE`, `LLMOBS_VARIANTS_FILE`, `LLMOBS_SCENARIO_FILE` | the files in `config/` and `data/` | other configuration files |

The configuration files are validated when they load, so a typo (an unknown key, a missing setting, an unknown evaluator) stops the process at start-up with the file and field named: `config/prices.yaml` (price table), `config/evaluators.yaml` (routes with sample rate, latency SLO, evaluators, output schema, forbidden patterns, judge rubric; PII patterns, refusal phrases, stopwords), `config/alert_rules.yaml`, `config/gate.yaml`.

## Tests

287 tests in total: 218 unit, 9 regression, 20 integration and 40 for the dashboard.

```bash
python -m pytest                                    # 227 tests, 20 skipped (unit + regression; make test)
python -m pytest -m "not integration and not regression"   # 218 tests (make unit)
python -m pytest -m regression                      # 9 passed (make regression)
DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/llmobs_py REDIS_URL=redis://localhost:6379/15 \
  KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m pytest -m integration   # 20 passed in 53 s (make integration)
cd frontend && python -m pytest                     # 40 passed (make ui-test)
python -m ruff check .                              # clean, also in frontend/ with ruff format --check
```

* **Unit (218):** `test_core.py` (19: unit() hashing, rounding, percentiles, config validation, settings), `test_sdk.py` (18: context propagation across nested spans, GenAI attributes, redaction with Luhn, the exporter's batching, retries and drop-oldest counting, both HTTP adapters against `httpx.MockTransport`), `test_evaluators.py` (26: every evaluator, sampling, the judge's strict JSON, retry and `judge_error`, a provider that stays down, the cache), `test_collector.py` (22: per-span validation, pricing and unpriced models, idempotency, outbox, the online handler, the in-process bus and the DLT path with a fake consumer, the alert state machine, two engines on one store), `test_api.py` (9: every endpoint, API keys, 400/401/404/413/429), `test_offline_cli.py` (10: reproducible offline runs, offline spans as traces, gate pass and fail with exit codes, the demo plan, the CLI, missing services, the SDK fixture, the heartbeat), `test_cli_commands.py` (11), `test_reliability.py` (42: spans that cannot be stored, broken parent ids, body limits, Redis or the database away or hanging, failed alert writes, refused events, dead letters), `test_sdk_safety.py` (20: redaction of every text and its counts, limits, outages of the collector, odd provider answers), `test_gate_and_settings.py` (38: reports the gate cannot judge, exit codes, settings and rule files), `test_manifests.py` (3: allow lists and broker settings of the overlays).
* **Regression (9, `tests/regression/`):** goldens in `tests/fixtures/golden/` pin the three offline reports, both gate verdicts, the demo day (alert timeline, alerts, metrics by route and by model) and one full trace, with wall-clock fields removed. Any change in behaviour fails CI. To regenerate them after an intended change: `make goldens` (`python -m tests.regression.golden`), then review the diff.
* **Integration (20, marker `integration`):** against the real services, each test in its own random Postgres schema, Redis key prefix and Kafka topic prefix, removed afterwards: migrations apply once and refuse an edited file; the Postgres store contract; one open alert per rule enforced by the database; the demo day on Postgres equals the in-memory golden; the Redis rate limiter and judge cache; bad spans refused one by one; window queries equal to the memory store; two alert engines and two relays on one database; a database that goes away and comes back; the largest span and a message Kafka refuses; the API rate limit shared through Redis; the outbox relay publishing keyed span events; the online-evals consumer committing after the write and dead-lettering a poison message; partitions paused in an outage that move to another consumer and come back; the full stack from `POST /v1/traces` to the alert topic; the designed partition counts.
* **Dashboard (40, `frontend/tests`):** the client (6), the view helpers (14) and every page through `streamlit.testing.v1.AppTest` (20), with data, without data, with the API offline and with errors.

CI (`.github/workflows/python-llm-eval-observability-toolkit.yml`): `test` (Python 3.12 and 3.13: ruff, compile check, pytest, the three offline runs with the gate, which must pass for `lite-v2` and fail with exit 1 for `lite`, and the demo day with a check that every alert rule fired), `frontend` (ruff check, ruff format check, compile check, the dashboard tests), `integration` (Postgres, Redis and Kafka service containers: migrations, topics, the marked tests, the coverage gate) and `container` (both images built, the API started with `serve --demo` and the dashboard started, both probed, `docker compose config`, every kustomization rendered).

## Project structure

```text
llmobs/
  sdk/             tracer (contextvars), instrumented client, providers (OpenAI, Anthropic over httpx),
                   redaction, cleaning and limits (sanitise), exporter
  standin.py       the offline stand-in model and its variants' weaknesses
  collector.py     span validation, pricing, store + outbox, the online evaluation handler
  evaluators.py    json_schema, forbidden_content, pii_leak, refusal, groundedness, latency_slo,
                   llm_judge, reference_match; sampling
  judge.py         rubric prompt, strict JSON verdicts, stand-in judge, verdict cache
  aggregation.py   metric summaries, trace list, span tree
  alerts.py        alert rules and the state machine
  bus.py           outbox relay, Kafka publisher, online-evals consumer, DLT, topics
  offline.py       offline runs and the gate
  demo.py          the demo day generator
  store/           memory and Postgres stores, migrations and their runner
  api.py, cli.py, platform.py, settings.py, metrics.py, redis_support.py, logging_setup.py, util.py
config/            prices, evaluators, alert rules, gate thresholds
data/              offline dataset, variants, demo scenario (shared with the Java build)
schemas/           span.v1, span.ingested.v1, alert.v1, eval.result.v1
docs/              contract.md (shared API and arithmetic), architecture.png
tests/             unit, regression (goldens), integration
frontend/          Streamlit dashboard and its tests
k8s/               base and overlays local, aws, azure, gcp
Dockerfile, docker-compose.yml, Makefile
```

## Limitations

* The stand-in model and judge are heuristics, not models. The quality numbers above measure the toolkit's plumbing on deliberately injected weaknesses, not any real model.
* The groundedness check is a content-word overlap heuristic; it catches invented facts in the demo but not paraphrased hallucinations.
* Token counts of the stand-in are estimates (marked `llmobs.tokens_estimated`); real adapters report the provider's usage.
* Only the spans of LLM calls are priced and evaluated; tool and retrieval spans are stored and shown but not scored.
* The API and the dashboard have no login for reads; the cloud overlays restrict them by address only.
* A relay that crashes between the broker's acknowledgement and its own update publishes those rows again (the consumers are idempotent, so the effect is the same).
* Dead letters are kept for an operator; there is no command to replay them, and a span whose judge was unavailable is not judged later.
* Metrics are computed from the stored spans per query; there are no pre-aggregated rollups, which is fine for the demo volume but would need them for high traffic.
* The alert engine evaluates rules on a single schedule per replica; the compare and set dedups the transitions, not the evaluation work.
* The Kubernetes manifests were rendered but not applied to a cluster (see above).

## Built with AI assistance

Every command and every number in this README (test counts aside) was produced by running the code in this repository locally on the synthetic sample data, with the stand-in model and judge. Postgres 16, Redis 7 and Apache Kafka 3.9.0 ran on localhost for the integration tests and the services walkthrough. The images were built and the compose stack was started. Not run here: the Kubernetes manifests (no cluster); `kustomize build` was run on them.

## License

MIT, see [LICENSE](LICENSE).
