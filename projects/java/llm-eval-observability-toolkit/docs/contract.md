# Shared contract of the Python and Java implementations

Both implementations of llm-eval-observability-toolkit read the same shared files and expose the
same HTTP API, so a span batch, a dashboard or a CI step works against either one.

Shared files (identical copies in both projects):

| File | What it is |
|------|------------|
| `schemas/span.v1.schema.json` | Body of `POST /v1/traces` (span batch) |
| `schemas/span.ingested.v1.schema.json` | Message on `<prefix>.spans.v1` |
| `schemas/alert.v1.schema.json` | Message on `<prefix>.alerts.v1` |
| `schemas/eval.result.v1.schema.json` | One evaluator verdict (store and API) |
| `config/prices.yaml` | Price table, USD per 1M input and output tokens |
| `config/evaluators.yaml` | Routes, sampling, evaluator rules, PII patterns, stand-in judge |
| `config/alert_rules.yaml` | Alert rules and the alert state machine |
| `config/gate.yaml` | Offline regression gate thresholds |
| `data/datasets/offline_eval.jsonl` | 48 synthetic items, 16 per route |
| `data/variants.yaml` | Stand-in model variants, prompt templates, unit() hashing |
| `data/scenarios/demo_day.yaml` | One simulated day of demo traffic with incidents |

## Conventions

* Timestamps in JSON responses are UTC ISO-8601 with milliseconds and a `Z` suffix,
  for example `2026-12-01T13:05:00.120Z`.
* `duration_ms` = (end_time_unix_nano - start_time_unix_nano) / 1e6, rounded half-up to 3 decimals.
* Percentiles are nearest rank: sort ascending, take element `ceil(p / 100 * n) - 1`; null for n = 0.
* Rates (error rate, pass rate) are rounded half-up to 4 decimals; costs to 8 decimals.
* A "request" is a span of kind `llm`. Its model is `gen_ai.request.model`, its route `app.route`,
  its app `app.name` (or the batch resource `service.name` when the span has no `app.name`).
* Deterministic ids (demo and offline runs): with a seed string S and global counters,
  trace n gets `sha256(S + "|trace|" + n)` hex[:32], span m gets `sha256(S + "|span|" + m)` hex[:16],
  counters starting at 0. S is `demo-day` for the demo and `offline-<variant>` for offline runs; an
  offline run that sends its spans to a collector uses `offline-<variant>|<created_at>` (the report's
  `created_at` text), so a second run of a variant is a new set of traces.
  The SDK uses random ids otherwise.
* Attribute names are the OpenTelemetry GenAI names; `gen_ai.system`, `gen_ai.prompt` and
  `gen_ai.completion` are names of earlier versions of those conventions (`gen_ai.provider.name`
  replaced the first, the other two were removed) and are kept here as the names of this format.
* An empty query parameter (`?route=`) means no filter, or the parameter's default.

## HTTP API

| Method and path | Purpose |
|-----------------|---------|
| `POST /v1/traces` | Ingest a span batch (span.v1). Header `X-API-Key` (required when the service has API keys configured; rate limited per key) |
| `GET /v1/traces?route=&app=&model=&status=&min_latency_ms=&limit=` | Recent traces, newest first, `limit` default 50, max 500 |
| `GET /v1/traces/{trace_id}` | One trace: spans in depth-first order with depth, offsets and their evaluator results |
| `GET /v1/metrics/summary?window=5m\|1h\|1d&group_by=model\|route&end=` | Per group: requests, errors, error rate, p50/p95/p99 latency, tokens, cost, eval pass rate per evaluator |
| `GET /v1/alerts?state=&rule=` | Alerts (pending, firing, resolved), newest first |
| `POST /v1/alerts/evaluate?at=` | Evaluate every rule now (or at `at`); returns the transitions |
| `POST /v1/offline/runs` | Store an offline run report (body: the report) |
| `GET /v1/offline/runs` | Offline run summaries |
| `GET /v1/offline/runs/{run_id}` | One offline run report |
| `GET /v1/offline/compare?baseline=&candidate=` | The gate verdict between two stored runs |
| `GET /healthz`, `GET /readyz` | Liveness; readiness (only the store decides; Redis and the outbox backlog are reported) |
| `GET /metrics` | Prometheus exposition |

### POST /v1/traces

* 200 `{"accepted": 3, "duplicates": 1, "rejected": [{"index": 4, "span_id": "…", "errors": ["…"]}]}`.
  Accepted spans are stored once per `span_id`; a span whose `span_id` is already stored counts as a
  duplicate and changes nothing. Error texts are human readable and may differ between implementations.
* 400 when the body is not a JSON object with a `spans` array; 413 with more than 1000 spans or a
  body over 8,388,608 bytes (8 MiB, chunked bodies are counted too); 401 for an unknown API key,
  answered before the body is read; 429 with `Retry-After` (seconds) when the key is over its rate.
  Without configured keys all callers share one rate limit.
* A span is refused on its own, with a reason, when it breaks `span.v1` (prompt and completion at most
  200,000 characters each, at most 64 retrieved documents of 8,192 characters, token counts at most
  1,000,000,000, times at most 2^63 - 1), holds a NUL character, an unpaired surrogate or a number
  that is not finite, or is larger than 900,000 bytes as compact JSON in UTF-8. The SDKs cut texts to
  these limits (and `status.message` to 1024, `name` to 256 characters) after redaction, and answer a
  413 by sending the batch in two halves.

### GET /v1/traces

`{"traces": [{"trace_id", "root_span_id", "name", "kind", "app", "route", "status", "start_time",
"duration_ms", "span_count", "cost_usd", "models": [...]}]}`. `status` is `ERROR` when any span of the
trace has status ERROR, otherwise `OK`. `route`, `app`, `model` filters match any span of the trace.
`min_latency_ms` compares with the trace duration (root span; latest end minus earliest start if
there is no root). `cost_usd` sums the priced spans (null when none is priced). When a trace has no
span without a parent, `root_span_id` is null and the name, kind, app and route are those of the
earliest span whose parent is not stored, or of the earliest span when the parents form a cycle.

### GET /v1/traces/{trace_id}

`{"trace_id", "start_time", "duration_ms", "status", "cost_usd", "spans": [{"span_id",
"parent_span_id", "name", "kind", "depth", "offset_ms", "start_time", "end_time", "duration_ms",
"status", "status_message", "app", "route", "model", "input_tokens", "output_tokens", "cost_usd",
"attributes": {...}, "evals": [eval.result]}]}`. Spans are depth-first, children by start time.
Every stored span appears exactly once: a span that no root leads to (its parents form a cycle) is
listed as an extra root, the earliest one first. 404 when the trace is unknown.

### GET /v1/metrics/summary

`end` defaults to the end time of the newest stored span that is not more than 10 minutes in the
future of the server's clock (so the demo day can be browsed and one client with a wrong clock does
not empty the page), or to now when there is none; window (end - window, end]. Spans and results of
app `offline-eval` are left out, also when the default end is chosen. Response:

```json
{"window": "1h", "group_by": "model", "start": "…", "end": "…",
 "groups": [{"key": "standin-pro", "requests": 40, "errors": 0, "error_rate": 0.0,
   "latency_ms": {"p50": 1180.0, "p95": 1402.0, "p99": 1450.0},
   "input_tokens": 4000, "output_tokens": 1500, "cost_usd": 0.025, "unpriced_requests": 0,
   "evals": {"llm_judge": {"total": 10, "passed": 9, "pass_rate": 0.9}}}]}
```

Groups are sorted by key; spans without the grouping attribute fall in key `"(none)"`. Evaluator
results are attributed to a window by the end time of the span they evaluated.

### Alerts

`{"alerts": [{"alert_id", "rule", "type", "fingerprint", "severity", "state", "value",
"threshold", "labels", "started_at", "fired_at", "resolved_at", "last_evaluated_at", "summary"}]}`.
`POST /v1/alerts/evaluate` answers `{"evaluated_at", "transitions": [{"rule", "from", "to", "value"}]}`.

### Offline reports and the gate

Report: `{"run_id": "offline-<variant>", "dataset", "variant", "model", "created_at", "summary",
"by_route": {route: summary}, "items": [{"id", "route", "passed", "latency_ms", "input_tokens",
"output_tokens", "cost_usd", "trace_id", "completion", "results": [{"evaluator", "passed", "score",
"reason"}]}]}` with summary `{"items", "items_passed", "pass_rate", "evaluators": {name: {"total",
"passed", "pass_rate"}}, "judge_mean_score", "cost_usd", "input_tokens", "output_tokens",
"latency_ms": {"p50", "p95", "p99"}}`.

Every number of the summary is over all items; `cost_usd` is null when the cost of any item is null.

Gate: `{"passed", "baseline", "candidate", "checks": [{"name", "baseline", "candidate", "change",
"limit", "passed"}], "failures": [...]}`; check names `pass_rate`, `evaluator:<name>`, `cost_usd`,
`latency_p95_ms`. CLI exit codes: 0 pass, 1 gate failed, 2 bad input (HTTP 422). Bad input is: a
different `dataset`; different item ids (for a report without ids: a different item count); a report
without a numeric `summary.items`, `summary.pass_rate`, `summary.evaluators.*.pass_rate` or
`summary.latency_ms.p95`, or without the key `summary.cost_usd`.

## Kafka

| Topic | Key | Producer | Consumer |
|-------|-----|----------|----------|
| `<prefix>.spans.v1` | trace_id | outbox relay (collector) | group `<prefix>.online-evals` |
| `<prefix>.alerts.v1` | fingerprint | outbox relay (alert engine) | notification systems |
| `<prefix>.online-evals.dlt` | trace_id | online-evals consumer after 3 failed attempts, or at once for a message that is not JSON or breaks its schema | operators |

Prefix: `llmobs-py` (Python), the Java project uses its own. Headers: `schema-version`,
`correlation-id`; DLT records add `error`, `attempts` (the real number: 1 for a message that is not
JSON or breaks its schema), `original-topic`, `original-partition`, `original-offset`. An outage of the
database is waited out (no attempt used up, no dead letter), and an offset is committed only after the
results, or the dead letter, are written. One relay publishes the outbox at a time, in id order; a
message Kafka refuses for good (too large) is marked as failed and counted, and the relay goes on.

## Prometheus metrics

`llmobs_spans_ingested_total{app,route,model,status}`, `llmobs_spans_rejected_total`,
`llmobs_spans_duplicate_total`, `llmobs_llm_latency_seconds{route,model}` (histogram),
`llmobs_tokens_total{model,direction}`, `llmobs_cost_usd_total{app,model}`,
`llmobs_unpriced_spans_total{model}`, `llmobs_eval_results_total{evaluator,result}`,
`llmobs_alerts_firing{rule}` (set on every replica after every evaluation from the stored state),
`llmobs_ingest_rate_limited_total`, `llmobs_outbox_pending`, `llmobs_outbox_failed_total` (messages
Kafka refused for good), `llmobs_judge_unavailable_total` (spans without a judge result because the
provider stayed down).

The label values stay few: `route` only with a name from `evaluators.yaml`, `model` only with a name
from `prices.yaml`, `app` for the first 50 names seen; every other value is counted as `other` (a
missing one as an empty label). Stored data and the API keep the real values. Counters count spans and
results that were really stored, so a repeated batch or a redelivered message changes only
`llmobs_spans_duplicate_total`.

## Clarifications (added after READY, see data/CHANGES.txt)

These pin down details the config comments leave open, so both implementations give the same
verdicts, alerts and report numbers.

* **Which spans are evaluated online.** Spans of kind `llm` with an `app.route` and a status other
  than `ERROR` (an errored call has no completion). Sampling is per trace as in evaluators.yaml.
  A span without `gen_ai.completion` (content capture is off) gets only `latency_slo`, and `pii_leak`
  when `llmobs.redactions.completion` is present.
* **Which model is priced.** The response model's price, else the requested model's, else `cost_usd`
  is null and `llmobs_unpriced_spans_total` counts the span once.
* **Evaluators read the stored span.** Online and offline, evaluators read the span attributes as
  exported by the SDK (prompt and completion already redacted), so an offline run and live traffic
  are judged on the same data.
* **Scores.** `json_schema`: null. `forbidden_content`: number of patterns that matched (passes at
  0). `reference_match`: null. `pii_leak`, `refusal`, `groundedness`, `latency_slo`, `llm_judge`:
  as in evaluators.yaml. Reason texts are human readable and may differ between implementations.
* **Stand-in judge arithmetic.** `1 + floor(4 * coverage + 0.5)` is computed in integers as
  `1 + floor((8 * |C & S| + |C|) / (2 * |C|))` so no floating point rounding can differ.
* **reference_match with empty lists.** An item whose `expected.must_include` is an empty list and
  that has no `expected.fields` counts as "neither" (passes when the refusal evaluator passes).
* **Offline run spans.** One trace per item with one `llm` span named `chat <model>`, tags
  `app.name = offline-eval`, `app.route = item.route`, `llmobs.run_id`, `llmobs.variant`;
  `rag.answer` items attach `llmobs.retrieval.documents` (the item's context, possibly empty).
  A simulated clock starts at the wall-clock time the run starts; each item starts when the
  previous one ended. Item ids, trace ids (seed `offline-<variant>`, without a collector) and every
  number except `created_at` and the span timestamps are reproducible.
* **Offline spans and live numbers.** Spans of app `offline-eval`, and their evaluator results, are
  left out of `GET /v1/metrics/summary` and of every alert rule that does not select that app. The
  trace endpoints show them.
* **Gate arithmetic.** For `pass_rate` and `evaluator:<name>` (every evaluator in the baseline
  summary except `latency_slo`), `change = candidate - baseline` and the check passes when
  `-change <= limit`. For `cost_usd` and `latency_p95_ms`, `change = candidate / baseline - 1`
  (0 when the baseline is the number 0) and the check passes when `change <= limit`. When the cost of
  either report is null (a model without a price), `change` is null and the check fails. Every change is rounded
  half-up to 4 decimals before the comparison. `failures` lists the names of the failed checks.
* **Alerts.** `alert_id = sha256(rule + "|" + started_at)` hex[:32], `started_at` being the ISO
  time the condition first became true (pending_since, or the firing time for `for: 0m`).
  `value` is the measured value at the last evaluation: p95 ms (3 decimals), error rate (4),
  cost (8), the pass-rate drop baseline minus window (4), the PII leak count; null when a rule
  lacks min_requests or min_samples (then the condition is false). A transition is written only if
  the stored state is still the one the engine read; otherwise nothing is published or reported and
  the next evaluation goes on from the stored state. `threshold` is threshold_ms,
  threshold, budget_usd, max_drop or threshold. `labels` holds the rule's selectors (app, route,
  model, evaluator). A pending alert that goes back to inactive is removed. `GET /v1/alerts`
  orders by started_at descending, then rule.
* **Demo order.** The demo generates and ingests every request of the day first, then evaluates
  the alert rules at every simulated minute 00:01 ... 24:00; every query looks only at spans and
  results whose span end time is <= T, so the result does not depend on ingest timing.
* **User ids.** The SDK exports `user.id` as the first 16 hex characters of SHA-256 of the raw id, on
  every kind of span (a value that already has that form is left as it is).
* **Redaction at export.** Every string and string list attribute, `status.message` and the span name
  are redacted, except the ids (`user.id`, `llmobs.run_id`) and `gen_ai.system`,
  `gen_ai.operation.name`, `gen_ai.request.model`, `gen_ai.response.model` and
  `gen_ai.response.finish_reasons`. With content capture off, `gen_ai.prompt`, `gen_ai.completion` and
  `llmobs.retrieval.documents` are not exported on any span.
* **Cost of a call without usage.** An `llm` span of a priced model with no `gen_ai.usage.*`
  (a failed call) costs 0 tokens, so `cost_usd` is 0, not null. `cost_usd` of a metrics group or
  a trace is null only when none of its llm spans is priced.
* **Daily cost window.** `(00:00 UTC of T's day, T]`, like every other window half-open on the
  left; at exactly 24:00 the new day's window is empty, so a daily budget alert resolves at
  midnight.
* **Pass-rate drop value.** Rates are compared unrounded; the reported value is rounded.
* **Write endpoints and API keys.** When the service has API keys configured, every write endpoint
  (`POST /v1/traces`, `POST /v1/alerts/evaluate`, `POST /v1/offline/runs`) needs a configured
  `X-API-Key` and answers 401 otherwise; only `POST /v1/traces` is rate limited. Reads stay open:
  the API has no login, so do not publish it without an allow list in front.
