# Real-time Fraud Decisioning Service

A personal reference implementation of a real-time card fraud decisioning service, built from scratch on synthetic data. A Python pipeline generates a seeded synthetic transaction dataset, trains a logistic regression and exports it as a small JSON file. A Java 21 and Spring Boot 3.4 service loads that file and, for each transaction, checks idempotency, reads online velocity features, scores the transaction under a time budget, applies hard rules and score bands, and returns APPROVE, REVIEW or DECLINE with reason codes. REVIEW decisions go to a manual review queue, every decision is appended to an event log that can rebuild feature state by replay, and the service falls back to rules only when the model fails or is too slow. No real customer data is used; every number below was measured on synthetic data or on a local run of this repository.

## Architecture

![Architecture: one request from client to response](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph Training["Offline training (Python)"]
        GEN["Seeded synthetic data generator"] --> FE["Feature engineering"]
        FE --> TRAIN["Train logistic regression<br/>(gradient boosting for comparison)"]
        TRAIN --> MODEL[("model/fraud_model.json<br/>weights, scaling, threshold,<br/>parity samples")]
        TRAIN --> METRICS["training/metrics.json"]
    end

    CLIENT["Client"] -->|"POST /v1/transactions/score"| API["REST API<br/>(validation)"]
    API --> IDEM{"transactionId<br/>seen before?"}
    IDEM -->|yes| STORED["Return stored decision<br/>Idempotent-Replay: true"]
    IDEM -->|no| FS[("Online feature store<br/>velocity 1h and 24h,<br/>device change, country mismatch")]
    FS --> SCORER["Model scorer<br/>(50 ms budget)"]
    FS --> RULES["Rules engine<br/>hard rules and score bands"]
    SCORER -->|score and reasons| RULES
    SCORER -.->|"error or timeout"| FALLBACK["Rules only fallback<br/>fallbackUsed = true"]
    FALLBACK --> RULES
    RULES --> DECISION["Decision<br/>APPROVE, REVIEW, DECLINE"]
    DECISION -->|REVIEW| QUEUE[("Manual review queue<br/>GET /v1/reviews")]
    DECISION --> LOG[("Append only event log")]
    DECISION --> STATS["GET /v1/stats<br/>counts, p50 and p95"]
    LOG -.->|"POST /v1/admin/replay"| FS
    LOG -.->|"kafka profile"| KAFKA[["Kafka topic<br/>fraud.decisions"]]
    MODEL -->|"loaded at startup,<br/>parity checked"| SCORER
```

</details>

## Design decisions

* **Event time windows.** Velocity features (count and sum over 1h and 24h) are computed against the transaction timestamp, not the wall clock. That makes replay deterministic: clearing the store and re-applying the event log gives back exactly the same state, which the tests assert.
* **The model is a JSON file, not a runtime.** Training exports feature names, scaling means and standard deviations, coefficients, intercept and the chosen threshold. Java computes `sigmoid(intercept + sum(coef * (x - mean) / std))` with no ML library on the JVM. The export also carries six parity samples scored by scikit-learn; the service checks them at startup and in a unit test (measured max absolute error on this build: 5.6e-17).
* **Threshold from validation, not from the test set.** The data is split 60/20/20. The REVIEW threshold is the F1 maximising point on the validation split; the metrics below are on the untouched test split. The DECLINE threshold (0.80) and both hard rules are configuration, because they are policy decisions rather than model outputs.
* **Hard rules always win.** A blocked country or an amount over the limit declines regardless of score. The score is still computed and returned so analysts can see it.
* **Time budget and fallback.** The model call runs on a virtual thread with a configurable budget (`fraud.model.timeout-ms`, default 50). On error or timeout the decision is made by rules only, `score` is null, `fallbackUsed` is true and the reasons say `MODEL_ERROR` or `MODEL_TIMEOUT`. Rules only mode leans towards REVIEW on risky signals because nothing scored the transaction.
* **Idempotency without pinning.** The first request for a `transactionId` places a `CompletableFuture` in a concurrent map with `putIfAbsent` and decides; duplicates (including concurrent ones) wait on that future and get the identical response with header `Idempotent-Replay: true`. An earlier version used `computeIfAbsent`, which holds a monitor while scoring. The local load check exposed it: request virtual threads pinned all carrier threads, the scoring tasks starved and every request fell back on `MODEL_TIMEOUT`. A regression test now runs 2,000 concurrent virtual thread requests and asserts zero fallbacks.
* **Event log as source of truth.** Every decision (and every review resolution) is appended to an in-memory log. With the `kafka` profile each event is also published to Kafka from a single background thread, so a slow or absent broker never adds latency to a decision. A production system would use a transactional outbox here.
* **Pluggable feature store.** `FeatureStore` has an in-memory implementation (default, per account locking) and a Redis one behind the `redis` profile (sorted set of transactions scored by event time, plus a hash with the last device and country). The Redis snapshot and record are two round trips and not atomic; a Lua script would close that gap.
* **Explainable reasons.** Model reasons are the features with the largest positive contribution in log odds (up to three, above 0.25), mapped to codes such as `NEW_DEVICE`, `VELOCITY_1H` or `RISKY_MERCHANT_GIFT_CARDS`.

Deliberately out of scope: authentication on the admin endpoints, persistence of the idempotency store and review queue, currency conversion (amounts are treated as one currency), and model monitoring.

## Quick start

Requirements: Python 3.13, Java 21, Maven 3.9.

```bash
# 1. Train (writes model/fraud_model.json and training/metrics.json; both are committed, so this is optional)
python3 -m pip install -r training/requirements.txt
python3 training/train.py

# 2. Test and run the service (demo profile enables the fault injection endpoint used below)
cd service && mvn -B verify
java -jar target/fraud-decisioning-service-0.1.0.jar --spring.profiles.active=demo
```

Or with make: `make install train test run`, then `make demo` in a second terminal to replay every example below. Docker: `docker compose up --build` (add Redis with `SPRING_PROFILES_ACTIVE=demo,redis docker compose --profile redis up --build`).

### Examples

These are the calls in `scripts/demo.sh`, run against a fresh service; responses are copied from that run (`latencyMs` and timestamps vary).

An ordinary purchase:

```bash
curl -s -X POST localhost:8080/v1/transactions/score -H 'Content-Type: application/json' -d '{
  "transactionId":"tx-1001","accountId":"acct-42","amount":42.50,"currency":"USD",
  "merchantCategory":"grocery","country":"US","deviceId":"dev-a","timestamp":"2026-12-01T14:05:00Z"}'
```
```json
{"transactionId":"tx-1001","decision":"APPROVE","score":0.002124,"reasons":[],"modelVersion":"fraud-lr-1.0.0","latencyMs":2.049,"fallbackUsed":false}
```

Sending the same body again returns the stored decision unchanged, with response header `Idempotent-Replay: true`.

Night time, new device, new country, electronics:

```bash
curl -s -X POST localhost:8080/v1/transactions/score -H 'Content-Type: application/json' -d '{
  "transactionId":"tx-1002","accountId":"acct-42","amount":899.00,"currency":"USD",
  "merchantCategory":"electronics","country":"GB","deviceId":"dev-b","timestamp":"2026-12-02T02:10:00Z"}'
```
```json
{"transactionId":"tx-1002","decision":"REVIEW","score":0.730733,"reasons":["HIGH_AMOUNT","NEW_DEVICE","COUNTRY_MISMATCH"],"modelVersion":"fraud-lr-1.0.0","latencyMs":0.377,"fallbackUsed":false}
```

Fifteen minutes later on yet another device and country, buying gift cards:

```bash
curl -s -X POST localhost:8080/v1/transactions/score -H 'Content-Type: application/json' -d '{
  "transactionId":"tx-1003","accountId":"acct-42","amount":300.00,"currency":"USD",
  "merchantCategory":"gift_cards","country":"FR","deviceId":"dev-d","timestamp":"2026-12-02T02:25:00Z"}'
```
```json
{"transactionId":"tx-1003","decision":"DECLINE","score":0.896543,"reasons":["NEW_DEVICE","COUNTRY_MISMATCH","RISKY_MERCHANT_GIFT_CARDS"],"modelVersion":"fraud-lr-1.0.0","latencyMs":0.345,"fallbackUsed":false}
```

Hard rule (blocked country) declines despite a low score:

```bash
curl -s -X POST localhost:8080/v1/transactions/score -H 'Content-Type: application/json' -d '{
  "transactionId":"tx-1004","accountId":"acct-77","amount":15.00,"currency":"USD",
  "merchantCategory":"grocery","country":"KP","deviceId":"dev-x","timestamp":"2026-12-02T09:00:00Z"}'
```
```json
{"transactionId":"tx-1004","decision":"DECLINE","score":0.001267,"reasons":["BLOCKED_COUNTRY"],"modelVersion":"fraud-lr-1.0.0","latencyMs":0.292,"fallbackUsed":false}
```

Review queue and resolution:

```bash
curl -s 'localhost:8080/v1/reviews?status=PENDING'
curl -s -X POST localhost:8080/v1/reviews/tx-1002/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"DECLINE","note":"customer did not recognise the purchase"}'
```
```json
{"id":"tx-1002","accountId":"acct-42","amount":899.00,"currency":"USD","score":0.730733,"reasons":["HIGH_AMOUNT","NEW_DEVICE","COUNTRY_MISMATCH"],"createdAt":"2026-12-15T06:58:07.713212036Z","status":"RESOLVED","outcome":"DECLINE","note":"customer did not recognise the purchase","resolvedAt":"2026-12-15T06:58:07.783238118Z"}
```

Fallback (demo profile only): make the model exceed its time budget, then fail outright.

```bash
curl -s -X PUT localhost:8080/v1/admin/fault-injection -H 'Content-Type: application/json' -d '{"mode":"SLOW"}'
curl -s -X POST localhost:8080/v1/transactions/score -H 'Content-Type: application/json' -d '{
  "transactionId":"tx-2001","accountId":"acct-90","amount":2600.00,"currency":"USD",
  "merchantCategory":"travel","country":"US","deviceId":"dev-q","timestamp":"2026-12-03T10:00:00Z"}'
curl -s -X PUT localhost:8080/v1/admin/fault-injection -H 'Content-Type: application/json' -d '{"mode":"ERROR"}'
curl -s -X POST localhost:8080/v1/transactions/score -H 'Content-Type: application/json' -d '{
  "transactionId":"tx-2002","accountId":"acct-90","amount":30.00,"currency":"USD",
  "merchantCategory":"restaurant","country":"US","deviceId":"dev-q","timestamp":"2026-12-03T12:00:00Z"}'
curl -s -X PUT localhost:8080/v1/admin/fault-injection -H 'Content-Type: application/json' -d '{"mode":"NONE"}'
```
```json
{"transactionId":"tx-2001","decision":"REVIEW","score":null,"reasons":["MODEL_TIMEOUT","FALLBACK_HIGH_AMOUNT"],"modelVersion":"fraud-lr-1.0.0","latencyMs":50.854,"fallbackUsed":true}
{"transactionId":"tx-2002","decision":"APPROVE","score":null,"reasons":["MODEL_ERROR"],"modelVersion":"fraud-lr-1.0.0","latencyMs":0.66,"fallbackUsed":true}
```

Replay: inspect an account's feature state, rebuild everything from the event log, inspect again.

```bash
curl -s localhost:8080/v1/admin/features/acct-42
curl -s -X POST localhost:8080/v1/admin/replay
curl -s localhost:8080/v1/admin/features/acct-42
```
```json
{"accountId":"acct-42","transactionsRetained":3,"amountRetained":1241.5,"lastDeviceId":"dev-d","lastCountry":"FR","lastSeen":"2026-12-02T02:25:00Z"}
{"eventsReplayed":7,"accountsRebuilt":3,"durationMs":0.234}
{"accountId":"acct-42","transactionsRetained":3,"amountRetained":1241.5,"lastDeviceId":"dev-d","lastCountry":"FR","lastSeen":"2026-12-02T02:25:00Z"}
```

Stats and health:

```bash
curl -s localhost:8080/v1/stats
curl -s localhost:8080/actuator/health
```
```json
{"total":7,"byDecision":{"APPROVE":2,"REVIEW":2,"DECLINE":3},"fallbacks":2,"idempotentReplays":1,"pendingReviews":1,"latencyMs":{"samples":7,"p50":0.377,"p95":50.854,"p99":50.854,"max":50.854},"modelVersion":"fraud-lr-1.0.0","thresholds":{"decline":0.8,"review":0.29737448075813194}}
```

Other endpoints: `GET /v1/admin/events?limit=20` shows the tail of the event log. Invalid requests return an RFC 9457 problem body listing each field error.

## Model metrics (synthetic data)

From `training/metrics.json`: 60,000 synthetic transactions, seed 42, fraud rate 3.02%, held-out test split of 12,000 rows with 362 fraud rows. Precision and recall are at each model's own F1 maximising threshold chosen on the validation split.

| Model (synthetic data, held-out test split) | Exported | Threshold | Precision | Recall | ROC-AUC | PR-AUC |
|---|---|---|---|---|---|---|
| Logistic regression | yes | 0.2974 | 0.6957 | 0.3536 | 0.8805 | 0.4892 |
| Gradient boosting (comparison) | no | 0.1888 | 0.5271 | 0.4033 | 0.8660 | 0.4834 |

These numbers describe how well the models recover patterns planted by `training/fraud_training/data.py`. They say nothing about performance on real transactions. On this data the simpler model ranks as well as the gradient boosting model, which is one reason the logistic regression is the one exported.

## Local load check

`scripts/load_check.py` (standard library only) sends synthetic transactions from a thread pool to a running service, after 500 warm up requests, and reads `/v1/stats` afterwards.

Method: 5,000 requests, 16 concurrent client threads, default profile, client and service on the same 4 vCPU Linux container (Intel Xeon), Java 21, Python 3.13. Measured on one run:

| Measure | Value |
|---|---|
| Throughput seen by the client | 1,381 requests/s |
| Client round trip p50 / p95 / p99 | 10.2 / 23.7 / 31.5 ms |
| In-process decision latency p50 / p95 / p99 (5,500 samples incl. warm up) | 0.17 / 5.95 / 14.8 ms |
| Model fallbacks | 0 |

Caveat: this is a smoke check, not a benchmark. The Python client shares the same four cores with the service and is probably the bottleneck, so throughput is a floor for this machine rather than a capacity figure. The random traffic produces many device and country changes, so its decision mix is not meaningful.

## Tests

```bash
python3 -m pytest -q training/tests     # 6 tests
cd service && mvn -B verify             # 36 tests
```

* Python: export format and array lengths, parity samples against the plain logistic formula, metrics file, rejection of malformed exports, seeded and imbalanced generator, validity of the committed model.
* `RulesEngineTest` (13): blocked country, amount limit, threshold band edges, invalid thresholds, rules only fallback.
* `InMemoryFeatureStoreTest` (5): 1h and 24h windows, device and country flags, account isolation, pruning.
* `LogisticModelScorerTest` (4): Java and scikit-learn parity, feature names, reason codes.
* `DecisionServiceTest` (8): idempotency (sequential and 16 concurrent duplicates), 2,000 concurrent requests with no fallback, fallback when the scorer throws, fallback on timeout, hard rule override, review queue, replay rebuilds feature state.
* `ScoringApiIntegrationTest` (6): controller happy path with idempotent replay header, review resolve (200, 409, 404), blocked country, injected model failure, validation errors, replay, stats and health.

CI (`.github/workflows/ci.yml`) runs the training script and Python tests, and `mvn -B verify` on Java 21.

## Configuration

| Property | Default | Meaning |
|---|---|---|
| `fraud.model.path` | `classpath:model/fraud_model.json` | Model location (`file:` paths work too) |
| `fraud.model.timeout-ms` | `50` | Time budget for one model call |
| `fraud.thresholds.review` | model threshold | Score at which REVIEW starts |
| `fraud.thresholds.decline` | `0.80` | Score at which DECLINE starts |
| `fraud.rules.blocked-countries` | `KP, IR, SY` | Always declined |
| `fraud.rules.max-amount` | `10000` | Amounts above this are declined |
| `fraud.rules.fallback-review-amount` | `2000` | Rules only mode: review above this |
| `fraud.rules.fallback-velocity-1h-limit` | `5` | Rules only mode: review above this many prior transactions in 1h |
| `fraud.admin.fault-injection-enabled` | `false` (`true` in `demo`) | Exposes `/v1/admin/fault-injection` |

Profiles: `demo` (fault injection on), `redis` (Redis feature store, `REDIS_HOST`, `REDIS_PORT`), `kafka` (publish events, `KAFKA_BOOTSTRAP_SERVERS`). The Redis profile was exercised locally against `redis-server`, including replay; the Kafka profile was started without a broker to confirm decisions are unaffected, but has not been run against a live broker.

## Structure

```
.
├── model/fraud_model.json            exported model (shared by training and service)
├── training/
│   ├── train.py                      generate, split, train, evaluate, export
│   ├── fraud_training/               data generator, features, export and validation
│   ├── tests/test_export.py
│   ├── metrics.json
│   └── requirements.txt
├── service/
│   ├── pom.xml
│   ├── Dockerfile                    multi-stage, build context is the repo root
│   └── src/main/java/dev/frauddecisioning/
│       ├── api/                      controllers, request validation, problem responses
│       ├── config/                   properties, wiring, redis and kafka profiles
│       ├── decision/                 DecisionService pipeline and DTOs
│       ├── features/                 FeatureStore, in-memory and Redis
│       ├── model/                    model loading, vectorizer, logistic scorer
│       ├── rules/                    hard rules, score bands, fallback
│       ├── review/                   manual review queue
│       ├── events/                   event log, replay, Kafka sink
│       └── stats/                    counters and latency percentiles
├── scripts/                          demo.sh, load_check.py
├── docker-compose.yml
├── Makefile
└── .github/workflows/ci.yml
```

## Built with AI assistance

This project was developed with Claude Code as a pair programmer: it drafted code, tests and documentation under my direction, and every result above was produced by running the code in this repository.

## License

MIT, see [LICENSE](LICENSE).
