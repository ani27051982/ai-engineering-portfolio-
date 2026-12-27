# Model Serving Gateway: Shadow Testing, Canary Releases, Promotion and Rollback

[![python / model-serving-canary-shadow](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-model-serving-canary-shadow.yml/badge.svg?branch=main)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-model-serving-canary-shadow.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/python-model-serving-canary-shadow.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-model-serving-canary-shadow.yml)
![Python](https://img.shields.io/badge/Python-3.12%20%7C%203.13-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-API-009688?logo=fastapi&logoColor=white)
![Scikit-learn](https://img.shields.io/badge/Scikit--learn-ML-F7931E?logo=scikitlearn&logoColor=white)
![MLflow](https://img.shields.io/badge/MLflow-Model%20Registry-0194E2?logo=mlflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Web%20UI-FF4B4B?logo=streamlit&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Event%20Streaming-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Postgres-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Cache-DC382D?logo=redis&logoColor=white)
![Pytest](https://img.shields.io/badge/Pytest-Automated%20Testing-0A9EDC?logo=pytest&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Manifests-326CE5?logo=kubernetes&logoColor=white)

A reference implementation of a model serving gateway that releases new model versions safely. A FastAPI router serves a production model, can score a candidate in shadow mode (logged, never returned) or send it a stable, hash based share of traffic as a canary, compares the two versions online (agreement, probability delta, latency, errors), promotes the candidate only when configurable gates pass, and rolls back to the previous production version in one call.

The gateway runs in two modes. With no external services it is one process with a local file registry and an in-memory prediction log, which is how the offline tests and `make run` work. With `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` set, any number of stateless gateway replicas share one system: PostgreSQL holds the model registry, the release audit trail and the prediction log; Redis holds the router state (candidate, mode, canary percent) and a release lock, with pub/sub so an admin change reaches every replica at once; every prediction is published to Kafka and a consumer group writes it to Postgres, so the comparison report is computed in SQL over the traffic of all replicas. Promotions and rollbacks are published to a releases topic. MLflow can still be used as the registry. A Streamlit web UI, Release Control, shows the router state, the live traffic split and the comparison metrics, lists the registered versions with their stage, and runs the promote and rollback actions through the same admin API (see [Web UI](#web-ui)). It is built from scratch as a compact, runnable version of a common ML release workflow.

## Architecture

![Architecture: gateway replicas, Redis router state, Kafka prediction log, Postgres registry and log](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph PIPE["Training pipeline: make pipeline, Airflow DAG or seed job"]
        TR["train"] --> RG["register"] --> SH["start shadow"]
    end

    OP["Operator"] --> UI["Release Control UI (Streamlit)<br/>overview, canary and shadow,<br/>model versions, playground"]
    UI -->|"HTTP /admin/*, /predict<br/>X-Admin-Token from the session"| GW
    CL["Client"] -->|"POST /predict"| GW["Gateway replicas gw-a, gw-b, ...<br/>mode: off, shadow, canary"]
    SH -->|"POST /admin/router on any replica"| GW
    GW <-->|"router state, cached 2 s<br/>pub/sub invalidation, release lock"| RD[("Redis DB 3<br/>msg:router:*, msg:lock:*")]
    GW -->|"serves response"| PROD["Production model"]
    GW -.->|"shadow copy, logged only"| CAND["Candidate model"]
    GW -->|"canary share by hash of request id"| CAND

    PROD -->|"prediction.logged"| KP[["model-serving.predictions<br/>6 partitions, key = request id"]]
    CAND -->|"prediction.logged"| KP
    KP --> LC["Log consumer group<br/>python -m app.log_consumer"]
    LC -->|"invalid records"| DLQ[["model-serving.predictions.dlq"]]
    LC -->|"insert, ON CONFLICT DO NOTHING,<br/>then commit offsets"| PG[("PostgreSQL model_serving<br/>registry, audit, prediction_log")]

    RG --> PG
    PG -->|"load versions"| GW
    PG -->|"SQL report"| CMP["/admin/compare<br/>agreement, probability delta,<br/>latency p50 and p95, errors"]
    CMP --> GATE{"Promotion gates"}
    GATE -->|"pass"| PROMO["POST /admin/promote<br/>under the release lock"]
    GATE -->|"fail"| BLOCK["409 blocked"]
    PROMO -->|"set production, audit row"| PG
    RB["POST /admin/rollback"] -->|"restore previous production"| PG
    PROMO -->|"model.promoted"| KR[["model-serving.releases<br/>key = model name"]]
    RB -->|"model.rolled_back"| KR
```

</details>

### Request flow

| Mode | Who serves the caller | What else happens | `route` in the response |
|------|-----------------------|-------------------|-------------------------|
| `off` | production | nothing | `production` |
| `shadow` | production | candidate scores a copy after the response is built; result is logged only | `shadow` |
| `canary` | candidate for `canary_percent` of routing keys, production for the rest | with `CANARY_MIRROR=true` (default) the other version also scores a copy so comparisons stay paired | `canary` or `production` |

## Design decisions

* **Sticky, hash based canary split.** The routing key is the `X-Request-ID` header (or `request_id` in the body, or a generated id). It is hashed with SHA-256 into 10,000 buckets, so a caller always lands on the same version, the split has 0.01 percent resolution, and raising the percentage only adds callers to the canary; nobody flips back and forth.
* **Shadow work never touches the response.** The candidate's copy runs as a FastAPI background task after the response has been built. Its exceptions are caught, counted and logged. Tests assert that a candidate which inverts every probability, or raises on every call, leaves the returned results byte for byte unchanged.
* **Paired comparisons.** Agreement and probability delta are computed only over requests that both versions scored, matched by request id. Mirroring in canary mode keeps that true outside shadow mode too.
* **Gates combine online and offline evidence.** Promotion needs a minimum number of paired samples, a minimum agreement rate, a maximum candidate error rate, a maximum mean probability delta, and a held out ROC AUC that is not worse than production's by more than a margin (read from the registry). A failed promotion returns HTTP 409 with every check and its value.
* **Registry is the source of truth for production.** Promotion moves the `production` pointer and pushes the old version onto a history stack, so rollback is a single pointer move that needs no retraining or redeploy. In Postgres both happen in one transaction with a row in `model_release_audit` that records who did it and the gate evidence. The production version in Redis is only a cache: every Redis read reconciles it with the registry, so a promotion made by the training pipeline or by hand in SQL is picked up too.
* **Pluggable registry.** The gateway depends on a `ModelRegistry` protocol. `LocalFileRegistry` needs nothing beyond joblib; `PostgresRegistry` stores versions, metrics (JSONB) and the artifact (bytea, or a file under `ARTIFACT_DIR` with its SHA-256) and is used when `DATABASE_URL` is set; `MlflowRegistry` maps the same operations onto MLflow versions, the `production` alias and a history tag, and is used only when `mlflow` is importable and `MLFLOW_TRACKING_URI` is set. `REGISTRY_BACKEND` forces one of them.
* **Admin API is opt in.** Admin endpoints require `X-Admin-Token`, compared in constant time. If `ADMIN_TOKEN` is not set they return 503 instead of running unprotected.
* **Stateless replicas, shared state.** (This replaces the earlier "deliberately single process" design.) A replica keeps only caches. Router state lives in one Redis key per model; a replica reads it through a 2 second local cache, and every write is followed by a pub/sub message on which all replicas drop their cache, so a change made on one replica is seen by the next request on any other. Promote, rollback, router changes and comparison resets take a Redis lock (SET NX PX with a random token, released by a compare and delete script), so two admins cannot promote and roll back at the same time; the loser gets HTTP 409.
* **Comparison windows instead of clearing a log.** Each router state carries a `window_id`. Every prediction record is tagged with the window it was made in, and `/admin/compare` reports on the current window only. Changing the candidate, promoting, rolling back and `/admin/compare/reset` start a new window; nothing is deleted, so old windows stay in Postgres for later analysis.
* **One record per request id per window and version.** The log is unique on `(model_name, window_id, request_id, version)`. That is what makes the Kafka consumer idempotent, and it also means a caller who sends the same request id twice in one window is counted once. The traffic script reuses the request ids `caller-0` to `caller-299`, so in a local run canary traffic sent in the same window as the shadow phase was skipped as duplicates; the shared demo below therefore starts the canary phase with `/admin/compare/reset`.
* **Kafka is off the request path.** The producer is asynchronous with a bounded local queue: `/predict` never waits for the broker. If the queue is full the record is dropped and counted rather than slowing callers. The log is evidence for a release decision, not a ledger, and the gates require a minimum number of paired samples, so a few lost records delay a promotion rather than corrupt it. Without Kafka but with `DATABASE_URL`, a background writer in each replica inserts the records into Postgres directly (`PREDICTION_LOG=postgres`, same table, same report).
* **Offline mode is unchanged.** With none of the service variables set, the router state lives in memory plus `router_state.json`, the registry is local files and the log is in memory, exactly as before. All 59 original tests run in that mode.

## Quick start

Requires Python 3.12 or 3.13.

```bash
make install          # pip install -r requirements-dev.txt
make train            # trains and registers v1 (production) and v2 (candidate)
make run              # serves on http://localhost:8000 with ADMIN_TOKEN=dev-admin-token
make ui-install ui    # second terminal: Release Control UI on http://localhost:8501 (token: dev-admin-token)
```

`make train` prints the offline metrics it stores in the registry. Local run on the bundled scikit-learn breast cancer dataset (143 held out rows):

| Version | Model | Accuracy | ROC AUC | F1 |
|---------|-------|----------|---------|----|
| v1 | Random forest baseline | 0.958 | 0.9949 | 0.967 |
| v2 | Scaled logistic regression challenger | 0.986 | 0.9977 | 0.9889 |

In a second terminal:

```bash
export ADMIN_TOKEN=dev-admin-token

# health and a prediction (examples/predict_request.json holds one 30 feature row)
curl -s localhost:8000/health
curl -s -X POST localhost:8000/predict -H 'Content-Type: application/json' \
  -H 'X-Request-ID: customer-42' -d @examples/predict_request.json
# {"prediction":1,"probability":0.99,"model_version":"v1","route":"production","request_id":"customer-42"}

# registered versions and their offline metrics
curl -s localhost:8000/admin/models -H "X-Admin-Token: $ADMIN_TOKEN"

# admin calls without the token are rejected
curl -s -o /dev/null -w '%{http_code}\n' localhost:8000/admin/compare      # 401
```

### Shadow test the candidate

```bash
curl -s -X POST localhost:8000/admin/router -H "X-Admin-Token: $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' -d '{"candidate_version": "v2", "mode": "shadow"}'

curl -s -X POST localhost:8000/predict -H 'Content-Type: application/json' \
  -H 'X-Request-ID: customer-42' -d @examples/predict_request.json
# still served by v1, now with "route":"shadow"

# promoting now is blocked: no paired samples yet (HTTP 409 with every gate listed)
curl -s -X POST localhost:8000/admin/promote -H "X-Admin-Token: $ADMIN_TOKEN"

make traffic          # 300 requests with request ids caller-0 .. caller-299
curl -s localhost:8000/admin/compare -H "X-Admin-Token: $ADMIN_TOKEN"
```

Excerpt of `/admin/compare` after `make traffic` (local run on sample data; latency is single request `predict_proba` time on my machine and will differ on yours):

```json
{
  "paired_samples": 301,
  "agreement_rate": 0.9801,
  "mean_probability_delta": 0.0391,
  "versions": {
    "v1": {"served": 301, "errors": 0, "latency_ms": {"p50": 7.238, "p95": 8.339}},
    "v2": {"mirrored": 301, "errors": 0, "latency_ms": {"p50": 0.332, "p95": 0.399}}
  },
  "promotion_gates": {"passed": true}
}
```

### Canary, promote, roll back

```bash
# send 20 percent of callers to v2, sticky per X-Request-ID
curl -s -X POST localhost:8000/admin/router -H "X-Admin-Token: $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' -d '{"mode": "canary", "canary_percent": 20}'

for id in alice bob carol dave erin; do
  curl -s -X POST localhost:8000/predict -H 'Content-Type: application/json' \
    -H "X-Request-ID: $id" -d @examples/predict_request.json; echo
done
# alice and erin get "model_version":"v2","route":"canary"; the rest get v1.
# Repeating a caller always returns the same version.

make traffic          # local run: 53 of 300 callers (17.7 percent) were routed to the canary

# promote: gates are evaluated again, then v2 becomes production
curl -s -X POST localhost:8000/admin/promote -H "X-Admin-Token: $ADMIN_TOKEN"

# one step rollback to the previous production version (v1)
curl -s -X POST localhost:8000/admin/rollback -H "X-Admin-Token: $ADMIN_TOKEN"
# {"rolled_back_from":"v2","production_version":"v1","router":{...,"mode":"off"}}

# Prometheus style counters
curl -s localhost:8000/metrics
```

### Retraining pipeline

```bash
make pipeline
# [1/3] train     : fits a challenger and stages it
# [2/3] register  : registers it as the next version (v3 here)
# [3/3] shadow    : POST /admin/router puts v3 in shadow mode
curl -s localhost:8000/health
# {"status":"ok","production_version":"v1","candidate_version":"v3","mode":"shadow","canary_percent":0.0}
```

If the gateway is not running, step 3 writes the router state file instead and the gateway starts with the candidate in shadow mode (offline mode only: that fallback does not write to Redis, so in shared mode run step 3 against a live replica). On an empty registry the pipeline first registers a baseline as production. `pipelines/retrain_dag.py` wires the same three steps into an Airflow DAG (weekly schedule); Airflow is not a dependency and the import is guarded.

### Shared mode: two replicas, Postgres, Redis and Kafka

This walkthrough was run locally against PostgreSQL 16 (database `model_serving`), Redis 7 (DB 3) and an Apache Kafka 3.9.0 broker on localhost. Every output below is copied from that run; latencies are from my machine and will differ on yours. The Makefile defaults point at `postgresql://portfolio:portfolio@localhost:5432/model_serving`, `redis://localhost:6379/3` and `localhost:9092`; override them as variables.

```bash
make migrate
# applied: 001_model_registry.sql, 002_prediction_log.sql
# schema version: 2
make seed-postgres     # trains and registers v1 (production) and v2 in Postgres; --if-empty skips a seeded registry

make log-consumer                              # terminal 2: creates the topics, joins group model-serving-log-writer
REPLICA_ID=gw-a make run-shared PORT=8000      # terminal 3
REPLICA_ID=gw-b make run-shared PORT=8001      # terminal 4
```

The seed stores the same offline metrics as `make train` (v1: accuracy 0.958, ROC AUC 0.9949; v2: accuracy 0.986, ROC AUC 0.9977; 143 held out rows). Start shadow on one replica and the other follows at once:

```bash
curl -s -X POST localhost:8000/admin/router -H "X-Admin-Token: $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' -d '{"candidate_version": "v2", "mode": "shadow"}'
curl -s localhost:8001/health          # gw-b reports candidate v2, mode shadow

curl -s -X POST localhost:8001/predict -H 'Content-Type: application/json' \
  -H 'X-Request-ID: customer-42' -d @examples/predict_request.json
# {"prediction":1,"probability":0.99,"model_version":"v1","route":"shadow","request_id":"customer-42"}

make traffic-shared    # round robin over both replicas
# sent 300 requests over 2 gateways
curl -s localhost:8001/admin/compare -H "X-Admin-Token: $ADMIN_TOKEN"
```

Excerpt of the report, computed in SQL from the records both replicas published (301 requests: the 300 above plus `customer-42`):

```json
{
  "window_id": "5065da433baa4ad5",
  "log_backend": "postgres",
  "logged_records": 602,
  "paired_samples": 301,
  "agreement_rate": 0.9801,
  "mean_probability_delta": 0.0391,
  "versions": {
    "v1": {"served": 301, "latency_ms": {"p50": 12.441, "p95": 18.524}},
    "v2": {"mirrored": 301, "latency_ms": {"p50": 0.587, "p95": 0.904}}
  },
  "promotion_gates": {"passed": true}
}
```

The rows came from both replicas (`select replica, role, count(*) from prediction_log where window_id = '5065da433baa4ad5' group by 1, 2`): gw-a 150 served and 150 mirror, gw-b 151 served and 151 mirror.

Canary routing is the same on every replica, because the bucket depends only on the request id:

```bash
curl -s -X POST localhost:8001/admin/router -H "X-Admin-Token: $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' -d '{"mode": "canary", "canary_percent": 20}'
# alice and erin get v2 "route":"canary" on port 8000 and on port 8001; bob, carol and dave get v1

curl -s -X POST localhost:8000/admin/compare/reset -H "X-Admin-Token: $ADMIN_TOKEN"
# {"cleared":true,"window_id":"383fdc9416fa441b"}
make traffic-shared    # local run: 247 production, 53 canary
curl -s localhost:8000/admin/compare -H "X-Admin-Token: $ADMIN_TOKEN"
# paired_samples 300, agreement_rate 0.98, mean_probability_delta 0.0392, logged_records 600
# v1: served 247, mirrored 53, p50 13.659 ms, p95 21.536 ms
# v2: served 53, mirrored 247, p50 0.674 ms, p95 0.951 ms; promotion_gates passed

curl -s -X POST localhost:8000/admin/promote -H "X-Admin-Token: $ADMIN_TOKEN"   # promoted v2 from v1
curl -s localhost:8001/health                                                   # production_version v2
curl -s -X POST localhost:8001/admin/rollback -H "X-Admin-Token: $ADMIN_TOKEN"  # rolled_back_from v2, production v1
curl -s localhost:8000/health                                                   # production_version v1
```

`/admin/models` now includes the audit trail from Postgres, newest first: rollback v2 to v1 by `gw-b`; promote v1 to v2 by `gw-a` with details `{"window_id": "383fdc9416fa441b", "agreement_rate": 0.98, "paired_samples": 300, "candidate_error_rate": 0.0, "mean_probability_delta": 0.0392}`; promote (none) to v1 by `scripts.train`; register v2 (artifact 2,298 bytes) and v1 (904,281 bytes).

The same run, seen from Kafka: the `customer-42` records landed on partition 5 of `model-serving.predictions` (offsets 0 and 1, served and mirror copy), and `model-serving.releases` holds a `model.promoted` event with the gate evidence followed by a `model.rolled_back` event, both keyed by the model name. Gateway gw-a's `/metrics` after the run showed `gateway_kafka_events{outcome="delivered"} 911`, the same as `enqueued`, with no drops. The log consumer's `/metrics` on port 9102 showed `log_consumer_lag` 0 on all 6 partitions. Stopping a replica with Ctrl-C flushes the producer and closes the pool ("Application shutdown complete"); the consumer finishes its batch, commits and exits on SIGTERM.

## Web UI

`frontend/` holds Release Control, a Streamlit app (pinned `streamlit` 1.68, `httpx`, `pandas`, `altair`) that is a separate deployable. It talks to the gateway only over HTTP (`API_BASE_URL`, default `http://localhost:8000`) through a small typed client (`release_ui/client.py`); it does not import the gateway's code or touch the registry, Redis, Kafka or Postgres. The admin token is typed into the sidebar, sent as `X-Admin-Token`, and kept in the browser session only (`st.session_state`), never in a file or the image. Reads are cached for 5 seconds per gateway and token (`st.cache_data`), and every write clears the cache.

| Page | What it shows and does | Endpoints |
|------|------------------------|-----------|
| Overview | production and candidate version, mode and canary target; the live traffic split of the current comparison window (requests answered per version); gate verdict with paired samples, agreement and mean probability delta; per version served, mirrored, errors, error rate, p50 and p95 latency | `/health`, `/admin/compare` |
| Canary and shadow | a router form (candidate, mode, canary percent); agreement rate, mean probability delta, candidate error rate, latency per version as a chart; every promotion gate with its value and threshold; Promote (behind a confirmation, refused with the failing gates listed when the gateway answers 409), Roll back (disabled when there is no earlier production version) and Reset window | `/admin/router`, `/admin/compare`, `/admin/models`, `/admin/promote`, `/admin/rollback`, `/admin/compare/reset` |
| Model versions | every registered version with its stage (production, candidate in shadow or canary, previous production, registered), held out accuracy, ROC AUC and F1 as a table and chart, the rollback stack, the release audit trail (Postgres registry) and training parameters | `/admin/models`, `/admin/router` |
| Prediction playground | sends one row (or the bundled sample row of the public breast cancer dataset) to `/predict` with a chosen request id and shows the version, route and probability; "Route these ids" sends the row once per id to show the sticky canary split | `/predict` |

When the gateway is down every page says so instead of showing stale or made-up numbers; without a token the admin pages ask for one; an empty window, an empty registry and a missing audit trail each have their own message.

```bash
make run                                 # terminal 1: the gateway on :8000 (ADMIN_TOKEN=dev-admin-token)
make ui-install                          # once: pip install -r frontend/requirements-dev.txt
make ui                                  # terminal 2: http://localhost:8501, API_BASE_URL=http://localhost:8000
make ui-test ui-lint                     # 61 tests (AppTest + respx), ruff check and format check
```

In Docker Compose the UI is the `release-ui` service on port 8501 (it calls `gateway-a`); in Kubernetes it is the `release-ui` Deployment and Service, published by the `model-serving` Ingress, which routes `/` to the UI only: the UI reaches the gateway through the in-cluster `model-gateway` Service, so the admin API is not exposed through the Ingress. The image is `python:3.13.5-slim` based, runs as user 10001 and has a `HEALTHCHECK` on `/_stcore/health`.

The UI was exercised here against a live gateway (offline mode, local registry) with `streamlit.testing.v1.AppTest`: putting v2 in shadow from the router form, a prediction from the playground, then, after `make traffic`, the Canary and shadow page showed 301 paired samples, agreement 98.01 percent and a mean probability delta of 0.0391 with all six gates passing; Promote made v2 production and Roll back restored v1. `streamlit run` served the app and `/_stcore/health` answered `ok`. No screenshots are included: there is no browser in the environment this was built in.

## Data stores

### PostgreSQL (`DATABASE_URL`)

Postgres is the system of record: the registry and the prediction log must survive restarts, be shared by every replica, and be queried with SQL. Plain numbered SQL files in `migrations/` are applied by `python -m app.migrate` (or on gateway start when `DB_MIGRATE_ON_START=true`) under a Postgres advisory lock, so replicas starting together do not race. Applied files are recorded in `schema_migrations` with a checksum, and a changed file stops the run.

| Table | What it holds | Notes |
|-------|---------------|-------|
| `registered_models` | one row per model: `production_version` and `production_history` (int array used as a rollback stack) | foreign key to `model_versions`; `FOR UPDATE` on this row serializes registrations and pointer moves |
| `model_versions` | version number, description, `metrics` and `params` as JSONB, the artifact as `bytea` or as a path under `ARTIFACT_DIR`, its SHA-256 and size | primary key `(model_name, version_number)`; a check allows exactly one of bytea or path; the hash is verified on load |
| `model_release_audit` | every register, promote and rollback: from and to version, actor (replica id or script), details as JSONB (the gate evidence for a promotion) | index on `(model_name, occurred_at DESC, id DESC)` for the newest first listing in `/admin/models` |
| `prediction_log` | model, window id, request id, version, role (served or mirror), route, prediction, probability, latency, error, event id, replica, time | unique `(model_name, window_id, request_id, version)` makes writes idempotent and serves the report's filter and pairing; BRIN index on `logged_at` for time range scans |

The comparison report (`app/pg_log.py`) is one SQL statement over the current window: a self join on request id pairs production and candidate rows, and `percentile_cont` gives p50 and p95 latency. An integration test checks that it returns the same report as the in-memory implementation for the same records. Artifacts are stored in the table by default (a few hundred KB here); set `ARTIFACT_DIR` to a shared volume to keep large ones out of the database.

### Redis (`REDIS_URL`, DB 3, key prefix `msg:`)

Redis holds small, hot, shared state that changes rarely and is read on every request.

| Key or channel | Content | Lifetime |
|----------------|---------|----------|
| `msg:router:<model>` | JSON: production version (a cache of the registry), candidate, mode, canary percent, window id, a generation number | no TTL; seeded from the registry with `SET NX` by the first replica |
| `msg:router-changed:<model>` | pub/sub channel; every write publishes the new generation | messages only |
| `msg:lock:release:<model>` | release lock token | `PX` 30 s (`RELEASE_LOCK_TTL_S`), deleted on release only by its owner |

Each replica caches the router state for `ROUTER_CACHE_TTL_S` (2 s) and drops the cache when a pub/sub message arrives, so a change is normally visible on the next request; the TTL bounds staleness if a message is lost. If Redis is down, `/predict` keeps routing on the last state the replica saw (retrying Redis every 5 seconds), a replica with no cached state serves production only, and admin writes return 503 because the lock and the shared state cannot be updated safely. A busy release lock returns 409. With no `REDIS_URL` the gateway uses the original memory plus `router_state.json` store and a process local lock.

## Kafka design

Kafka carries the prediction log from the gateways to Postgres and announces releases. It is on when `KAFKA_BOOTSTRAP_SERVERS` is set and `KAFKA_ENABLED` is not `false`; without it, no Kafka client is created.

| Topic | Partitions | Key | Event types | Retention |
|-------|-----------|-----|-------------|-----------|
| `model-serving.predictions` | 6 | request id | `prediction.logged` (served and mirror copy) | 3 days |
| `model-serving.predictions.dlq` | 1 | original key | records the consumer could not store | 14 days |
| `model-serving.releases` | 1 | model name | `model.promoted`, `model.rolled_back` | 90 days |

* **Ordering.** Keying by request id puts the served record and its mirror copy on the same partition; their order does not matter to the report, which pairs by request id. Release events share one key per model, so promote and rollback are read in the order they happened.
* **Producer.** `acks=all`, idempotence on, lz4, `linger.ms=20`. The gateway's producer (`AsyncPublisher`) is asynchronous: a poll thread handles delivery reports, the local queue is bounded (`KAFKA_BUFFER_MESSAGES`), and a full queue drops the record and counts it instead of blocking `/predict`.
* **Delivery semantics.** At least once from the topic to Postgres, with an idempotent consumer. `python -m app.log_consumer` reads a batch (`KAFKA_LOG_CONSUMER_BATCH`, default 500), inserts it in one statement with `ON CONFLICT DO NOTHING` on the unique key, commits the transaction, and only then commits the offsets (explicitly, max offset plus one per partition). A crash between the two replays the batch, and the duplicates are ignored. The group uses cooperative sticky assignment.
* **Retry and dead letter flow.** A record that is not valid JSON, has the wrong `event-type` or `schema-version` header, fails its JSON Schema, or whose key does not match its request id is poison: it goes to the DLQ at once. A transient database error (connection lost, timeout) is retried with exponential backoff (`KAFKA_RETRY_BACKOFF_MS` to `KAFKA_RETRY_BACKOFF_MAX_MS`, `KAFKA_MAX_ATTEMPTS` tries); if it still fails, the consumer stops without committing and exits with code 2, so the batch is redelivered after a restart and nothing is lost. If Postgres rejects the batch itself (a data or integrity error), the consumer writes it row by row and sends only the rejected rows to the DLQ with reason `rejected-by-database`. DLQ records keep the original value and headers and add `dlq-reason`, `dlq-error-type`, `dlq-error-message`, `dlq-attempts`, `dlq-original-topic`, `dlq-original-partition`, `dlq-original-offset`, `dlq-original-timestamp`, `dlq-consumer-group` and `dlq-failed-at`.
* **Schema evolution.** JSON Schemas (Draft 2020-12) live in `schemas/` as `<event type>.v<N>.json`. Producers validate before sending and put the version in the `schema-version` header; the consumer validates against the version the header names and accepts every version that has a file. The schemas are closed (`additionalProperties: false`), so a new optional field is added to the existing file and deployed to consumers before producers send it; a breaking change is a new `v2` file that consumers learn first, and `v1` is removed when nothing produces it any more.
* **Lag and metrics.** The gateway exports `gateway_kafka_events{outcome}` (enqueued, delivered, delivery_failed, dropped_buffer_full, dropped_invalid, errors, in_buffer). The consumer serves `/metrics` and `/healthz` on port 9102 with `log_consumer_*_total` counters (consumed, inserted, duplicates, poison, rejected_by_database, dead_lettered, db_retries, batches, committed_batches, commit_failures, consumer_errors) and `log_consumer_lag{partition}`, computed in the consumer's own loop every 10 seconds.
* **When the broker is down.** `/predict` is unaffected. Records wait in the producer's queue and are delivered when the broker returns; after 30 seconds (`message.timeout.ms`) undelivered records fail and are counted as `delivery_failed`, and a full queue drops new records. The comparison then simply has fewer samples, and the gates' minimum sample count holds a promotion back until there is enough evidence. Release events are produced the same way, after the registry change has committed, so a broker outage never blocks a promotion or rollback; the audit table in Postgres is the durable record. The consumer keeps polling and resumes from its committed offsets.

Topics are created by `python -m app.log_consumer --create-topics` (the Makefile target uses it) or by the log consumer at startup when `KAFKA_CREATE_TOPICS=true` (the AWS and Google Cloud overlays), with `KAFKA_REPLICATION_FACTOR` replicas (1 locally, 3 on MSK and Managed Kafka), by the `kafka-init` service in compose, and by a Job in the local Kubernetes overlay. A real `prediction.logged` record from the shared run above (partition 5, offset 0), with headers `event-type: prediction.logged`, `schema-version: 1`, `content-type: application/json`, `producer: model-serving-gateway`, `correlation-id: customer-42`:

```json
{"error":null,"event_id":"f5a275a8-826d-47ea-b920-677502cd0d07","latency_ms":19.0992,"model_name":"breast-cancer-classifier","occurred_at":"2026-12-16T04:47:25.462246Z","prediction":1,"probability":0.99,"replica":"gw-b","request_id":"customer-42","role":"served","route":"shadow","version":"v1","window_id":"5065da433baa4ad5"}
```

The Kafka paths are tested two ways: offline with a fake producer and consumer (`tests/kafka_fakes.py`), and against a live local Apache Kafka 3.9.0 broker in `tests/integration/test_kafka_pipeline.py`.

## Run on Docker and Kubernetes

None of the Docker or `kubectl apply` commands in this section were run here: there was no Docker daemon or Kubernetes cluster in the environment. The manifests are parsed and checked by the offline tests (every YAML file loads, kustomization references exist, containers run as non root with probes and limits) and every overlay was rendered with `kubectl kustomize`, but the image has not been built and nothing has been applied to a cluster.

### Docker Compose

```bash
docker compose up --build
curl -s localhost:8000/health     # gateway-a
curl -s localhost:8001/health     # gateway-b, same router state
open http://localhost:8501        # Release Control UI
```

The image is a multi-stage build on a pinned `python:3.13.5-slim-bookworm`, runs as a non root user, has a `HEALTHCHECK` on `/health` and bakes a local registry for offline use. Compose starts PostgreSQL (`pgvector/pgvector:pg16`), Redis (`redis:7-alpine`) and Kafka (`apache/kafka:3.9.0` in KRaft mode) with healthchecks, then `kafka-init` (topics), `seed` (`scripts.train --if-empty` into Postgres), `gateway-a` on port 8000, `gateway-b` on port 8001, `log-consumer` (metrics on 9102) and `release-ui` on port 8501, ordered with `depends_on` conditions. An MLflow service is included, commented out.

### Kubernetes with kind

```bash
docker build -t model-serving-canary-shadow:local .
docker build -t model-serving-canary-shadow-ui:local frontend
kind create cluster
kind load docker-image model-serving-canary-shadow:local model-serving-canary-shadow-ui:local
kubectl apply -k k8s/overlays/local
kubectl -n model-serving rollout status deployment/model-gateway
kubectl -n model-serving port-forward svc/model-gateway 8000:80
curl -s localhost:8000/health
```

* `k8s/base/`: the gateway Deployment (2 replicas, an init container that runs the migrations, readiness on `/health`, liveness on `/livez`, a `preStop` delay, read only root filesystem), its Service, a HorizontalPodAutoscaler (2 to 6 replicas at 70 percent CPU) and a PodDisruptionBudget; the log consumer Deployment (2 replicas, probes on `/healthz`) and its PodDisruptionBudget; the seed Job; the `release-ui` Deployment (Streamlit, probes on `/_stcore/health`, non root, read only root filesystem) and Service; an Ingress `model-serving` that routes `/` to the UI; a ConfigMap and a placeholder Secret from generators.
* `k8s/overlays/local/`: namespace `model-serving`, image tag `local` with `imagePullPolicy: IfNotPresent`, a `secretGenerator` with local only credentials, StatefulSets for PostgreSQL, Redis and Kafka so the whole stack runs in kind, and a Job that creates the topics. In the cloud overlays these three are managed services.
* `k8s/overlays/aws`, `k8s/overlays/azure`, `k8s/overlays/gcp`: the same base on EKS, AKS and GKE with managed PostgreSQL, Redis and Kafka (next section).
* `k8s/examples/kserve-inferenceservice.yaml`: the same release pattern with KServe (`canaryTrafficPercent`) plus an Istio `VirtualService` that mirrors traffic for shadow testing. It is an example and is not part of the kustomize build.

### Managed services: Kafka, Redis and PostgreSQL over TLS

Locally everything is plaintext (`PLAINTEXT` Kafka, `redis://`, no `sslmode`), and those stay the defaults. The managed services need these settings, which the Terraform runtime secret provides:

| Variable | Default | Meaning |
|----------|---------|---------|
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`; passed to the gateway producer, the log consumer and its DLQ producer, and the topic admin client |
| `KAFKA_SASL_MECHANISM` | unset | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`; required with a `SASL_*` protocol |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | unset | required with a `SASL_*` protocol; the password is never logged or shown in the settings' repr |
| `KAFKA_SSL_CA_LOCATION` | unset | CA file for a broker certificate outside the system trust store (`SSL` or `SASL_SSL` only) |
| `KAFKA_REPLICATION_FACTOR` | `1` | replicas of the topics the service creates (3 on MSK and Managed Kafka) |
| `KAFKA_CREATE_TOPICS` | `false` | the log consumer creates missing topics at startup, like `--create-topics` |
| `REDIS_URL` | unset | `rediss://` turns on TLS with certificate verification (ElastiCache, Azure Cache for Redis on 6380, Memorystore on 6378) |
| `REDIS_CA_CERT` | unset | a CA outside the system trust store (Memorystore's server CA): PEM text or the path of a PEM file |
| `DATABASE_URL` | unset | passed to libpq as is, so `?sslmode=require` (the Terraform URL) connects over TLS; the pool logs the sslmode in use |

Invalid combinations stop the process at startup with the variable named: an unknown protocol or mechanism (including `OAUTHBEARER`, which this client does not implement), a `SASL_*` protocol without a mechanism, user or password, a CA file with a plaintext protocol, a replication factor below 1, or a `REDIS_URL` that is not `redis://` or `rediss://`. Unit tests cover the mapping into every client's librdkafka config (and build real `Producer`, `Consumer` and `AdminClient` objects from a SASL_SSL config), the validation, the replication factor reaching topic creation, the Redis TLS options and the sslmode parsing; an integration test checks that the URL's sslmode reaches libpq.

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
                    Artifact Registry images, Cloud SQL by private IP (Auth Proxy patches included,
                    commented out), Memorystore with REDIS_CA_CERT, Managed Kafka
                    bootstrap.<cluster>.<region>.managedkafka.<project>.cloud.goog:9092 with SASL/PLAIN
```

The overlays expect the infrastructure from `infra/terraform/` (one directory per cloud) and use its names: namespace `model-serving`, a ServiceAccount named after the project, `model-serving-canary-shadow` (the cloud identity trusts `system:serviceaccount:model-serving:model-serving-canary-shadow`), database `model_serving_canary_shadow`, and the runtime secret it writes to each cloud's secret store. Each overlay adds that ServiceAccount with the cloud's workload identity annotation and runs the gateway, the log consumer and the seed Job under it; a SecretStore and an ExternalSecret sync the runtime secret plus an operator-managed secret holding `ADMIN_TOKEN` into `model-serving-secrets`, the Secret the pods already read (the base's placeholder Secret is removed, and because the Secret comes after the ConfigMap in `envFrom`, its `DATABASE_URL`, `REDIS_URL` and `KAFKA_*` values win). Values that depend on your account are placeholders such as `<account-id>` and `REPLACE_WITH_IMAGE_TAG`.

The base Ingress publishes only the UI. In the cloud overlays the ingress also sends the gateway's public paths (`/predict`, `/health`, `/livez`) to the gateway; the admin API and `/metrics` stay inside the cluster, where the UI reaches them through the `model-gateway` Service. The UI backend gets sticky sessions and long timeouts for Streamlit's WebSocket: ALB target group stickiness and a 300 s idle timeout on AWS, NGINX cookie affinity on the UI's Ingress on Azure, and a BackendConfig with cookie affinity and a 3600 s timeout on GCP.

- **AWS:** MSK with SASL/SCRAM on port 9096 (the Terraform default). MSK has topic auto-creation off, so the overlay sets `KAFKA_CREATE_TOPICS=true` and `KAFKA_REPLICATION_FACTOR=3` and the log consumer creates the three topics. TLS-only (9094) is a config change; IAM auth (9098) is not supported by this client.
- **Azure:** Event Hubs exposes Kafka on 9093 with SASL_SSL PLAIN, user `$ConnectionString` and the connection string as the password. Topics are event hubs: create `model-serving.predictions` (6 partitions), `model-serving.predictions.dlq` and `model-serving.releases` with Terraform's `kafka_topics`; the overlay sets `KAFKA_CREATE_TOPICS=false`.
- **GCP:** the Terraform runtime secret sets `KAFKA_SASL_MECHANISM=OAUTHBEARER`, which this client does not implement (startup would stop with that error). The overlay overrides it in the gateway and log consumer containers with SASL/PLAIN, the service account email and a service account key from the secret `model-serving-kafka-sasl`, which Managed Kafka accepts. Memorystore's CA arrives as `REDIS_CA_CERT`.

Every overlay renders with `kubectl kustomize` (base 12 objects, local 21, aws 15, azure 16, gcp 19); none was applied to a real cluster, and no managed service was contacted.

## API

| Method | Path | Auth | Purpose |
|--------|------|------|---------|
| GET | `/health` | none | 200 with router state, 503 when no production model exists (readiness) |
| GET | `/livez` | none | `{"status":"alive"}` while the process runs (liveness) |
| GET | `/metrics` | none | Prometheus text counters and gauges, including Kafka, log writer and Redis store gauges |
| POST | `/predict` | none | `{features, request_id?}` returns `{prediction, probability, model_version, route, request_id}`; `probability` is P(class 1) |
| GET, POST | `/admin/router` | token | read or change `candidate_version`, `mode`, `canary_percent`, `clear_candidate` |
| GET | `/admin/compare` | token | comparison report plus gate evaluation |
| POST | `/admin/compare/reset` | token | start a fresh comparison window; returns the new `window_id` |
| POST | `/admin/promote` | token | promote the candidate if every gate passes, else 409; 409 also when another release holds the lock, 503 when Redis is down |
| POST | `/admin/rollback` | token | restore the previous production version, else 409 if there is none |
| GET | `/admin/models` | token | registered versions, metrics and production history; `release_audit` with the Postgres registry |

Changing the candidate, promoting and rolling back start a new comparison window. Switching between shadow and canary for the same candidate keeps it.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `ADMIN_TOKEN` | unset (admin disabled) | value expected in `X-Admin-Token`; `make run` sets `dev-admin-token` |
| `REGISTRY_DIR` | `model_registry` | local registry root (gitignored) |
| `MODEL_NAME` | `breast-cancer-classifier` | registered model name |
| `ROUTER_STATE_FILE` | `$REGISTRY_DIR/router_state.json` | persisted candidate, mode and canary percent |
| `CANARY_MIRROR` | `true` | in canary mode, also score the non serving version for paired comparison |
| `LOG_CAPACITY` | `10000` | prediction records kept in memory |
| `GATE_MIN_SAMPLES` | `100` | minimum paired samples |
| `GATE_MIN_AGREEMENT` | `0.90` | minimum prediction agreement rate |
| `GATE_MAX_ERROR_RATE` | `0.01` | maximum candidate error rate |
| `GATE_MAX_MEAN_PROB_DELTA` | `0.15` | maximum mean absolute probability difference |
| `GATE_MAX_OFFLINE_AUC_DROP` | `0.01` | how far the candidate's offline ROC AUC may fall below production's |
| `MLFLOW_TRACKING_URI` | unset | use `MlflowRegistry` when set and `mlflow` is installed |
| `SERVING_URL` | `http://localhost:8000` | where `make pipeline` sends the shadow request |
| `REGISTRY_BACKEND` | `auto` | `auto` (MLflow if configured, else Postgres with `DATABASE_URL`, else local files), `local`, `postgres` or `mlflow` |
| `DATABASE_URL` | unset | PostgreSQL URL; turns on the Postgres registry and prediction log |
| `DB_POOL_MIN`, `DB_POOL_MAX` | `1`, `10` | psycopg connection pool size per process |
| `DB_MIGRATE_ON_START` | `true` | apply migrations when the gateway starts (the Kubernetes init container does it instead) |
| `ARTIFACT_DIR` | unset | store artifacts as files here instead of `bytea` |
| `PREDICTION_LOG` | `auto` | `memory` or `postgres`; `auto` means Postgres when `DATABASE_URL` is set |
| `PG_WRITER_QUEUE` | `10000` | bounded queue of the direct Postgres writer used without Kafka |
| `REDIS_URL` | unset | Redis URL (DB 3 here); turns on the shared router state and release lock |
| `REDIS_KEY_PREFIX` | `msg:` | prefix for every key and channel |
| `ROUTER_CACHE_TTL_S` | `2.0` | local router state cache per replica |
| `RELEASE_LOCK_TTL_S` | `30.0` | release lock expiry |
| `REPLICA_ID` | `HOSTNAME` or the host name | written to the log, events and audit rows |
| `KAFKA_BOOTSTRAP_SERVERS` | unset | Kafka brokers; turns on publishing (and the log consumer) |
| `KAFKA_ENABLED` | `true` | set `false` to ignore the bootstrap servers |
| `KAFKA_CLIENT_ID` | `model-serving` | client id prefix |
| `KAFKA_TOPIC_PREDICTIONS` | `model-serving.predictions` | prediction log topic |
| `KAFKA_TOPIC_PREDICTIONS_DLQ` | `model-serving.predictions.dlq` | dead letter topic |
| `KAFKA_TOPIC_RELEASES` | `model-serving.releases` | release events topic |
| `KAFKA_BUFFER_MESSAGES` | `100000` | gateway producer queue bound; beyond it records are dropped and counted |
| `KAFKA_LOG_CONSUMER_GROUP` | `model-serving-log-writer` | consumer group of `app.log_consumer` |
| `KAFKA_LOG_CONSUMER_BATCH` | `500` | records per database write |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CA_LOCATION` | `PLAINTEXT`, unset | Kafka security (see [Managed services](#managed-services-kafka-redis-and-postgresql-over-tls)) |
| `KAFKA_REPLICATION_FACTOR`, `KAFKA_CREATE_TOPICS` | `1`, `false` | topic creation by the log consumer |
| `REDIS_CA_CERT` | unset | CA for a `rediss://` server: PEM text or a file path |
| `KAFKA_MAX_ATTEMPTS` | `5` | database write attempts before the consumer stops |
| `KAFKA_RETRY_BACKOFF_MS`, `KAFKA_RETRY_BACKOFF_MAX_MS` | `200`, `5000` | exponential backoff between attempts |
| `KAFKA_PUBLISH_TIMEOUT_S` | `10.0` | wait for synchronous sends (DLQ) and for the flush on shutdown |
| `LOG_CONSUMER_METRICS_PORT` | `9102` | consumer `/metrics` and `/healthz` port |
| `SCHEMA_DIR` | `schemas/` | JSON Schema directory |

## Tests

```bash
make test             # offline: python -m pytest
```

Offline: **171 run, 27 skipped**. No service is needed: the 27 integration tests skip themselves, and an autouse fixture removes `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` so offline tests never touch a real service. The 171 are the 59 original tests (routing in every mode, canary stickiness and share within 1.5 points of the target over 20,000 keys, shadow never changing returned results even with an inverted or crashing candidate, promotion blocked by each gate and allowed when all pass, rollback restoring the previous version and surviving a restart, admin authentication on every admin endpoint, the local registry, the MLflow fallback, the training script and the pipeline) plus 54 newer ones: event encoding and schema validation, the publishers with a fake producer (buffer full, broker down, invalid payload), the gateway publishing served and mirror records and release events, the log consumer with a fake consumer (commit after write, poison and database rejections to the DLQ with headers, retries, stopping without a commit), settings, migration discovery, Redis down handling, and parsing every Kubernetes and compose file, plus 16 for managed services (Kafka security settings and validation in every client config, the replication factor, `rediss://` and `REDIS_CA_CERT`, `sslmode`); the cloud overlays add 26 files to the manifest parsing, and `tests/test_mlflow_and_worker_entry.py` (10) and `tests/test_pipeline_scripts.py` (6) add 16.

Integration tests run against real local services and are selected by pytest markers (`postgres`, `redis`, `kafka`). Each test uses its own Postgres schema, its own Redis key prefix under `msg:` and its own Kafka topics and consumer group, and removes them afterwards.

| Command | Needs | Tests |
|---------|-------|--------------------|
| `make test-integration` (`DATABASE_URL=... REDIS_URL=... python -m pytest -m "postgres or redis" tests/integration`) | PostgreSQL, Redis | 25, 2 skipped (the Kafka tests) |
| `make test-kafka` (all three variables, `python -m pytest -m kafka tests/integration`) | Kafka, PostgreSQL, Redis | 2 passed |
| `make test-all` (all three variables, `python -m pytest`) | all three | 198 |

The 27 integration tests cover the Postgres registry (migrations applied once, concurrent registrations getting distinct versions, artifacts in bytea and on disk with hash checks, promote and rollback with audit rows, the train script seeding once, the `sslmode` of the URL reaching libpq), the prediction log (the SQL report equal to the in-memory report, idempotent inserts, constraints, the direct writer), Redis router state (seeding, pub/sub reaching another store, the release lock admitting one holder and released only by it), two gateway apps sharing Redis and Postgres (shadow, compare, promote and rollback across both, a window reset and the canary split seen by both, a promotion refused with 409 while the lock is held), and the full path from two gateways through a live Kafka broker and the log consumer into Postgres, plus poison and database rejected records reaching the DLQ. An earlier set of 25 was run here against PostgreSQL 16, Redis 7 and Apache Kafka 3.9.0 on localhost. GitHub Actions runs the offline suite on Python 3.12 and 3.13.

The web UI has its own suite in `frontend/tests` (`make ui-test`): **61 passed** (local run). It covers the HTTP client against a mocked gateway (respx: the token header, error mapping for 401, 409 with the gate detail, 422, 503, timeouts and an unreachable gateway), the table builders on the gateway's response shapes, and every page run with `streamlit.testing.v1.AppTest` (offline gateway, missing token, empty window, router change request body, promote confirmation and blocked promotion, rollback, window reset, the models and audit tables, playground validation and the multi-id routing table). `ruff check` and `ruff format --check` pass.

## Project structure

```
app/
  main.py          FastAPI app, request models, admin auth, wiring of stores and publishers
  service.py       prediction, mirroring, compare, promote, rollback
  routing.py       modes, hash bucketing, route decision
  router_store.py  router state: local file store, or Redis with cache, pub/sub and release lock
  comparison.py    in-memory prediction log and comparison report
  pg_log.py        Postgres prediction log, SQL report, direct background writer
  gates.py         promotion gates
  registry.py      ModelRegistry protocol, LocalFileRegistry, MlflowRegistry, build_registry
  pg_registry.py   PostgresRegistry with release audit
  db.py, migrate.py  connection pool, migration runner and CLI
  log_consumer.py  Kafka consumer group: prediction.logged into Postgres, DLQ, metrics
  events/          codec, JSON Schema registry, topic and client config, publishers, sink
  training.py      dataset, baseline and challenger models, offline metrics
  metrics.py       Prometheus text counters
  config.py        settings from environment variables
migrations/        001_model_registry.sql, 002_prediction_log.sql
schemas/           prediction.logged, model.promoted, model.rolled_back (v1)
scripts/           train.py, send_traffic.py
pipelines/         steps.py, run_pipeline.py, retrain_dag.py (Airflow example)
tests/             offline suite, Kafka fakes
tests/integration/ Postgres, Redis and Kafka tests
k8s/base/          gateway, log consumer, seed Job, HPA, PDBs, config, release UI, Ingress
k8s/overlays/local/  kind overlay with Postgres, Redis and Kafka StatefulSets
k8s/examples/      KServe InferenceService and Istio mirroring example
frontend/          Release Control UI (Streamlit): app.py, pages/, release_ui/ (client, state, views), tests/, Dockerfile
Dockerfile, .dockerignore, docker-compose.yml
examples/          predict_request.json
```

## Built with AI assistance

This project was developed with Claude Code as an AI coding assistant. Every number in this README (test counts aside) was produced by running the code in this repository locally on the sample data, with PostgreSQL, Redis and Kafka on localhost for the shared mode. The Docker and Kubernetes commands were not run here.

## License

MIT, see [LICENSE](LICENSE).
