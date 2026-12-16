# Model Serving Gateway: Shadow Testing, Canary Releases, Promotion and Rollback

A personal reference implementation of a model serving gateway that releases new model versions safely. A FastAPI router serves a production model, can score a candidate in shadow mode (logged, never returned) or send it a stable, hash based share of traffic as a canary, compares the two versions online (agreement, probability delta, latency, errors), promotes the candidate only when configurable gates pass, and rolls back to the previous production version in one call. Models are trained by a small pipeline and stored in a pluggable registry: a local file registry by default, or MLflow when it is installed and configured. It is built from scratch as a compact, runnable version of a common ML release workflow, small enough to read in one sitting.

## Architecture

![Architecture: one request from client to response](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph PIPE["Training pipeline: make pipeline or Airflow DAG"]
        TR["train"] --> RG["register"] --> SH["start shadow"]
    end

    RG --> REG[("Model registry<br/>local files or MLflow")]
    SH -->|"POST /admin/router"| GW

    CL["Client"] -->|"POST /predict"| GW["Gateway router<br/>mode: off, shadow, canary"]
    REG -->|"load versions"| GW
    GW -->|"serves response"| PROD["Production model"]
    GW -.->|"shadow copy, logged only"| CAND["Candidate model"]
    GW -->|"canary share by hash of request id"| CAND

    PROD --> LOG["In-memory prediction log"]
    CAND --> LOG
    LOG --> CMP["/admin/compare<br/>agreement, probability delta,<br/>latency p50 and p95, errors"]
    CMP --> GATE{"Promotion gates"}
    GATE -->|"pass"| PROMO["POST /admin/promote"]
    GATE -->|"fail"| BLOCK["409 blocked"]
    PROMO -->|"set production, keep history"| REG
    RB["POST /admin/rollback"] -->|"restore previous production"| REG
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
* **Registry is the source of truth for production.** Promotion moves the `production` pointer and pushes the old version onto a history list, so rollback is a single pointer move that needs no retraining or redeploy. Router settings (candidate, mode, canary percent) are persisted to a small JSON file so a restart resumes the experiment.
* **Pluggable registry.** The gateway depends on a `ModelRegistry` protocol. `LocalFileRegistry` needs nothing beyond joblib; `MlflowRegistry` maps the same operations onto MLflow versions, the `production` alias and a history tag, and is used only when `mlflow` is importable and `MLFLOW_TRACKING_URI` is set.
* **Admin API is opt in.** Admin endpoints require `X-Admin-Token`, compared in constant time. If `ADMIN_TOKEN` is not set they return 503 instead of running unprotected.
* **Deliberately single process.** The prediction log and router state live in one process. Running several replicas would need a shared log (for example Redis or a stream) and a shared router config; the k8s example therefore runs one replica.

## Quick start

Requires Python 3.12 or 3.13.

```bash
make install          # pip install -r requirements-dev.txt
make train            # trains and registers v1 (production) and v2 (candidate)
make run              # serves on http://localhost:8000 with ADMIN_TOKEN=dev-admin-token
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

If the gateway is not running, step 3 writes the router state file instead and the gateway starts with the candidate in shadow mode. On an empty registry the pipeline first registers a baseline as production. `pipelines/retrain_dag.py` wires the same three steps into an Airflow DAG (weekly schedule); Airflow is not a dependency and the import is guarded.

### Docker

```bash
docker compose up --build      # image bakes v1 and v2; registry kept in a named volume
```

An MLflow service is included in `docker-compose.yml`, commented out.

## API

| Method | Path | Auth | Purpose |
|--------|------|------|---------|
| GET | `/health` | none | 200 with router state, 503 when no production model exists |
| GET | `/metrics` | none | Prometheus text counters and gauges |
| POST | `/predict` | none | `{features, request_id?}` returns `{prediction, probability, model_version, route, request_id}`; `probability` is P(class 1) |
| GET, POST | `/admin/router` | token | read or change `candidate_version`, `mode`, `canary_percent`, `clear_candidate` |
| GET | `/admin/compare` | token | comparison report plus gate evaluation |
| POST | `/admin/compare/reset` | token | start a fresh comparison window |
| POST | `/admin/promote` | token | promote the candidate if every gate passes, else 409 |
| POST | `/admin/rollback` | token | restore the previous production version, else 409 if there is none |
| GET | `/admin/models` | token | registered versions, metrics and production history |

Changing the candidate, promoting and rolling back clear the comparison log. Switching between shadow and canary for the same candidate keeps it.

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

## Tests

```bash
make test
```

59 tests (pytest and FastAPI `TestClient`) cover routing in every mode, canary stickiness and share (within 1.5 points of the target over 20,000 keys), shadow never changing returned results even with an inverted or crashing candidate, promotion blocked by each gate and allowed when all pass, rollback restoring the previous version and surviving a restart, admin authentication on every admin endpoint, the local registry, the MLflow fallback, the training script and the pipeline. GitHub Actions runs them on Python 3.12 and 3.13.

## Kubernetes examples

`k8s/` holds examples that are not applied or tested by CI:

* `deployment.yaml`: a Deployment, Service and Secret for this gateway with health probes and Prometheus scrape annotations.
* `kserve-inferenceservice.yaml`: the same release pattern with KServe (`canaryTrafficPercent`) plus an Istio `VirtualService` that mirrors traffic for shadow testing.

## Project structure

```
app/
  main.py          FastAPI app, request models, admin auth
  service.py       router state, model cache, prediction, promote, rollback
  routing.py       modes, hash bucketing, route decision
  comparison.py    prediction log and comparison report
  gates.py         promotion gates
  registry.py      ModelRegistry protocol, LocalFileRegistry, MlflowRegistry
  training.py      dataset, baseline and challenger models, offline metrics
  metrics.py       Prometheus text counters
  config.py        settings from environment variables
scripts/           train.py, send_traffic.py
pipelines/         steps.py, run_pipeline.py, retrain_dag.py (Airflow example)
tests/             pytest suite
k8s/               Deployment and KServe examples
examples/          predict_request.json
```

## Built with AI assistance

This project was developed with Claude Code as an AI coding assistant. Every command and every number in this README was produced by running the code in this repository locally on the sample data.

## License

MIT, see [LICENSE](LICENSE).
