# Payments Ledger (Python): Double-Entry Journal, Idempotent Payments, Reconciliation

[![python / payments-ledger](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-payments-ledger.yml/badge.svg)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-payments-ledger.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/python-payments-ledger.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/python-payments-ledger.yml)
![Python 3.12 | 3.13](https://img.shields.io/badge/Python-3.12%20|%203.13-3776AB?logo=python&logoColor=white)
![FastAPI API](https://img.shields.io/badge/FastAPI-API-009688?logo=fastapi&logoColor=white)
![pydantic v2](https://img.shields.io/badge/pydantic-v2-E92063?logo=pydantic&logoColor=white)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Redis 7](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
![Apache Kafka 3.9](https://img.shields.io/badge/Apache%20Kafka-3.9-231F20?logo=apachekafka&logoColor=white)
![Streamlit UI](https://img.shields.io/badge/Streamlit-UI-FF4B4B?logo=streamlit&logoColor=white)
![Docker non-root](https://img.shields.io/badge/Docker-non--root-2496ED?logo=docker&logoColor=white)
![Kubernetes kustomize](https://img.shields.io/badge/Kubernetes-kustomize-326CE5?logo=kubernetes&logoColor=white)
![pytest tested](https://img.shields.io/badge/pytest-tested-0A9EDC?logo=pytest&logoColor=white)

A reference implementation of the money side of a payments platform. A FastAPI service takes payments through a strict state machine (authorize, capture, void, refund, settle) and records every movement of money in a double-entry journal: each transaction has at least two postings, debits equal credits per currency, and the journal is append-only, so a correction is always a reversal. Every mutating request carries an `Idempotency-Key`, so a client that times out and retries gets the stored response instead of a second charge. A reconciliation endpoint takes the processor's daily settlement file (CSV), matches it against the ledger, settles the matched payments and returns a report that is the same every time the same file is sent.

The service runs in two modes. With no external services it is one process with an in-memory store, which is how the offline tests, `make run` and `make demo` work. With `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` set, any number of stateless API replicas share one system: PostgreSQL is the system of record (journal, cached balances, payments, events, outbox, idempotency keys, reconciliation reports, statements) and enforces the double-entry rules itself with a deferred constraint trigger; Redis holds completed idempotent responses as a fast path; every payment event goes through a transactional outbox to Kafka, and a consumer group builds daily merchant statements from it. A Streamlit web UI, the Ledger Console, lists payments with their state, shows a payment's timeline and postings, shows account balances and the trial balance, and uploads a settlement file to show the reconciliation report (see [Web UI](#web-ui)). All merchants, customers and the processor are invented; money is always integer minor units.

## Architecture

![Architecture: API replicas, idempotency, journal and outbox in one Postgres transaction, Kafka statements consumer, reconciliation](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    OP["Operator"] --> UI["Ledger Console (Streamlit)<br/>payments, accounts,<br/>trial balance, reconciliation"]
    UI -->|"HTTP /v1/*"| API
    CL["Client"] -->|"POST /v1/payments, /capture, /void, /refunds<br/>Idempotency-Key"| API["API replicas<br/>FastAPI, problem+json"]
    API <-->|"completed responses, TTL 24 h"| RD[("Redis DB 11<br/>ledger-py:idem:*")]
    API <-->|"authorize: simulated, no network"| PSP["Simulated processor"]

    subgraph TX["One Postgres transaction per request"]
        IK["idempotency_keys row<br/>IN_PROGRESS to COMPLETED"]
        SM["payment state change<br/>(version checked)"]
        JR["ledger transaction + postings<br/>balanced per currency"]
        EV["payment_events row"]
        OB["outbox row"]
    end
    API --> IK & SM & JR & EV & OB

    OB -->|"relay thread, advisory lock:<br/>one active replica"| KP[["ledger-py.payment-events.v1<br/>6 partitions, key = payment_id"]]
    KP --> SC["Statements consumer<br/>group ledger-py.merchant-statements"]
    SC -->|"processed_events dedup,<br/>commit after the DB write"| PG[("PostgreSQL 16<br/>ledger_py")]
    SC -.->|"poison or retries exhausted"| DLT[["ledger-py.payment-events.v1.dlt"]]

    CSV["Settlement CSV"] -->|"POST /v1/reconciliations"| API
    API -->|"matched rows: D bank:settlement,<br/>C cash:clearing; report stored by file hash"| PG
    TX --- PG
```

</details>

### Request flow

1. The API validates the body (strict integers, no unknown fields) and requires an `Idempotency-Key` of 1 to 255 characters on every mutating POST.
2. Redis is checked for a completed response under the key; then the `idempotency_keys` row is inserted or locked. A completed key with the same request replays the stored response with `Idempotent-Replayed: true`; the same key with a different method, path or body is a 422 `idempotency_key_reused`; a key whose first request is still running is a 409 `request_in_progress` with `Retry-After`. An `IN_PROGRESS` row older than 30 seconds can be taken over, because its owner most likely died.
3. The state machine checks the move (`CREATED`, `AUTHORIZED`, `CAPTURED`, `SETTLED`, `VOIDED`, `FAILED`, `PARTIALLY_REFUNDED`, `REFUNDED`); an illegal move is a 409 `illegal_transition` with the current state.
4. The journal posts a balanced transaction. Cached balance rows are locked `ORDER BY account_id FOR UPDATE`, so two requests touching the same accounts always lock in the same order and never deadlock.
5. A `payment_events` row and an `outbox` row are written in the same transaction.
6. The idempotency row is completed with the response in the same commit, so a response is never stored for a change that rolled back, and a change is never committed without its response.

## Design decisions

- **Money is `int` minor units everywhere.** No float and no `Decimal` in the code, the JSON or the database (`bigint`). The fee is `round_half_even(amount * fee_bps / 10000) + fee_fixed` computed with integer arithmetic (defaults 290 bps + 30), capped at the captured amount. Four currencies: USD, EUR, INR, GBP.
- **Double entry is enforced twice.** `LedgerService` refuses an unbalanced transaction before it reaches the database, and migration `001` adds a deferred constraint trigger that checks at commit that a transaction has at least two postings, that debits equal credits per currency, and that each posting's currency is its account's currency. Further triggers reject `UPDATE`, `DELETE` and `TRUNCATE` on the journal tables. The integration tests write around the service to prove the database alone rejects bad data.
- **Ledger effects per transition.** Authorize: debit `auth:receivable`, credit `auth:holds`. Void: the exact reverse of the authorize transaction (`reverses_transaction_id` points at it). Capture: reverse the whole hold, debit `cash:clearing` by the amount, credit `merchant:<id>` by amount minus fee, credit `revenue:fees` by the fee (one five-posting transaction). Refund: debit the merchant, credit `cash:clearing`; the fee is not returned. Settle: debit `bank:settlement`, credit `cash:clearing`.
- **Cached balances, verified.** `account_balances` holds a running debit and credit total per account, updated under the row lock in the same transaction as the postings. `verify_balances()` recomputes every balance from the postings; the tests and the demo assert it finds no drift.
- **Idempotency in Postgres, Redis only as a cache.** The `idempotency_keys` table (primary key: scope and key) is the source of truth, so the guarantee holds with Redis down. The scope is the merchant of the request, so two merchants may use the same key. Deterministic 4xx results (validation, illegal transition, not found) are stored and replayed like successes; 5xx results release the key so a retry runs again. Rows expire after 24 hours.
- **Declines are payments too.** The simulated processor declines a `customer_ref` containing `decline` and amounts over `PROCESSOR_MAX_AMOUNT`; the API answers 201 with state `FAILED` and a `failure_reason`, and no ledger postings are written. It is labelled as a stand-in and makes no network call.
- **Reconciliation is idempotent by file hash.** The report is stored with the SHA-256 of the file; the same file returns the stored report with 200 instead of 201. Matched rows are settled under row locks in payment id order. Outcomes, checked in this order per row: `duplicate_in_file`, `missing_in_ledger`, `currency_mismatch`, `already_settled`, `missing_in_ledger` (not captured), `amount_mismatch`, `matched`; captured payments with no row are `missing_in_file`. A payment fully refunded before settlement still settles (the money did move), with a `payment.settled` event whose state does not change.
- **Deterministic ids and clock for goldens.** The service takes an id generator and a clock. The demo and the regression tests seed both, so two runs, and a run on Postgres instead of memory, produce byte-identical reports.
- **Structured logs.** The stdlib `logging` module is configured once to write JSON lines with the request id (taken from `X-Request-ID` or generated), the idempotency scope and key, transitions, relay batches, consumer retries and dead letters. Amounts are logged; nothing secret is.

## Quick start

```bash
python -m venv .venv && . .venv/bin/activate
make install          # requirements-dev.txt
make test             # unit and regression tests, no services needed
make demo             # 200 synthetic payments in process, then the reports
make run              # API on http://localhost:8000 with the in-memory store
make ui-install && make ui   # Ledger Console on http://localhost:8501 (start the API first)
```

A short session against `make run` (responses trimmed; ids are random UUIDs):

```bash
curl -s localhost:8000/readyz
# {"ready":true,"checks":{"store":"ok (memory)","kafka":"off (in-process projection)"}}

curl -s -X POST localhost:8000/v1/merchants -H 'content-type: application/json' -H 'Idempotency-Key: m-1' \
  -d '{"id":"acme-books","name":"Acme Books (fictional)","fee_bps":290,"fee_fixed":30}'
# {"id":"acme-books",...,"accounts":{"EUR":"...","GBP":"...","INR":"...","USD":"..."}}

curl -s -X POST localhost:8000/v1/payments -H 'content-type: application/json' -H 'Idempotency-Key: pay-1' \
  -d '{"merchant_id":"acme-books","amount":10000,"currency":"USD","customer_ref":"cust-1"}'
# {"id":"d94c0ebc-...","state":"AUTHORIZED","authorized_amount":10000,"processor_ref":"psp_1b7d8e677145add1",
#  "allowed_actions":["capture","void"],"history":[...],...}

# the same request again: the stored response, header Idempotent-Replayed: true
# the same key with another body:
# {"type":"urn:payments-ledger:problem:idempotency_key_reused","status":422,"code":"idempotency_key_reused",...}

curl -s -X POST localhost:8000/v1/payments/$ID/capture -H 'content-type: application/json' -H 'Idempotency-Key: cap-1' -d '{}'
# "state":"CAPTURED","captured_amount":10000,"fee_amount":320, two ledger transactions (authorize, capture)

curl -s -X POST localhost:8000/v1/payments/$ID/void -H 'content-type: application/json' -H 'Idempotency-Key: void-1' -d '{}'
# {"status":409,"code":"illegal_transition","detail":"payment ... is CAPTURED; void is not allowed from that state",...}

curl -s -X POST localhost:8000/v1/payments/$ID/refunds -H 'content-type: application/json' -H 'Idempotency-Key: ref-1' \
  -d '{"amount":2500,"reason":"damaged item"}'
# "state":"PARTIALLY_REFUNDED","refunded_amount":2500,"allowed_actions":["refund"]

curl -s -X POST localhost:8000/v1/payments -H 'content-type: application/json' -d '{"merchant_id":"acme-books","amount":1,"currency":"USD"}'
# {"status":400,"code":"missing_idempotency_key",...}

curl -s localhost:8000/v1/ledger/trial-balance
# {"balanced":true,"transaction_count":3,"currencies":[{"currency":"USD","total_debits":32500,"total_credits":32500,...}]}
```

### The demo

`make demo` (`python -m ledger.demo`) seeds four fictional merchants (Acme Books, Nimbus Cafe, Orbit Games, Zephyr Travel, each with its own fee and home currency), sends 200 payments through the HTTP API with simulated client timeouts (the response is dropped and the client retries with the same key), captures, voids and refunds some of them, makes two deliberate client mistakes (a capture after a void, a reused key with another body), builds two settlement files, reconciles both, sends the second file again and prints the trial balance. Seed 42, one local run:

```
payments: 200  states: {"AUTHORIZED": 22, "CAPTURED": 13, "FAILED": 8, "PARTIALLY_REFUNDED": 6, "REFUNDED": 16, "SETTLED": 120, "VOIDED": 15}
requests: 417  simulated client timeouts: 49  idempotent replays: 49  409s: 1  422 key reused: 1
reconciliation day 1: 25 file rows, 25 settled, summary {"matched": 25, ..., "missing_in_file": 130, ...}
reconciliation day 2: 133 file rows, 112 settled, summary {"matched": 112, "amount_mismatch": 8, "currency_mismatch": 5,
  "missing_in_ledger": 3, "missing_in_file": 5, "duplicate_in_file": 2, "already_settled": 3}
re-running the day 2 file returned the identical report: True
trial balance: balanced=True  ledger transactions=529
  EUR: debits 222,388.17 EUR = credits 222,388.17 EUR  balanced=True
  GBP: debits 248,432.92 GBP = credits 248,432.92 GBP  balanced=True
  INR: debits 193,129.13 INR = credits 193,129.13 INR  balanced=True
  USD: debits 229,512.27 USD = credits 229,512.27 USD  balanced=True
timing: 3.067 s total, POST /v1/payments p50 7.04 ms, p95 9.65 ms
outbox events relayed to the statement projection: 737
```

Every simulated timeout was answered by a replay (49 of 49), so no payment was created twice. The two settlement files in `data/` are written by `make data` (`python -m ledger.demo --write-data data`) and pinned by the regression tests.

### Shared mode: Postgres, Redis and Kafka

```bash
make migrate        # applies 001_ledger_core.sql, 002_payments_outbox_idempotency.sql, 003_reconciliation_statements.sql
make run-shared     # API on :8000 with DATABASE_URL, REDIS_URL (DB 11) and Kafka (prefix ledger-py)
make consumer       # merchant statements consumer group
make demo-live      # the same demo over HTTP against the running API
```

The same demo run over HTTP against one API process on PostgreSQL 16, Redis 7 (DB 11) and Kafka 3.9 on localhost, with the statements consumer running, produced the same states, the same two reconciliation summaries and the same trial balance (529 transactions, the same totals per currency) as the in-memory run. Measured in that run:

| Measure | Value |
|---------|-------|
| Demo wall time (417 HTTP requests) | 6.222 s |
| `POST /v1/payments` latency, p50 / p95 (client side, HTTP, Postgres) | 14.07 ms / 26.71 ms |
| Retries answered from the Redis fast path (`ledger_idempotent_replays_total{source="redis"}`) | 49 |
| Outbox events relayed to Kafka (`ledger_outbox_published_total`) | 737, 0 pending |
| Events applied by the consumer (`processed_events` rows) | 737 |
| Merchant statement rows (merchant, currency, day) | 16 |

On Postgres, 20 threads sending the same `POST /v1/payments` with the same key at the same moment produced 1 created payment and 19 responses of 409 `request_in_progress` (none of the 20 arrived after the first had finished), with exactly one payment, one ledger transaction and two outbox rows in the database (integration test `test_twenty_concurrent_identical_requests`).

## Web UI

`frontend/` holds the Ledger Console, a Streamlit app that talks to the API over HTTP only (`API_BASE_URL`, default `http://localhost:8000`). It has four pages:

- **Payments**: the payments list with a colored state badge, filters by state and merchant, and counts per state; picking a payment shows its amounts and fee, the allowed actions, the event timeline and every posting of its ledger transactions.
- **Accounts**: pick any account from the trial balance to see its balance on its normal side and its latest postings.
- **Trial balance**: one table per currency with debits, credits and balances per account, and a clear error if any currency does not balance.
- **Reconciliation**: upload or paste a settlement CSV, run it (the Idempotency-Key is derived from the file's hash, so pressing the button twice replays) and see the summary and the rows filtered by outcome; a stored report can be opened by id.

The UI is read only apart from the reconciliation upload. The sidebar shows whether the API is ready and which store it uses.

## Data stores

### PostgreSQL (`DATABASE_URL`)

Three numbered migrations in `migrations/`, applied by `python -m ledger.migrate` (or at API start when `DB_MIGRATE_ON_START=true`) under an advisory lock, each in its own transaction, with a checksum per file so an edited migration is refused:

- `001_ledger_core.sql`: `accounts`, `account_balances`, `ledger_transactions`, `postings`, the balance trigger, the append-only triggers, and the system accounts per currency (`cash:clearing`, `bank:settlement`, `revenue:fees`, `auth:holds`, `auth:receivable`) with ids derived from code and currency, so every database gets the same ids.
- `002_payments_outbox_idempotency.sql`: `merchants`, `payments` (with a version column for optimistic checks), `payment_events` (append-only), `refunds`, `outbox`, `idempotency_keys`.
- `003_reconciliation_statements.sql`: `reconciliations` (report and file hash), `merchant_statements`, `processed_events`.

The pool sets `TimeZone=UTC` on each connection. Balance rows are locked in account id order, payments by id, and reconciliation and the relay use advisory locks.

### Redis (`REDIS_URL`, DB 11, key prefix `ledger-py:`)

Only completed idempotent responses, under `ledger-py:idem:<sha256(scope, key)>` with the remaining TTL of the database row. A Redis error is counted (`ledger_redis_errors_total`) and the request falls back to Postgres; `/readyz` reports Redis as degraded but stays ready. `rediss://` URLs and `REDIS_CA_CERT` are supported for managed Redis.

## Kafka design

| Topic | Partitions | Key | Retention | Producer | Consumer |
|-------|-----------|-----|-----------|----------|----------|
| `ledger-py.payment-events.v1` | 6 (`KAFKA_PARTITIONS`) | `payment_id` | 7 days | outbox relay | `ledger-py.merchant-statements` |
| `ledger-py.payment-events.v1.dlt` | 1 | original key | 30 days | statements consumer | none (inspection and replay) |

- **Transactional outbox.** A transition, its postings, its `payment_events` row and its `outbox` row commit together, so Kafka never sees an event for a change that rolled back and never misses one that committed. The relay reads unpublished rows in order, publishes them and marks them published. Every API replica runs the relay thread; `pg_try_advisory_xact_lock` lets only one drain at a time, so per-payment order is kept. `python -m ledger.relay` runs it on its own.
- **Idempotent producer.** `acks=all`, `enable.idempotence=true`, lz4 compression; a record counts as sent only after the delivery report. A failed publish leaves the row unpublished for the next pass, so delivery is at least once.
- **Messages.** JSON value with sorted keys, validated against `schemas/payment-event.v1.json`; headers `event-type`, `schema-version` and `content-type`. Each event carries a per-payment `sequence`, so a consumer can see order and gaps.
- **Consumer.** Manual commit and cooperative-sticky assignment. Each event is applied in one Postgres transaction that first inserts `(consumer_group, event_id)` into `processed_events`, so a redelivered event changes nothing. Offsets are committed synchronously after the batch is in the database. A record that cannot be decoded or fails schema validation goes to the DLT at once; a record that keeps failing is retried with exponential backoff (`KAFKA_MAX_ATTEMPTS`, `KAFKA_RETRY_BACKOFF_MS`, `KAFKA_RETRY_BACKOFF_MAX_MS`) and then dead-lettered with `retries-exhausted`. If the database itself is down, the consumer stops without committing instead of dead-lettering good records; on restart it reads them again. DLT records keep the key, value and headers and add `dlt-reason`, `dlt-error-type`, `dlt-error-message`, `dlt-attempts`, `dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset`, `dlt-consumer-group` and `dlt-failed-at`.
- **Without Kafka.** The API applies the outbox to the statement projection in process, so the offline mode has the same statements.
- **Managed Kafka.** `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` and `KAFKA_SSL_CA_LOCATION` reach every client; `KAFKA_CREATE_TOPICS=true` creates both topics with `KAFKA_REPLICATION_FACTOR`.

## Run on Docker and Kubernetes

Not run here: this machine has no Docker daemon and no cluster. CI builds both images, starts the API image and waits for `/healthz`, checks the compose file and renders every overlay with `kubectl kustomize`.

### Docker Compose

```bash
docker compose up --build
curl localhost:8000/readyz         # api-a
curl localhost:8001/readyz         # api-b, same database
python -m ledger.demo --base-url http://localhost:8000
open http://localhost:8501         # Ledger Console
```

The stack: Postgres (pgvector image), Redis, Kafka in KRaft mode, a one-shot topic job, a migration job, two API replicas, the statements consumer and the UI. The image is multi-stage, runs as user 10001 and has a health check on `/healthz`.

### Kubernetes with kind

```bash
docker build -t payments-ledger-py:local .
docker build -t payments-ledger-py-ui:local frontend
kind load docker-image payments-ledger-py:local payments-ledger-py-ui:local
kubectl apply -k k8s/overlays/local
```

`k8s/base` has the API Deployment (an init container runs the migrations, readiness on `/readyz`, liveness on `/healthz`, a preStop pause, a read-only root filesystem), its Service, an HPA (2 to 6 replicas on CPU) and a PDB, the statements consumer Deployment and PDB, the UI and an Ingress that publishes only the UI. The local overlay adds single-replica Postgres, Redis and Kafka and a topic job.

### Run on AWS, Azure or Google Cloud

`k8s/overlays/aws` (EKS, RDS, ElastiCache with TLS, MSK with SASL/SCRAM), `k8s/overlays/azure` (AKS, Flexible Server, Azure Cache for Redis, Event Hubs Kafka endpoint) and `k8s/overlays/gcp` (GKE, Cloud SQL with an optional Auth Proxy sidecar, Memorystore, Managed Kafka) follow the repository's other projects: a SecretStore and an ExternalSecret write `ledger-secrets` (`DATABASE_URL` with `sslmode=require`, `REDIS_URL` with `rediss://`, the `KAFKA_*` client settings) from the cloud's secret manager, a workload identity service account, and a load balancer that sends `/v1`, `/healthz` and `/readyz` to the API and everything else to the UI. Every `REPLACE_WITH_...` placeholder has to be filled from your own cloud resources first.

## API

All bodies are JSON unless noted. Errors are `application/problem+json` with `type`, `title`, `status`, `detail`, `code`, `instance` and `request_id`. Every mutating POST needs `Idempotency-Key`.

| Method and path | What it does |
|-----------------|--------------|
| `POST /v1/accounts` | Create an account (`code`, `type` ASSET, LIABILITY, REVENUE, EXPENSE or EQUITY, `currency`); system codes are reserved |
| `GET /v1/accounts/{id}` | One account |
| `GET /v1/accounts/{id}/balance` | Debits, credits and the balance on the account's normal side |
| `GET /v1/accounts/{id}/postings?limit=` | Latest postings, newest first |
| `POST /v1/merchants` | Create a merchant (`id`, `name`, optional `fee_bps`, `fee_fixed`) with one `merchant:<id>` account per currency |
| `POST /v1/payments` | Create and authorize a payment (`merchant_id`, `amount`, `currency`, optional `customer_ref`, `description`, `capture: true` to capture at once); 201 |
| `POST /v1/payments/{id}/capture` | Capture the authorized amount, or a smaller `amount` |
| `POST /v1/payments/{id}/void` | Release the hold |
| `POST /v1/payments/{id}/refunds` | Refund `amount` (with an optional `reason`), partial or full |
| `GET /v1/payments/{id}` | Payment with `allowed_actions`, `history`, `refunds`, `ledger_transaction_ids` |
| `GET /v1/payments?state=&merchant_id=` | Payment list |
| `GET /v1/ledger/transactions/{id}` | A ledger transaction with its postings and totals per currency |
| `GET /v1/ledger/trial-balance` | Every account per currency, and whether each currency balances |
| `POST /v1/reconciliations` | Settlement file as `text/csv` or `multipart/form-data` (part `file`), up to 10 MB; 201 new, 200 same file |
| `GET /v1/reconciliations/{id}` | A stored report |
| `GET /healthz` | Liveness, no dependency checks |
| `GET /readyz` | Readiness: 503 when the store is unreachable |
| `GET /metrics` | Prometheus text: requests, transitions, replays, relay and consumer counters, outbox pending, journal size |

Settlement file columns: `processor_ref`, `payment_id`, `amount`, `currency`, `status`, `settled_at` (a BOM, any column order and blank lines are accepted; extra columns are ignored).

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `DATABASE_URL` | unset (memory) | Postgres URL; `sslmode` in the URL reaches libpq |
| `DB_POOL_MIN`, `DB_POOL_MAX` | 1, 10 | Connection pool size |
| `DB_MIGRATE_ON_START` | true | Apply migrations when the API starts |
| `REDIS_URL`, `REDIS_KEY_PREFIX`, `REDIS_CA_CERT` | unset, `ledger-py:`, unset | Redis fast path |
| `KAFKA_BOOTSTRAP_SERVERS` | unset (in-process projection) | Kafka brokers |
| `KAFKA_TOPIC_PREFIX` | `ledger-py` | Prefix of both topics and the consumer group |
| `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR`, `KAFKA_CREATE_TOPICS` | 6, 1, false | Topic creation |
| `KAFKA_MAX_ATTEMPTS`, `KAFKA_RETRY_BACKOFF_MS`, `KAFKA_RETRY_BACKOFF_MAX_MS` | 5, 200, 5000 | Consumer retries before the DLT |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*`, `KAFKA_SSL_CA_LOCATION` | PLAINTEXT | Managed Kafka |
| `OUTBOX_RELAY_ENABLED`, `OUTBOX_RELAY_INTERVAL_S`, `OUTBOX_BATCH` | true, 0.5, 200 | Relay thread in the API |
| `DEFAULT_FEE_BPS`, `DEFAULT_FEE_FIXED` | 290, 30 | Merchant fee when a merchant gives none |
| `PROCESSOR_MAX_AMOUNT` | 5000000 | Simulated processor declines above this |
| `IDEMPOTENCY_TTL_S` | 86400 | Idempotency key lifetime |
| `LOG_LEVEL`, `REPLICA_ID` | INFO, host name | Logging |

## Tests

```bash
make test             # offline: python -m pytest
```

Offline: **188 passed, 14 skipped** (local run). The 14 integration tests skip themselves without services, and an autouse fixture removes `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` so offline tests never touch a real service.

| Kind | Where | Count | What it covers |
|------|-------|-------|----------------|
| Unit | `tests/unit` | 182 | money and fee rounding, the state machine, every ledger effect, balanced and unbalanced transactions, the API with every error code, idempotency (replay, 422, 409, takeover after 30 s, 4xx stored and 5xx released, 20 concurrent identical requests on the memory store, Redis fast path and Redis outage with a fake), reconciliation outcomes and parsing, the event codec and schema, the relay and the consumer with fake Kafka clients (broker down, buffer full, poison records, retries, stop without commit), settings, logging and metrics |
| Regression | `tests/regression` | 6 | goldens in `tests/fixtures/golden/` for both reconciliation reports, the trial balance, the demo summary, the statements and a fee table, plus the committed CSVs in `data/` |
| Integration | `tests/integration` | 14 | on real Postgres, Redis and Kafka (below) |
| Web UI | `frontend/tests` | 25 | the HTTP client against a mocked API (respx), the table builders, and every page with `streamlit.testing.v1.AppTest` |

Regenerate the goldens after an intended change with `make update-goldens` (`UPDATE_GOLDENS=1 python -m pytest tests/regression`) and review the diff; `make data` rewrites the sample CSVs.

Integration tests are selected by the `integration` marker (with `postgres`, `redis` and `kafka` markers per need). Each test uses its own Postgres schema, its own Redis key prefix and its own Kafka topics, and removes them afterwards.

| Command | Needs | Result (local run) |
|---------|-------|--------------------|
| `make integration` (`DATABASE_URL=... REDIS_URL=... KAFKA_BOOTSTRAP_SERVERS=... python -m pytest tests/integration`) | PostgreSQL, Redis, Kafka | 14 passed |
| `make test-all` (all three variables, `python -m pytest`) | all three | 202 passed |

They cover the full payment flow with cached balances equal to the postings, system account ids equal across stores, the database rejecting an unbalanced or single-posting transaction written around the service, the append-only triggers, migrations applied once with checksums, pooled connections keeping their row factory, the seeded demo on Postgres reproducing the in-memory goldens exactly, 20 concurrent identical requests, racing captures with different keys (one 200, nine 409), 16 concurrent payments and refunds on shared accounts with no deadlock or drift, the Redis cache and Redis failure, and the outbox through a live broker to the statements consumer with order per payment and a poison record in the DLT. They were run here against PostgreSQL 16, Redis 7 and Apache Kafka 3.9 on localhost. `ruff check` and `ruff format --check` pass for the service and the UI. GitHub Actions runs the offline suite and the demo on Python 3.12 and 3.13, the UI tests, the integration tests with service containers, and the container checks.

## Limitations

- `missing_in_file` lists every captured payment that has not settled yet, including ones captured after the file's cut-off, because the file carries no cut-off time. A real reconciler would bound it by date.
- A refund after settlement takes money out of `cash:clearing`, which can leave that asset account with a credit balance until the next settlement; the demo shows this in EUR and INR.
- Settlement expects the gross captured amount per payment; netting, fees charged by the processor, chargebacks and FX are out of scope.
- The processor is a simulated stand-in. There is no authentication on the API; it is meant to sit behind a gateway.
- Merchant statements are built and stored but not exposed over HTTP.
- The Docker, Compose and Kubernetes files were not run here (no Docker daemon or cluster); CI builds and renders them. The cloud overlays need the repository's Terraform to provide this project's secrets and identities.

## Project structure

```
ledger/
  api.py           FastAPI app, request models, middleware, problem+json, runtime wiring
  service.py       LedgerService: payments, transitions, journal effects, reconciliation, trial balance
  idempotency.py   Idempotency-Key executor: replay, mismatch, in progress, takeover
  cache.py         Redis fast path for completed responses
  domain.py        states, transitions, account types and normal sides
  money.py         currencies, minor units, round-half-even fee
  processor.py     simulated processor (stand-in)
  reconciliation.py  settlement file parsing
  views.py         JSON response shapes
  relay.py         outbox relay (thread and CLI)
  consumer.py      merchant statements consumer group with retries and DLT
  events/          codec, JSON Schema, Kafka topic and client config
  store/           base protocol, memory store, Postgres store, statement projection
  db.py, migrate.py  pool, migration runner and CLI
  demo.py          200 payment demo and settlement file builder
  config.py, logging_setup.py, metrics.py, ids.py, errors.py
migrations/        001 ledger core, 002 payments, outbox and idempotency, 003 reconciliation and statements
schemas/           payment-event.v1.json
data/              settlement-day1.csv, settlement-day2.csv (synthetic)
tests/unit, tests/regression, tests/integration, tests/fixtures/golden
frontend/          Ledger Console (Streamlit): app.py, pages/, ledger_ui/ (client, state, views), tests/, Dockerfile
k8s/base, k8s/overlays/{local,aws,azure,gcp}
Dockerfile, docker-compose.yml, Makefile, pyproject.toml, requirements.txt, requirements-dev.txt
```

## Built with AI assistance

This project was developed with Claude Code as an AI coding assistant. Every number in this README was produced by running the code in this repository locally on synthetic data, with PostgreSQL, Redis and Kafka on localhost for the shared mode. The Docker and Kubernetes commands were not run here.

## License

MIT, see [LICENSE](LICENSE).
