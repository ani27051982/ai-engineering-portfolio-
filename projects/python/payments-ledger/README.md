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
![Keycloak 26.8](https://img.shields.io/badge/Keycloak-26.8-4D4D4D?logo=keycloak&logoColor=white)
![pytest tested](https://img.shields.io/badge/pytest-tested-0A9EDC?logo=pytest&logoColor=white)

A reference implementation of the money side of a payments platform. A FastAPI service takes payments through a strict state machine (authorize, capture, void, refund, settle) and records every movement of money in a double-entry journal: each transaction has at least two postings, debits equal credits per currency, and the journal is append-only, so a correction is always a reversal. Every mutating request carries an `Idempotency-Key`, so a client that times out and retries gets the stored response instead of a second charge. A reconciliation endpoint takes the processor's daily settlement file (CSV), matches it against the ledger, settles the matched payments and returns a report that is the same every time the same file is sent.

The service runs in two modes. With no external services it is one process with an in-memory store, which is how the offline tests, `make run` and `make demo` work. With `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` set, any number of stateless API replicas share one system: PostgreSQL is the system of record (journal, cached balances, payments, events, outbox, idempotency keys, reconciliation reports, statements) and enforces the double-entry rules itself with a deferred constraint trigger; Redis holds completed idempotent responses as a fast path; every payment event goes through a transactional outbox to Kafka, and a consumer group builds daily merchant statements from it. A Streamlit web UI, the Ledger Console, lists payments with their state, shows a payment's timeline and postings, shows account balances and the trial balance, and uploads a settlement file to show the reconciliation report (see [Web UI](#web-ui)). In front of all of it stands a sign-in gateway with Keycloak: five roles, a system account for each merchant, and every payment step keeps who took it (see [Sign-in](#sign-in)). All merchants, customers and the processor are invented; money is always integer minor units.

## Architecture

![Architecture: sign-in through the gateway and Keycloak, API replicas, idempotency, journal and outbox in one Postgres transaction, Kafka statements consumer, reconciliation. The color key is in the picture](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    OP["Person's browser"] -->|"cookie"| GW["Sign-in gateway<br/>limits, circuit breaker"]
    CL["Merchant's system"] -->|"its own token"| GW
    GW <-->|"sign-in, renewal"| KC["Keycloak<br/>five roles"]
    GW <-->|"pages; it asks the API<br/>for the person"| UI["Ledger Console (Streamlit)<br/>payments, accounts,<br/>trial balance, reconciliation"]
    GW -->|"/api/v1/* with the caller's token<br/>POST /v1/payments, /capture, /void, /refunds<br/>Idempotency-Key"| API["API replicas<br/>token and role check<br/>FastAPI, problem+json"]
    KC -->|"public keys"| API
    GW <-->|"sessions"| RD
    API <-->|"completed responses, up to 24 h"| RD[("Redis DB 11<br/>ledger-py:idem:*")]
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

    CSV["Settlement CSV"] -->|"POST /v1/reconciliations"| GW
    API -->|"matched rows: D bank:settlement,<br/>C cash:clearing; report stored by file hash"| PG
    TX --- PG
```

</details>

![Deployment on Kubernetes: load balancer, Keycloak, gateway, console, API and consumer pods, data services and platform on AWS, Azure or Google Cloud. The color key is in the picture](docs/deployment.png)

### Request flow

Before all of this the API checks the caller's token and role (see [Sign-in](#sign-in)).

1. The API validates the body (strict integers, no unknown fields) and requires an `Idempotency-Key` of 1 to 255 characters on every mutating POST.
2. Redis is checked for a completed response under the key; then the `idempotency_keys` row is inserted or locked. A completed key with the same request replays the stored response with `Idempotent-Replayed: true`; the same key with a different method, path or body is a 422 `idempotency_key_reused`; a key whose first request is still running is a 409 `request_in_progress` with `Retry-After`. A running request renews its `IN_PROGRESS` row every 10 seconds on a connection of its own, so a row that was not renewed for 30 seconds has lost its owner and can be taken over. The renewals stop after 10 minutes (20 lock timeouts), so a request that hangs does not keep its key; if it wakes up after a takeover, it is rolled back.
3. The state machine checks the move (`CREATED`, `AUTHORIZED`, `CAPTURED`, `SETTLED`, `VOIDED`, `FAILED`, `PARTIALLY_REFUNDED`, `REFUNDED`); an illegal move is a 409 `illegal_transition` with the current state.
4. The journal posts a balanced transaction. The cached balance rows of every account the request will touch are locked at once, `ORDER BY account_id FOR UPDATE` (also for `capture: true`, which writes two transactions), so two requests touching the same accounts always lock in the same order and never deadlock.
5. A `payment_events` row and an `outbox` row are written in the same transaction.
6. The idempotency row is completed with the response in the same commit, so a response is never stored for a change that rolled back, and a change is never committed without its response.

## Design decisions

- **Money is `int` minor units everywhere.** No float and no `Decimal` in the code, the JSON or the database (`bigint`). The fee is `round_half_even(amount * fee_bps / 10000) + fee_fixed` computed with integer arithmetic (defaults 290 bps + 30), capped at the captured amount. Four currencies: USD, EUR, INR, GBP.
- **Double entry is enforced twice.** `LedgerService` refuses an unbalanced transaction before it reaches the database, and migration `001` adds a deferred constraint trigger that checks at commit that a transaction has at least two postings (migration `004` adds the case of none at all), that debits equal credits per currency, and that each posting's currency is its account's currency. Further triggers reject `UPDATE`, `DELETE` and `TRUNCATE` on the journal tables. The integration tests write around the service to prove the database alone rejects bad data.
- **Ledger effects per transition.** Authorize: debit `auth:receivable`, credit `auth:holds`. Void: the exact reverse of the authorize transaction (`reverses_transaction_id` points at it). Capture: reverse the whole hold, debit `cash:clearing` by the amount, credit `merchant:<id>` by amount minus fee, credit `revenue:fees` by the fee (one five-posting transaction). Refund: debit the merchant, credit `cash:clearing`; the fee is not returned. Settle: debit `bank:settlement`, credit `cash:clearing`.
- **Cached balances, verified.** `account_balances` holds a running debit and credit total per account, updated under the row lock in the same transaction as the postings. `verify_balances()` recomputes every balance from the postings; the tests and the demo assert it finds no drift.
- **Idempotency in Postgres, Redis only as a cache.** The `idempotency_keys` table (primary key: scope and key) is the source of truth, so the guarantee holds with Redis down. The scope is the merchant of the request, so two merchants may use the same key. Deterministic 4xx results (illegal transition, not found, an amount or a settlement file that is refused) are stored and replayed like successes; 5xx results release the key so a retry runs again. A body that does not fit the request model at all (`amount: 10.5`, an unknown field) is refused before the key is claimed, so the same key still works with a corrected body. A key can be used again 24 hours after its first request.
- **Declines are payments too.** The simulated processor declines a `customer_ref` containing `decline` and amounts over `PROCESSOR_MAX_AMOUNT`; the API answers 201 with state `FAILED` and a `failure_reason`, and no ledger postings are written. It is labelled as a stand-in and makes no network call.
- **Reconciliation is idempotent by file hash.** The report is stored with the SHA-256 of the file; the same file returns the stored report with 200 instead of 201. A row is matched by `payment_id`, then by `processor_ref`; a row whose reference is not the one of the payment its id names (another payment's or nobody's) settles nothing and is reported as `missing_in_ledger` with that detail. The whole file is one transaction, all or nothing. Its payments are locked in id order until it ends, but the shared balance rows only for its last statements, so other captures and refunds go on. The settlement is booked at the time of the upload: the file's `settled_at` is checked, not stored. Outcomes, checked in this order per row: `duplicate_in_file`, `missing_in_ledger`, `currency_mismatch`, `already_settled`, `missing_in_ledger` (not captured), `amount_mismatch`, `matched`; captured payments with no row are `missing_in_file`. A payment fully refunded before settlement still settles (the money did move), with a `payment.settled` event whose state does not change.
- **Deterministic ids and clock for goldens.** The service takes an id generator and a clock. The demo and the regression tests seed both, so two runs, and a run on Postgres instead of memory, produce byte-identical reports.
- **Structured logs.** The stdlib `logging` module is configured once to write JSON lines with the request id (taken from `X-Request-ID` or generated), the idempotency scope and key, transitions, failed relay passes, consumer retries and dead letters. Amounts are logged; nothing secret is.

## Quick start

```bash
python -m venv .venv && . .venv/bin/activate
make install          # requirements-dev.txt
make test             # unit and regression tests, no services needed
make demo             # 200 synthetic payments in process, then the reports
make run              # API on http://localhost:8000 with the in-memory store, without sign-in
make ui-install && make ui   # Ledger Console on http://localhost:8501 (start the API first)
```

Everything, with sign-in: `docker compose up --build`, then open http://localhost:8080 and sign in as `omar` with the password `payments-ledger-local`. The other names are under [Sign-in](#sign-in).

A short session against `make run` (responses trimmed; ids are random UUIDs):

```bash
curl -s localhost:8000/readyz
# {"ready":true,"checks":{"store":"ok (memory)","kafka":"off (in-process projection)"}}

curl -s -X POST localhost:8000/v1/merchants -H 'content-type: application/json' -H 'Idempotency-Key: m-1' \
  -d '{"id":"acme-books","name":"Acme Books (fictional)","fee_bps":290,"fee_fixed":30}'
# {"id":"acme-books",...,"accounts":{"EUR":"...","GBP":"...","INR":"...","USD":"..."}}

PAYMENT=$(curl -s -X POST localhost:8000/v1/payments -H 'content-type: application/json' -H 'Idempotency-Key: pay-1' \
  -d '{"merchant_id":"acme-books","amount":10000,"currency":"USD","customer_ref":"cust-1"}')
ID=$(echo "$PAYMENT" | python3 -c 'import json, sys; print(json.load(sys.stdin)["id"])')
echo "$PAYMENT"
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

The `make` targets expect a role `portfolio` (password `portfolio`) and a database `ledger_py` on `localhost:5432`, Redis on 6379 and Kafka on 9092. Create the role and the database once, as a PostgreSQL superuser:

```bash
psql -U postgres -c "CREATE ROLE portfolio LOGIN PASSWORD 'portfolio'"
createdb -U postgres -O portfolio ledger_py
```

With a real database the API insists on sign-in, and `make run-shared` names the Keycloak of Docker Compose on `:8082` (`docker compose up --detach --wait keycloak`). `make services` starts that and the three stores. With the services of the compose file, add `DATABASE_URL=postgresql://ledger:ledger@localhost:5432/ledger_py` to each `make` command.

```bash
make migrate        # applies the seven files in migrations/
make run-shared     # API on :8000 with DATABASE_URL, REDIS_URL (DB 11) and Kafka (prefix ledger-py)
make consumer       # merchant statements consumer group
make demo-live      # the same demo over HTTP against the running API, signed in as the test system demo-robot
```

The same demo run over HTTP against one API process on PostgreSQL 16, Redis 7 (DB 11) and Kafka 3.9 on localhost, with the statements consumer running, produced the same states, the same two reconciliation summaries and the same trial balance (529 transactions, the same totals per currency) as the in-memory run. Measured in that run, before the sign-in was added:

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

`frontend/` holds the Ledger Console, a Streamlit app that talks to the API over HTTP only (`API_BASE_URL`, default `http://localhost:8000`). With sign-in, its server asks the API through the gateway with the cookies of the person in front of the page, so the API sees that person and not the console. What it read for one person is never shown to another. It has four pages:

- **Payments**: the payments list with a colored state badge, filters by state and merchant, and counts per state (it loads the latest 200 that match and says so when there are more); picking a payment shows its amounts and fee, the allowed actions, the event timeline with who took each step, and every posting of its ledger transactions.
- **Accounts**: pick any account from the trial balance to see its balance on its normal side and its latest postings.
- **Trial balance**: one table per currency with debits, credits and balances per account, and a clear error if any currency does not balance.
- **Reconciliation**: upload or paste a settlement CSV, run it (the Idempotency-Key is derived from the file's hash, so pressing the button twice replays) and see the summary and the rows filtered by outcome; a stored report can be opened by id and says who uploaded its file. Only finance sees the upload.

The UI is read only apart from the reconciliation upload. The sidebar shows whether the API is ready and which store it uses.

## Data stores

### PostgreSQL (`DATABASE_URL`)

Seven numbered migrations in `migrations/`, applied by `python -m ledger.migrate` (or at API start when `DB_MIGRATE_ON_START=true`) under an advisory lock, each in its own transaction, with a checksum per file so an edited migration is refused. A migration that finds a table in use gives way after half a second and tries again, so payments go on during a rolling update; while a settlement file runs, `004` and `005` wait for its end:

- `001_ledger_core.sql`: `accounts`, `account_balances`, `ledger_transactions`, `postings`, the balance trigger, the append-only triggers, and the system accounts per currency (`cash:clearing`, `bank:settlement`, `revenue:fees`, `auth:holds`, `auth:receivable`) with ids derived from code and currency, so every database gets the same ids.
- `002_payments_outbox_idempotency.sql`: `merchants`, `payments` (with a version column for optimistic checks), `payment_events` (append-only), `refunds`, `outbox`, `idempotency_keys`.
- `003_reconciliation_statements.sql`: `reconciliations` (report and file hash), `merchant_statements`, `processed_events`.
- `004_journal_guards.sql`: refuses a ledger transaction without postings.
- `005_payment_events_guard.sql`: refuses `TRUNCATE` of `payment_events`; apart from `004`, so that no transaction locks both tables.
- `006_payment_events_actor.sql` and `007_reconciliations_actor.sql`: `actor_id` and `actor_name`, who took the step. They are empty on rows from before the sign-in and on what old replicas write during the update.

The pool sets `TimeZone=UTC` and `lock_timeout=5s` on each connection; a capture, void or refund waits only 1 second for its payment, and a settlement file 30 seconds for the balance rows, its last step. A connection that died silently is given up after about 40 seconds (TCP keepalives and `tcp_user_timeout`; `keepalives_*` settings in the URL win). When no connection is free within `DB_POOL_TIMEOUT_S`, a lock is not granted in time or the database is down, the API answers 503 `service_unavailable` with `Retry-After`, and the same Idempotency-Key can be sent again. Balance rows are locked in account id order, payments by id, and reconciliation and the relay use advisory locks.

### Redis (`REDIS_URL`, DB 11, key prefix `ledger-py:`)

Only completed idempotent responses, under `ledger-py:idem:<sha256(scope, key)>` with the remaining TTL of the database row. A Redis error is counted (`ledger_redis_errors_total`), the request falls back to Postgres and Redis is left alone for 5 seconds, so an outage does not slow every request; `/readyz` reports Redis as degraded but stays ready. `rediss://` URLs and `REDIS_CA_CERT` are supported for managed Redis.

## Kafka design

| Topic | Partitions | Key | Retention | Producer | Consumer |
|-------|-----------|-----|-----------|----------|----------|
| `ledger-py.payment-events.v1` | 6 (`KAFKA_PARTITIONS`) | `payment_id` | 7 days | outbox relay | `ledger-py.merchant-statements` |
| `ledger-py.payment-events.v1.dlt` | 1 | original key | 30 days | statements consumer | none (inspection and replay) |

- **Transactional outbox.** A transition, its postings, its `payment_events` row and its `outbox` row commit together, so Kafka never sees an event for a change that rolled back and never misses one that committed. The relay reads unpublished rows in order, publishes them and marks them published. Every API replica runs the relay thread; `pg_try_advisory_xact_lock` lets only one drain at a time, so per-payment order is kept. `python -m ledger.relay` runs it on its own.
- **Idempotent producer.** `acks=all`, `enable.idempotence=true`, lz4 compression (`KAFKA_COMPRESSION`); a record counts as sent only after the delivery report. A failed publish leaves the row unpublished for the next pass, so delivery is at least once.
- **Messages.** JSON value with sorted keys, validated against `schemas/payment-event.v1.json`; headers `event-type`, `schema-version` and `content-type`. Each event carries a per-payment `sequence`, so a consumer can see order and gaps.
- **Consumer.** Manual commit and cooperative-sticky assignment. Each event is applied in one Postgres transaction that first inserts `(consumer_group, event_id)` into `processed_events`, so a redelivered event changes nothing. Offsets are committed synchronously after the batch is in the database. A record that cannot be decoded or fails schema validation goes to the DLT at once; a record that keeps failing is retried with exponential backoff (`KAFKA_MAX_ATTEMPTS`, `KAFKA_RETRY_BACKOFF_MS`, `KAFKA_RETRY_BACKOFF_MAX_MS`) and then dead-lettered with `retries-exhausted`. If the database itself is down, the consumer stops without committing instead of dead-lettering good records; on restart it reads them again. DLT records keep the key, value and headers and add `dlt-reason`, `dlt-error-type`, `dlt-error-message`, `dlt-attempts`, `dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset`, `dlt-consumer-group` and `dlt-failed-at`; a record too large to be copied with them goes without its value and headers and says so in `dlt-value-omitted`.
- **Without Kafka.** The API applies the outbox to the statement projection in process, so the offline mode has the same statements.
- **Managed Kafka.** `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` and `KAFKA_SSL_CA_LOCATION` reach every client; `KAFKA_CREATE_TOPICS=true` makes the API create both topics with `KAFKA_REPLICATION_FACTOR` when it starts; if Kafka is down then, the API starts anyway and the relay creates them before its first publish. Azure Event Hubs accepts only gzip or no compression, so its overlay sets `KAFKA_COMPRESSION=gzip`.

## Run on Docker and Kubernetes

The Compose stack was run here, with images built from the same files on this machine: the browser tests and the demo pass against it. CI builds every image itself, starts the stack, runs the same tests, and renders every overlay with `kubectl kustomize`.

### Docker Compose

```bash
docker compose up --build
open http://localhost:8080         # sign in as omar, fiona, ... with the password payments-ledger-local
make demo-compose                  # the demo through the gateway, signed in as demo-robot
```

The stack: Postgres (pgvector image), Redis, Kafka in KRaft mode, a one-shot topic job, a migration job, two API replicas, the statements consumer, the UI, Keycloak on `:8082` and the sign-in gateway on `:8080`, which is the only way to the API and the UI. Every port answers to this computer only. The image is multi-stage, runs as user 10001 and has a health check on `/healthz`.

### Kubernetes with kind

```bash
docker build -t payments-ledger-py:local .
docker build -t payments-ledger-py-ui:local frontend
docker build -t sign-in-gateway:local ../../../shared/sign-in-gateway
docker build -t sign-in-keycloak:local ../../../shared/sign-in-gateway/keycloak
kind load docker-image payments-ledger-py:local payments-ledger-py-ui:local sign-in-gateway:local sign-in-keycloak:local
kubectl create namespace identity
kubectl -n identity create configmap realm-payments-ledger-python \
  --from-file=payments-ledger-python.json=sign-in/realm-local.json
kubectl apply -k ../../../shared/sign-in-gateway/k8s/keycloak/overlays/local
kubectl apply -k k8s/overlays/local
kubectl -n identity port-forward svc/keycloak 8082:80 &          # the sign-in page
kubectl -n payments-ledger-py port-forward svc/gateway 8080:80   # http://localhost:8080, password local-development-only
```

`k8s/base` has the API Deployment (an init container runs the migrations, readiness on `/readyz`, liveness on `/healthz`, a preStop pause, a read-only root filesystem), its Service, an HPA (2 to 6 replicas on CPU) and a PDB, the statements consumer Deployment and PDB, and the UI (one replica, because Streamlit keeps an open page in its memory). It also takes in the sign-in gateway from `shared/sign-in-gateway/k8s/gateway`, with its settings in the ConfigMap `gateway-config` and the Secret `gateway-secrets`. Its network rules let only the gateway reach the API and the UI. The local overlay adds single-replica Postgres, Redis and Kafka and a topic job.

### Run on AWS, Azure or Google Cloud

`k8s/overlays/aws` (EKS, RDS, ElastiCache with TLS, MSK with SASL/SCRAM), `k8s/overlays/azure` (AKS, Flexible Server, Azure Cache for Redis, Event Hubs Kafka endpoint) and `k8s/overlays/gcp` (GKE, Cloud SQL with an optional Auth Proxy sidecar, Memorystore, Managed Kafka) follow the repository's other projects: a SecretStore and an ExternalSecret write `ledger-secrets` (`DATABASE_URL` with `sslmode=require`, `REDIS_URL` with `rediss://`, the `KAFKA_*` client settings) from the cloud's secret manager, a workload identity service account, and a load balancer that sends everything to the sign-in gateway (on Azure through Gateway API, because support for the managed NGINX ended in November 2026) and leaves Streamlit's live connection and long uploads open. The gateway has an ExternalSecret of its own and never sees the database. Keycloak comes first and once for all projects: `kubectl apply -k sign-in`, then `shared/sign-in-gateway/k8s/keycloak/overlays/<cloud>`. Each cloud also admits only the source ranges you set (`REPLACE_WITH_ALLOWED_CIDRS` on AWS and Azure, a Cloud Armor policy on Google Cloud); widen them when you open the project. Only a cluster that enforces NetworkPolicy keeps other pods away from the API and the UI. The comments point at the outputs of the repository's `infra/terraform`; for those to exist, `payments-ledger-py` has to be added to its `projects` list, which this project does not change. Every `REPLACE_WITH_...` placeholder has to be filled from your own cloud resources first.

Every overlay renders with `kubectl kustomize` (base 19 objects, local 30, aws 24, azure 25, gcp 27), the workflow renders all of them, and a real Kubernetes 1.35 API server accepted them in a dry run. No pod was started from them, none was applied to a real cloud, and no managed service was contacted.

## Sign-in

![Inside the sign-in: the page's gate and forms, the gateway, the token and role checks, the services that keep who did it, and the stores. The color key is in the picture](docs/sign-in.png)

People sign in on Keycloak's page. The [sign-in gateway](../../../shared/sign-in-gateway) keeps their token on the server and gives the browser a cookie that scripts can't read. It passes each request on with the caller's token, and the API checks the token and the role again, for every route, before it reads the request.

| Role | May |
|---|---|
| `auditor` | see everything: payments, accounts, trial balance, reports, and who did what |
| `payments-operator` | also create, capture and void payments. Needs a second step in a cloud |
| `finance` | also refund payments and upload settlement files. Needs a second step in a cloud |
| `admin` | also add merchants and accounts. Needs a second step in a cloud |
| `merchant` | a merchant's own system, not a person: create, capture, void, refund and see its own payments. The payments of others don't exist for it |

- **One table for both ledgers.** `permissions.json` names every route and its roles. The Java and the Python ledger hold the same file, GitHub Actions compares the two, and a route without a line stops the server at start (`ledger/auth.py`).
- **A merchant never sees another's payment, even with a repeated key.** The token of a merchant's system names its merchant (`merchant_id`), and that decides before the Idempotency-Key is used. Somebody else's payment is a 404, like one that never was.
- **Who did it.** Every payment step and every settlement file keeps the account's id, which never changes, and the name it had. The history of `GET /v1/payments/{id}` and `GET /v1/reconciliations/{id}` show the name as `by`, to people only: a merchant's system does not learn who works here. The answer to a change never carries it, because that answer is stored and replayed.
- **Keycloak away?** The API goes on with the public keys it has. A token it can't check at all gets a 503 `sign_in_unavailable` and not a 401, so nobody is told to sign in again for nothing.
- **Without sign-in** (`make run`, `make ui`) the API answers to this computer only, the page says so, and the API refuses to start with `DATABASE_URL`.

`docker compose up --build` has one test person for each case. The password of all of them is `payments-ledger-local` (`TEST_PASSWORD`):

| Name | Roles |
|---|---|
| `ava`, `omar`, `fiona`, `adam` | auditor, payments operator, finance, admin |
| `sam` | payments operator and finance |
| `nora` | none yet |

A merchant's system gets a token of its own and calls the same address. The realm for your own computer has two, `acme-books` and `nimbus-cafe`, and `demo-robot` for the demo:

```bash
TOKEN=$(curl -s localhost:8082/realms/payments-ledger-python/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=acme-books -d client_secret=local-merchant-secret | jq -r .access_token)
curl -s -X POST localhost:8080/api/v1/payments -H "Authorization: Bearer $TOKEN" -H 'Idempotency-Key: shop-1' \
  -H 'Content-Type: application/json' -d '{"merchant_id":"acme-books","amount":10000,"currency":"USD"}'
curl -s localhost:8080/api/v1/payments -H "Authorization: Bearer $TOKEN"      # only its own
```

The merchant has to exist first: `make demo-compose` creates them, or `adam` does. In a cloud a merchant signs its request for a token with its own key, and no secret is shared. Accounts, roles and systems are described in `sign-in/sign-in.json`; `make realm` writes the two realm files from it.

What it costs, for a payment read one after the other over HTTP, on a machine with 4 cores that runs everything: 3.5 to 4.2 ms before the sign-in was added, 4.4 to 4.8 ms with the token check, 9.1 to 10.3 ms through the gateway (medians of 600 reads). With eight callers at once it went from 26 to 28 ms to 29 to 31 ms; creating and capturing payments stayed at 47 to 48 a second.

## API

The paths below are the API's own. Through the gateway they start with `/api`, and `permissions.json` says who may use each.

All bodies are JSON unless noted. Errors are `application/problem+json` with `type`, `title`, `status`, `detail`, `code`, `instance` and `request_id`. Every mutating POST needs `Idempotency-Key`. No or an ended sign-in is a 401 `unauthenticated`, a role that is not enough a 403 `forbidden`, and a token that can't be checked just now a 503 `sign_in_unavailable`.

| Method and path | What it does |
|-----------------|--------------|
| `GET /v1/me` | Who is asking, with which roles; `sign_in` is `false` when sign-in is off |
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
| `POST /v1/reconciliations` | Settlement file as `text/csv` or `multipart/form-data` (part `file`), up to 10 MB and 50,000 rows; 201 new, 200 same file, 503 while another file runs |
| `GET /v1/reconciliations/{id}` | A stored report |
| `GET /healthz` | Liveness, no dependency checks |
| `GET /readyz` | Readiness: 503 when the store is unreachable |
| `GET /metrics` | Prometheus text: requests, ledger transactions, refused transitions, replays, reconciliation outcomes, relay counters, Redis errors, outbox pending, journal size (the statements consumer is another process and logs its counters when it stops) |

Settlement file columns: `processor_ref`, `payment_id`, `amount`, `currency`, `status`, `settled_at` (a BOM, any column order and blank lines are accepted; extra columns are ignored). A quoted field cannot contain a line break: a quote that is never closed would otherwise swallow the rows after it. JSON bodies are limited to 64 KB; a larger body, or a file over 10 MB, is refused with 413 while it is still arriving.

A settlement file took about 1.3 ms a row in a local run on PostgreSQL 16 (50,000 rows in 63 s), so the largest one keeps its caller waiting for a minute or two; captures in the same currency went on meanwhile, the slowest in 0.22 s. A client that gives up can send the same request again: 409 while the first is running, then the stored report.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `OIDC_ISSUER_URI`, `OIDC_AUDIENCE` | unset | The Keycloak realm and the audience a token must have. Unset: no sign-in, this computer only |
| `OIDC_JWKS_URI` | the realm's own | Where to read the public keys, when the API reaches Keycloak by another name than the browser |
| `DATABASE_URL` | unset (memory) | Postgres URL; `sslmode` in the URL reaches libpq |
| `DB_POOL_MIN`, `DB_POOL_MAX`, `DB_POOL_TIMEOUT_S` | 1, 10, 3 | Connection pool size, and how long a request waits for a free connection |
| `DB_MIGRATE_ON_START` | true | Apply migrations when the API starts |
| `REDIS_URL`, `REDIS_KEY_PREFIX`, `REDIS_CA_CERT` | unset, `ledger-py:`, unset | Redis fast path |
| `KAFKA_BOOTSTRAP_SERVERS` | unset (in-process projection) | Kafka brokers |
| `KAFKA_TOPIC_PREFIX` | `ledger-py` | Prefix of both topics and the consumer group |
| `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR`, `KAFKA_CREATE_TOPICS` | 6, 1, false | Topic creation |
| `KAFKA_COMPRESSION` | `lz4` | `none`, `gzip`, `snappy`, `lz4` or `zstd`; Azure Event Hubs accepts only `gzip` or `none` |
| `KAFKA_MAX_ATTEMPTS`, `KAFKA_RETRY_BACKOFF_MS`, `KAFKA_RETRY_BACKOFF_MAX_MS` | 5, 200, 5000 | Consumer retries before the DLT |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*`, `KAFKA_SSL_CA_LOCATION` | PLAINTEXT | Managed Kafka |
| `OUTBOX_RELAY_ENABLED`, `OUTBOX_RELAY_INTERVAL_S`, `OUTBOX_BATCH` | true, 0.5, 200 | Relay thread in the API |
| `DEFAULT_FEE_BPS`, `DEFAULT_FEE_FIXED` | 290, 30 | Merchant fee when a merchant gives none |
| `PROCESSOR_MAX_AMOUNT` | 5000000 | Simulated processor declines above this |
| `IDEMPOTENCY_TTL_S`, `IDEMPOTENCY_LOCK_TIMEOUT_S` | 86400, 30 | Idempotency key lifetime; how long after its last renewal a running request counts as dead (it is renewed for 20 times as long at most) |
| `LOG_LEVEL`, `REPLICA_ID` | INFO, host name | Logging |

## Tests

```bash
make test             # offline: python -m pytest
make test-browser     # every role signs in with a real browser; needs `docker compose up` in another terminal
```

Offline: **326 run, 27 skipped**. The 27 integration tests skip themselves without services, and an autouse fixture removes `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` so offline tests never touch a real service.

| Kind | Where | Count | What it covers |
|------|-------|-------|----------------|
| Unit | `tests/unit` | 320 | the sign-in (every route with every role, no sign-in, an expired token, another project's token, a route missing in the table, Keycloak away, one merchant against another, who did what), money and fee rounding, the state machine, every ledger effect, balanced and unbalanced transactions, the API's error codes, body limits and unusable input, health checks with a silent Redis and with every worker busy, idempotency (replay, 422, 409, lock renewal and its end, takeover after 30 s, 4xx stored and 5xx released, 20 concurrent identical requests on the memory store, Redis fast path and Redis outage with a fake), reconciliation outcomes and parsing, the event codec and schema, the relay and the consumer with fake Kafka clients (broker down at start and later, buffer full, poison and oversized records, retries, stop without commit), settings, logging and metrics |
| Regression | `tests/regression` | 6 | goldens in `tests/fixtures/golden/` for both reconciliation reports, the trial balance, the demo summary, the statements and a fee table, plus the committed CSVs in `data/` |
| Integration | `tests/integration` | 27 | on real Postgres, Redis and Kafka (below) |
| Browser | `frontend/e2e` | 12 | the whole Compose stack: every role signs in on Keycloak's page, does what it may and is refused the rest, no token reaches the browser, a page of another site can change nothing, sign-out ends both sessions, a merchant never sees another's payment |
| Web UI | `frontend/tests` | 42 | the HTTP client against a mocked API (respx), the gate, the roles and the cache of each person, the table builders, and every page with `streamlit.testing.v1.AppTest` |

Regenerate the goldens after an intended change with `make update-goldens` (`UPDATE_GOLDENS=1 python -m pytest tests/regression`) and review the diff; `make data` rewrites the sample CSVs.

Integration tests are selected by the `integration` marker (with `postgres`, `redis` and `kafka` markers per need). Each test uses its own Postgres schema, its own Redis key prefix and its own Kafka topics, and removes them afterwards.

| Command | Needs | Tests |
|---------|-------|--------------------|
| `make integration` (`DATABASE_URL=... REDIS_URL=... KAFKA_BOOTSTRAP_SERVERS=... python -m pytest tests/integration`) | PostgreSQL, Redis, Kafka | 27 |
| `make test-all` (all three variables, `python -m pytest`) | all three | 353 |

They cover the full payment flow with cached balances equal to the postings, system account ids equal across stores, the database rejecting an unbalanced, single-posting or empty transaction written around the service, the append-only triggers, migrations applied once with checksums and without stopping live payments, pooled connections keeping their row factory, the seeded demo on Postgres reproducing the in-memory goldens exactly, 20 concurrent identical requests, racing captures with different keys (one 200, nine 409), 16 concurrent payments and refunds on shared accounts with no deadlock or drift, authorize-and-capture mixed with plain captures, a settlement file that blocks no other payment, keeps its key while it runs, leaves connections free and leaves nothing behind when it fails, a 503 when no connection is free, the limits for dead connections, the Redis cache and Redis failure, and the outbox through a live broker to the statements consumer with order per payment and a poison record in the DLT. All of them were run here against PostgreSQL 16, Redis 7 and Apache Kafka 3.9 on localhost. `ruff check` and `ruff format --check` pass for the service and the UI. GitHub Actions runs the offline suite and the demo on Python 3.12 and 3.13, the UI tests, the integration tests with service containers, the container checks, and the browser tests and the demo on the whole stack.

## Limitations

- `missing_in_file` lists every captured payment that has not settled yet, including ones captured after the file's cut-off, because the file carries no cut-off time. A real reconciler would bound it by date.
- Refund payouts are not modelled. A refund credits `cash:clearing`, and nothing debits the account again when the money leaves the bank, so it keeps a credit for the refunds: once every capture is settled, its balance is minus the sum of all refunds. The demo shows a credit balance in EUR and INR.
- While a settlement file runs, its own payments are locked: a refund of one of them waits 1 second with a pooled connection and is then told to retry in 5 seconds (503). Many such refunds at once can still use up the pool for a moment: in a local run with 60 of them against a pool of 10, all other refunds went through, but one `/readyz` probe in five answered 503. Files run one at a time.
- Nothing deletes old rows: expired idempotency keys (their stored responses include whole reconciliation reports), published outbox rows and `processed_events` stay until you remove them.
- Settlement expects the gross captured amount per payment; netting, fees charged by the processor, chargebacks and FX are out of scope.
- The processor is a simulated stand-in.
- Merchant statements are built and stored but not exposed over HTTP.
- Nobody has to approve another person's refund: `finance` alone can send one, and the history says who did.
- The overlays were checked against a Kubernetes API server and never ran in a cluster. The cloud overlays need the repository's Terraform to provide this project's secrets and identities.

## Project structure

```
ledger/
  api.py           FastAPI app, request models, middleware, problem+json, runtime wiring
  auth.py          the token check, the permission table, Actor (who is asking)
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
migrations/        001 ledger core, 002 payments, outbox and idempotency, 003 reconciliation and statements,
                   004 journal guards, 005 payment events guard, 006 and 007 who did it
permissions.json   every route and its roles, the same file as in the Java ledger
sign-in/           sign-in.json (roles, test people, systems) and the two Keycloak realms made from it
schemas/           payment-event.v1.json
data/              settlement-day1.csv, settlement-day2.csv (synthetic)
tests/unit, tests/regression, tests/integration, tests/fixtures/golden
frontend/          Ledger Console (Streamlit): app.py, screens/, ledger_ui/ (client, state, views), tests/, e2e/ (browser tests), Dockerfile
k8s/base, k8s/overlays/{local,aws,azure,gcp}
Dockerfile, docker-compose.yml, Makefile, pyproject.toml, requirements.txt, requirements-dev.txt
```

## Built with AI assistance

Every number in this README (test counts aside) was produced by running the code in this repository locally on synthetic data, with PostgreSQL, Redis and Kafka on localhost for the shared mode.

## License

MIT, see [LICENSE](LICENSE).
