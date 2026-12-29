# Payments Ledger (Java): Double-Entry Journal, Idempotent Payments, Reconciliation

[![java / payments-ledger](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-payments-ledger.yml/badge.svg)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-payments-ledger.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/java-payments-ledger.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-payments-ledger.yml)
![Java 21](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot 4.2](https://img.shields.io/badge/Spring%20Boot-4.2-6DB33F?logo=springboot&logoColor=white)
![Maven build](https://img.shields.io/badge/Maven-build-C71A36?logo=apachemaven&logoColor=white)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Redis 7](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
![Apache Kafka 3.9](https://img.shields.io/badge/Apache%20Kafka-3.9-231F20?logo=apachekafka&logoColor=white)
![React 19](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)
![TypeScript 5](https://img.shields.io/badge/TypeScript-5-3178C6?logo=typescript&logoColor=white)
![Docker non-root](https://img.shields.io/badge/Docker-non--root-2496ED?logo=docker&logoColor=white)
![Kubernetes kustomize](https://img.shields.io/badge/Kubernetes-kustomize-326CE5?logo=kubernetes&logoColor=white)
![Keycloak 26.8](https://img.shields.io/badge/Keycloak-26.8-4D4D4D?logo=keycloak&logoColor=white)
![JUnit 5](https://img.shields.io/badge/JUnit-5-25A162?logo=junit5&logoColor=white)
![Vitest UI tests](https://img.shields.io/badge/Vitest-UI%20tests-6E9F18?logo=vitest&logoColor=white)

A reference implementation of the money side of a payments platform, in Java 21 and Spring Boot 4.2. The service takes payments through an explicit state machine (authorize, capture, void, refund, settle) and records every movement of money in a double-entry journal: each ledger transaction has at least two postings, debits equal credits per currency, and the journal is append-only, so a correction is always a reversal. Every mutating request carries an `Idempotency-Key`, so a client that times out and retries gets the stored response instead of a second charge. A reconciliation endpoint takes the processor's daily settlement file (CSV), matches it against the ledger, settles the matched payments and returns a report that is the same every time the same file is sent.

The service runs in two modes. With no external services it is one process with in-memory stores, which is how the offline tests, `make run` and `make demo` work. With `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` set, any number of stateless API replicas share one system: PostgreSQL is the system of record (journal, cached balances, payments, events, outbox, idempotency keys, reconciliation reports, statements) and enforces the double-entry rules itself with a deferred constraint trigger; Redis holds completed idempotent responses as a fast path; every payment event goes through a transactional outbox to Kafka, and a consumer group builds daily merchant statements from it. A React web UI lists payments with their state, shows a payment's timeline and postings, shows account balances and the trial balance, and uploads a settlement file to show the reconciliation report (see [Web UI](#web-ui)). In front of all of it stands a sign-in gateway with Keycloak: five roles, a system account for each merchant, and every payment step keeps who took it (see [Sign-in](#sign-in)). All merchants, customers and the processor are invented; money is always integer minor units.

This is the Java twin of [the Python payments ledger](../../python/payments-ledger/). Both expose the same HTTP API, the same error codes, the same ledger effects and the same reconciliation outcomes. The differences are listed in [Differences from the Python implementation](#differences-from-the-python-implementation).

## Architecture

![Architecture: sign-in through the gateway and Keycloak, API replicas, idempotency, journal and outbox in one Postgres transaction, Kafka statements consumer, reconciliation. The color key is in the picture](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    OP["Person's browser"] -->|"cookie"| GW["Sign-in gateway<br/>limits, circuit breaker"]
    CL["Merchant's system"] -->|"its own token"| GW
    GW <-->|"sign-in, renewal"| KC["Keycloak<br/>five roles"]
    GW -->|"pages"| UI["Web UI (React + nginx)<br/>payments, ledger,<br/>trial balance, reconciliation"]
    GW -->|"/api/v1/* with the caller's token<br/>POST /v1/payments, /capture, /void, /refunds<br/>Idempotency-Key"| API["API replicas<br/>token and role check<br/>Spring Boot, problem+json"]
    KC -->|"public keys"| API
    GW <-->|"sessions"| RD
    API <-->|"completed responses, TTL up to 24 h"| RD[("Redis DB 10<br/>ledger-java:*")]
    API <-->|"authorize: simulated, no network"| PSP["Simulated processor"]

    subgraph TX["One Postgres transaction per request"]
        IK["idempotency_keys row<br/>IN_PROGRESS to COMPLETED"]
        SM["payment state change<br/>(row locked, version checked)"]
        JR["ledger transaction + postings<br/>balanced per currency"]
        EV["payment_events row"]
        OB["outbox row"]
    end
    API --> IK & SM & JR & EV & OB

    OB -->|"scheduled relay, advisory lock:<br/>one replica publishes"| KP[["ledger-java.payment-events.v1<br/>3 partitions, key = payment_id"]]
    KP --> SC["Statements worker<br/>group ledger-java.merchant-statements"]
    SC -->|"processed_events dedup,<br/>ack after the DB commit"| PG[("PostgreSQL 16<br/>ledger_java")]
    SC -.->|"invalid at once, others after 3 retries"| DLT[["ledger-java.payment-events.v1.dlt"]]

    CSV["Settlement CSV"] -->|"POST /v1/reconciliations"| GW
    API -->|"matched rows: D bank:settlement,<br/>C cash:clearing; report stored by file hash"| PG
    TX --- PG
```

</details>

![Deployment on Kubernetes: load balancer, Keycloak, gateway, UI, API and worker pods, data services and platform on AWS, Azure or Google Cloud. The color key is in the picture](docs/deployment.png)

### Request flow

Before all of this the API checks the caller's token and role (see [Sign-in](#sign-in)).

1. A body over 10 MB (settlement file) or 1 MB (JSON) is refused with 413 before it is read into memory. Spring MVC binds the body to typed records and the services validate it: malformed JSON, wrong types and bad values are a 400 `validation_error`, and a value is never converted, so `99.99` or `"250"` for an amount is refused and not rounded or parsed. Unknown fields are ignored. The idempotency wrapper (`Idempotent`) requires an `Idempotency-Key` of 1 to 255 characters on every mutating POST.
2. Redis is checked for a completed response under the key; then the `idempotency_keys` row is inserted (the primary key wins races) or read. A completed key with the same request replays the stored status and body with `Idempotent-Replayed: true`; the same key with a different method, path or body is a 422 `idempotency_key_reused`; a key whose first request is still running is a 409 `request_in_progress` with `Retry-After: 1`. A running request renews its row every 5 seconds on a connection of its own, so it keeps its key while it works, for up to 5 minutes; a request that takes longer has hung, and its key must not stay blocked. An `IN_PROGRESS` row not renewed for 30 seconds is taken over with a new fencing token, because its owner most likely died; should the old request still finish, its token no longer matches and its transaction rolls back. A database connection that gives no answer for 120 seconds (a failover without a reset) is closed, which fails its request and frees the key.
3. `PaymentTransitions` checks the move against an explicit table (`CREATED`, `AUTHORIZED`, `CAPTURED`, `SETTLED`, `VOIDED`, `FAILED`, `PARTIALLY_REFUNDED`, `REFUNDED`); an illegal move is a 409 `illegal_transition` with `from_state` and `to_state` in the body.
4. `LedgerService` checks the journal entry (`JournalValidator`) and posts it. Cached balance rows are read `ORDER BY account_id FOR UPDATE`, and a request takes all the rows it will need in one go (a payment with `capture: true` posts twice, but locks the rows of both postings first), so two requests touching the same accounts always lock in the same order and never deadlock.
5. A `payment_events` row and an `outbox` row are written in the same transaction.
6. The idempotency row is completed with the response in the same commit, so a response is never stored for a change that rolled back, and a change is never committed without its response.

## Design decisions

- **Money is `long` minor units everywhere.** No `double` in the code, the JSON or the database (`bigint`). The fee is `round-half-even(amount * fee_bps / 10000) + fee_fixed` computed with `BigDecimal` and `RoundingMode.HALF_EVEN` (defaults 290 bps + 30), capped at the captured amount. Four currencies: USD, EUR, INR, GBP.
- **Double entry is enforced twice.** `JournalValidator` refuses an unbalanced entry before it reaches the store, and Flyway migration `V1` adds a `DEFERRABLE INITIALLY DEFERRED` constraint trigger that checks at commit that a transaction has at least two postings, that debits equal credits per currency, and that each posting's currency is its account's currency; `V5` checks a transaction without any posting too. Further triggers reject `UPDATE`, `DELETE` and `TRUNCATE` on `postings`, `ledger_transactions` and `payment_events`. An integration test writes around the service with plain SQL to prove the database alone rejects bad data.
- **Ledger effects per transition.** Authorize: debit `auth:receivable`, credit `auth:holds`. Void: the reverse of the hold. Capture (once, amount up to the authorized amount): reverse the whole hold, debit `cash:clearing` by the amount, credit `merchant:<id>` by amount minus fee, credit `revenue:fees` by the fee, in one five-posting transaction. Refund (partial or full, total up to the captured amount): debit the merchant, credit `cash:clearing`; the fee is not returned. Settle: debit `bank:settlement`, credit `cash:clearing`.
- **Cached balances, verified.** `account_balances` holds a running debit and credit total per account with a version column, updated under the row lock in the same transaction as the postings. `verifyBalances()` recomputes every balance from the postings; the tests assert it finds no drift, and after the demo on Postgres all 32 balance rows equalled the sum of their postings.
- **Idempotency in Postgres, Redis only as a cache.** The `idempotency_keys` table (primary key: scope and key) is the source of truth, so the guarantee holds with Redis down. The scope is the merchant of the payment (account, merchant and reconciliation calls use a platform scope), so two merchants may use the same key. A Redis outage costs only the fast path: the service stays ready and replays come from Postgres. The request hash is SHA-256 of the canonical JSON body (sorted keys), so a reordered body is the same request. Deterministic 4xx results (a bad amount, an illegal transition, an unknown merchant) are stored and replayed like successes; what is refused before the key is used is not stored (malformed JSON, a value of the wrong type, a `merchant_id` no merchant can have, and a capture, void or refund of an unknown payment). 5xx results release the key so a retry runs again. Rows expire after 24 hours and a scheduled job deletes them.
- **Declines are payments too.** The simulated processor declines a `customer_ref` containing `decline` and amounts over `ledger.processor.max-amount` (5,000,000); the API answers 201 with state `FAILED` and a `failure_reason`, and no postings are written. It is labelled as a stand-in and makes no network call.
- **Reconciliation is idempotent by file hash.** The report is stored with the SHA-256 of the file; the same file (under any name) returns the stored report with 200 instead of 201. Two uploads of one file at the same time wait for each other, and the second gets the first one's report. Rows are matched by `payment_id`, then by `processor_ref`. Outcomes: `matched`, `amount_mismatch`, `currency_mismatch`, `missing_in_ledger` (no such payment, no capture to settle, or a row whose `processor_ref` is not the one of its `payment_id`; the detail says which), `duplicate_in_file`, `already_settled` (also when the payment was refunded since), and `missing_in_file` for captured payments the file does not mention.
- **A large file does not hold up captures.** The whole run is one transaction, all or nothing. Payments are locked in id order first, everything is written in batches, and the shared `bank:settlement` and `cash:clearing` rows are locked last, for the few statements before the commit. Measured over HTTP on Postgres with a 576 MB heap on a busy 4-core machine: 50,000 matched rows took 16.6 s, while three clients kept capturing in the same currency (793 captures, median 38 ms, slowest 0.7 s). A file may have 50,000 rows, so it finishes well inside the proxies' 60 s. The payments the file names stay locked until the run ends: a refund (or any other change) of one of them waits that long and holds a pooled connection meanwhile. When such waits use up the pool (`DB_POOL_SIZE`), other calls get a 503 after 2 s and `/readyz` can fail until the run ends.
- **Deterministic ids and clock for goldens.** Ids are prefixed strings (`pay_`, `ltx_`, `rec_` plus 24 hex characters; system and merchant accounts `acc_` plus 20 hex characters derived from code and currency, so every database gets the same account ids). The demo profile (in memory only) and the regression tests seed the id generator and the tests use a fixed clock, so a run on Postgres produces byte-identical goldens to a run in memory.
- **One image, two roles.** The API process runs the outbox relay; the worker process runs the Kafka consumer. `LEDGER_RELAY_ENABLED` and `LEDGER_KAFKA_STATEMENTSENABLED` pick the role, so Compose and Kubernetes scale them separately.
- **Structured logs.** SLF4J with Spring Boot's logback. Every line carries the request id (`X-Request-Id` in, or generated, and echoed on the response); an access line per request has the status, duration, idempotency key and whether it was replayed. Transitions, ledger transactions, reconciliation summaries, relay batches, consumer retries and dead letters are logged. `LOGGING_STRUCTURED_FORMAT_CONSOLE=ecs` switches to JSON lines. Nothing secret is logged.

## Quick start

```bash
make test             # no services needed: Java unit + regression tests, then the web UI checks (npm ci the first time)
make demo             # 200 synthetic payments over HTTP against an in-memory service, then the reports
make run              # API on http://localhost:8080, everything in memory (demo profile), without sign-in
make ui-install && make ui-dev   # web UI on http://localhost:5173, proxying /api to :8080
```

Everything, with sign-in: `make docker-up`, then open http://localhost:8080 and sign in as `omar` with the password `payments-ledger-local`. The other names are under [Sign-in](#sign-in).

A short session against `make run` (responses trimmed):

```bash
curl -s localhost:8080/readyz
# {"status":"UP","components":{"readinessState":{"status":"UP"}}}

curl -s -X POST localhost:8080/v1/merchants -H 'content-type: application/json' -H 'Idempotency-Key: m-1' \
  -d '{"id":"acme-books","name":"Acme Books (fictional)","fee_bps":290,"fee_fixed":30}'
# {"id":"acme-books","name":"Acme Books (fictional)","fee_bps":290,"fee_fixed":30,"created_at":"..."}

curl -s -X POST localhost:8080/v1/payments -H 'content-type: application/json' -H 'Idempotency-Key: pay-1' \
  -d '{"merchant_id":"acme-books","amount":10000,"currency":"USD","customer_ref":"cust-1"}'
# 201 {"id":"pay_933146d0fa29fb1af9b04e4a","state":"AUTHORIZED","authorized_amount":10000,
#      "processor_ref":"psp_b5a6aa320b55fe8e","allowed_transitions":["CAPTURED","FAILED","VOIDED"],...}

# the same request again: 201 with the stored body and the header Idempotent-Replayed: true
# the same key with "amount":10001:
# {"type":"urn:payments-ledger:problem:idempotency_key_reused","status":422,"code":"idempotency_key_reused",...}

curl -s -X POST localhost:8080/v1/payments/$ID/capture -H 'content-type: application/json' -H 'Idempotency-Key: cap-1' -d '{}'
# "state":"CAPTURED","captured_amount":10000,"fee_amount":320,"allowed_transitions":["PARTIALLY_REFUNDED","REFUNDED","SETTLED"]

curl -s -X POST localhost:8080/v1/payments/$ID/void -H 'content-type: application/json' -H 'Idempotency-Key: void-1' -d '{}'
# {"status":409,"code":"illegal_transition","detail":"payment pay_... cannot go from CAPTURED to VOIDED",
#  "from_state":"CAPTURED","to_state":"VOIDED",...}

curl -s -X POST localhost:8080/v1/payments/$ID/refunds -H 'content-type: application/json' -H 'Idempotency-Key: ref-1' \
  -d '{"amount":2500,"reason":"damaged item"}'
# "state":"PARTIALLY_REFUNDED","refunded_amount":2500,"refundable_amount":7500

curl -s -X POST localhost:8080/v1/payments -H 'content-type: application/json' -d '{"merchant_id":"acme-books","amount":1,"currency":"USD"}'
# {"status":400,"code":"missing_idempotency_key",...}

curl -s localhost:8080/v1/ledger/trial-balance
# {"balanced":true,"currencies":[{"currency":"USD","total_debits":32500,"total_credits":32500,"balanced":true,...}]}

curl -s localhost:8080/metrics | grep ^ledger_
# ledger_idempotent_replays_total{source="memory"} 1.0
# ledger_idempotency_conflicts_total{reason="idempotency_key_reused"} 1.0
# ledger_transactions_total{type="capture"} 1.0  ...
```

`GET /v1/payments/$ID` then shows the history `CREATED`, `AUTHORIZED`, `CAPTURED`, `PARTIALLY_REFUNDED` and three ledger transaction ids (authorization, capture, refund).

### The demo

`make demo` (`scripts/demo.sh`, which starts the jar with the demo profile if nothing answers on the port and runs `scripts/demo.py`, standard library only) seeds three fictional merchants (Blue Heron Books, Cobalt Cycles, Juniper Tea House, each with its own fee), sends 200 payments over HTTP in four currencies with simulated client timeouts (the response is dropped and the client retries with the same key) and impatient double sends (the same request twice at once), captures, voids and refunds some of them, tries one illegal move, builds a settlement file with every outcome, uploads it twice, uploads a next-day file, prints the trial balance and waits until the merchant statements have applied every payment event. One local run, in memory:

```
== 3. Captures, voids, refunds and one illegal move
   capture of a voided payment: 409 illegal_transition (VOIDED -> CAPTURED)
   states: AUTHORIZED 12, CAPTURED 150, FAILED 4, PARTIALLY_REFUNDED 10, REFUNDED 10, VOIDED 14
== 4. Settlement file and reconciliation
   151 rows, first upload 201 in 27 ms, same file again 200 (same report: True)
   next day's file: 1 already_settled
   matched            146
   amount_mismatch    1
   currency_mismatch  1
   missing_in_ledger  2
   missing_in_file    2
   duplicate_in_file  1
   already_settled    0
   settled: EUR 268176, GBP 219687, INR 145094, USD 252296
== 5. Trial balance
   USD: debits 1459476 credits 1459476 balanced True
   EUR: debits 1253268 credits 1253268 balanced True
   INR: debits 703810 credits 703810 balanced True
   GBP: debits 1069154 credits 1069154 balanced True
   balanced overall: True
== 6. Merchant statements (outbox relay, then the statements consumer)
   750 of 750 payment events applied (0.0 s after the last request)
OK: one payment per idempotency key, the ledger balances, statements caught up
```

The run made 356 HTTP requests: 39 lost responses were retried with the same key and 11 requests were sent twice at once. The server answered 54 of those repeats with a replay and 7 with 409 `request_in_progress` (the client then retried), and exactly 200 payments and 546 ledger transactions were created. The summary is written to `target/demo/<run-id>-summary.json`. The two sample settlement files in `data/` come from the fixed regression scenario and are pinned by the regression tests.

### With Postgres, Redis and Kafka

```bash
make services       # Postgres, Redis, Kafka and Keycloak from docker-compose.yml, unless you have your own
make run-platform   # API on :8080 with DATABASE_URL, REDIS_URL (DB 10) and Kafka (prefix ledger-java); relay on
make run-worker     # statements consumer on :8081 against the same services
make demo           # finds the API on :8080 and signs in as the test system demo-robot
```

With a real database the service insists on sign-in, so both `run` targets name the Keycloak of Docker Compose on `:8082`.

Flyway applies the migrations at start. The same demo run on PostgreSQL 16, Redis 7 (DB 10) and Kafka 3.9 on localhost (one process with relay and consumer, empty schema) produced the same states, the same reconciliation summary, the same settled totals and the same trial balance as the in-memory run. Measured in that run, before the sign-in was added:

| Measure | In memory | Postgres, Redis, Kafka |
|---------|-----------|------------------------|
| Demo wall time (356 HTTP requests) | 1.60 s | 4.55 s |
| `POST /v1/payments` latency, p50 / p95 (client side, 240 samples) | 2.62 ms / 5.18 ms | 10.12 ms / 23.51 ms |
| First reconciliation upload (151 rows) | 27 ms | 75 ms |
| Repeats answered by a replay / by 409 `request_in_progress` | 54 / 7 | 50 / 11 |
| Payments, ledger transactions, postings | 200, 546, 1,602 | 200, 546, 1,602 |
| Outbox events published, pending | 750, 0 | 750, 0 |
| Events applied by the consumer (`processed_events` rows) | 750 | 750 |
| Merchant statement rows (merchant, currency, day) | | 12 |
| Cached balance rows equal to the sum of their postings | | 32 of 32 |

The split between replays and 409s depends on timing: a repeat that arrives while the first request still runs gets a 409 and retries. In both runs every repeat ended with the stored response and no payment was created twice.

## Web UI

`frontend/` is a React 19 + TypeScript app built with Vite, using TanStack Query for data and Tailwind for styling. In development Vite proxies `/api/*` to the service on `:8080`; in the container nginx serves the build and nothing else, and the sign-in gateway sends `/api` to the API and the rest to nginx, so the browser talks to one origin and the API needs no CORS. Who is not signed in sees the start page, and the forms follow the role: only an operator can create, capture and void, only finance can refund and upload. It has four screens:

- **Payments**: the list with a colored state badge per payment, filters by state and merchant, and a form that creates a payment (authorize, or authorize and capture).
- **Payment detail**: amounts and fee, the actions the state allows (capture, void, refund), the state timeline with who took each step, and the postings of every ledger transaction the payment caused.
- **Ledger**: the trial balance per currency, every account's cached balance, and the latest postings of a selected account.
- **Reconciliation**: paste or load a settlement CSV, run it, and read the outcome counts, settled totals and every row; earlier runs are listed with who uploaded them and can be opened by id.

Every action goes through one hook that owns the action's `Idempotency-Key`: the key is kept while the same action is retried after a network error, a 5xx or a 409 `request_in_progress`, so a flaky connection replays instead of capturing or refunding twice. Buttons are off while a request runs, and the refund amount is cleared once a refund went through, so a double click refunds once.

## Data stores

### PostgreSQL (`DATABASE_URL`)

`postgresql://user:password@host:5432/ledger_java` (with `sslmode` passed through, as managed clouds need) is turned into the JDBC settings by `PlatformEnvironmentPostProcessor`, which also switches on the `postgres` profile. Flyway applies seven migrations from `service/src/main/resources/db/migration`:

- `V1__ledger_schema.sql`: `accounts`, `account_balances`, `merchants`, `payments` (with a version column), `payment_events`, `ledger_transactions`, `postings`, the balance constraint trigger, the append-only triggers, `idempotency_keys`, `outbox`, `reconciliations`.
- `V2__system_accounts.sql`: `cash:clearing`, `bank:settlement`, `revenue:fees` (REVENUE), `auth:holds` (LIABILITY) and `auth:receivable` per currency, with ids derived from code and currency (the integration test checks the service computes the same ids).
- `V3__merchant_statements.sql`: `processed_events` and `merchant_statements` for the consumer.
- `V4__payment_events_guard.sql`: no `TRUNCATE` on `payment_events`.
- `V5__transactions_have_postings.sql`: no ledger transaction without postings. V4 and V5 are two files so that each locks one table only: in one transaction they would deadlock with the payments the old replicas write during a rolling update.
- `V6__payment_events_actor.sql` and `V7__reconciliations_actor.sql`: `actor_id` and `actor_name`, who took the step. They are empty on rows from before the sign-in and on what old replicas write during the update.

Codes starting with `merchant:` are reserved for the `LIABILITY` accounts the service creates itself. An earlier version let `POST /v1/accounts` create one with another type; every capture for that merchant and currency is now refused with 409 `already_exists`. Look for such accounts before the upgrade with `SELECT code, currency, type FROM accounts WHERE code LIKE 'merchant:%' AND type <> 'LIABILITY'`. The postings and totals are right, only the sign of the shown balance is not, so `UPDATE accounts SET type = 'LIABILITY'` with the same `WHERE` repairs them. A capture that was refused before the repair needs a new `Idempotency-Key`, because the 409 is stored under the old one.

Balance rows are locked in account id order and payments in id order; the relay holds `pg_try_advisory_xact_lock` while it publishes, and a reconciliation holds an advisory lock on its file's hash. `/readyz` includes the database.

### Redis (`REDIS_URL`, DB 10, key prefix `ledger-java:`)

Only completed idempotent responses, with the remaining lifetime of the database row as TTL. A Redis error is logged and the request falls back to Postgres. `/readyz` does not include Redis, so an outage never takes the API out of service; `/health` shows it. `rediss://` URLs turn TLS on, and `REDIS_CA_CERT` (PEM text or a file path) adds a private CA for managed Redis.

## Kafka design

| Topic | Partitions | Key | Producer | Consumer |
|-------|-----------|-----|----------|----------|
| `ledger-java.payment-events.v1` | 3 (`LEDGER_KAFKA_PARTITIONS`) | `payment_id` | outbox relay (API) | group `ledger-java.merchant-statements` (worker) |
| `ledger-java.payment-events.v1.dlt` | 3 (same partition number as the source) | original key | statements consumer | none (inspection and replay) |

- **Transactional outbox.** A transition, its postings, its `payment_events` row and its `outbox` row commit together, so Kafka never sees an event for a change that rolled back and never misses one that committed. The relay runs every 200 ms in each API replica, reads unpublished rows in id order (batches of 200), publishes them, waits for the acks and marks them published; `pg_try_advisory_xact_lock` lets only one replica publish at a time, which keeps per-payment order while no publish fails. Published rows are deleted after 7 days.
- **Idempotent producer.** `acks=all`, `enable.idempotence=true`, at most 5 requests in flight, so broker-side retries neither duplicate nor reorder. A failed publish leaves the row unpublished for the next pass, so delivery is at least once. Later events of the same batch may be on the topic already and are sent again, so around a failure a payment's events can arrive as 1, 3, 2, 3: a consumer that needs the order must go by `sequence` (the statements only add up, so theirs does not matter). On shutdown the relay drains once more.
- **Messages.** JSON value validated against `schemas/payment-events.v1.schema.json` (packaged in the jar); headers `event-id`, `event-type`, `schema-version`, `outbox-id` and `content-type`. Each event carries the per-payment sequence number, so a consumer can see order and gaps.
- **Consumer.** Spring Kafka listener with manual immediate ack and 3 threads. Each event is applied in one Postgres transaction that first inserts `(consumer_group, event_id)` into `processed_events`, so a redelivered event changes nothing, and the offset is acknowledged only after that commit. An invalid message (bad JSON, schema violation) goes to the DLT at once; any other failure is retried 3 times with exponential backoff (200 ms, factor 2, at most 2 s) and then dead-lettered. While Postgres cannot be reached the partition waits and tries again every 2 s, so an outage puts no good event on the DLT. DLT records keep the key and value and carry Spring's exception and original topic, partition and offset headers.
- **Without Kafka.** The API applies the outbox to the in-memory statement projection in process, so the offline mode has the same statements (`GET /v1/merchants/{id}/statements`).
- **Topics and managed Kafka.** The service creates both topics at start (`KAFKA_CREATE_TOPICS`, default true) with `KAFKA_REPLICATION_FACTOR`; Compose and the kind overlay also create them with a one-shot job because broker auto creation is off there. `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` and `KAFKA_SSL_CA_LOCATION` reach every client.

## Run on Docker and Kubernetes

The Compose stack was run here, with images built from the same files on this machine: the browser tests and the demo pass against it. CI builds every image itself, starts the stack, runs the same tests, and renders the base and every overlay with `kubectl kustomize`.

### Docker Compose

```bash
docker compose up --build
open http://localhost:8080       # sign in as omar, fiona, ... with the password payments-ledger-local
make demo                        # the demo through the gateway, signed in as demo-robot
```

The stack: Postgres (pgvector image), Redis, Kafka in KRaft mode, a one-shot topic job, the API (relay on), the worker (statements consumer on), the UI, Keycloak on `:8082` and the sign-in gateway on `:8080`, which is the only way to the API and the UI. Every port answers to this computer only. The service image is multi-stage (Maven build, Temurin 21 JRE runtime), runs as user 10001 and has a health check on `/healthz`; the UI image is unprivileged nginx with its own `/healthz`.

### Kubernetes with kind

```bash
make k8s-local                                                     # builds, loads the images, Keycloak, then the ledger
kubectl -n identity port-forward svc/keycloak 8082:80 &            # the sign-in page
kubectl -n payments-ledger-java port-forward svc/gateway 8080:80   # http://localhost:8080, password local-development-only
```

`k8s/base` has the API Deployment (startup and liveness probes on `/healthz`, readiness on `/readyz`, read-only root filesystem, non-root, all capabilities dropped), its Service, an HPA (2 to 8 replicas on CPU) and a PDB, the worker Deployment and PDB, the UI Deployment and Service, and a ConfigMap. It also takes in the sign-in gateway from `shared/sign-in-gateway/k8s/gateway`, with its settings in the ConfigMap `gateway-config` and the Secret `gateway-secrets`. Its network rules let only the gateway reach the API and the UI. The local overlay (namespace `payments-ledger-java`) adds single-replica Postgres, Redis and Kafka, a topic job and a generated Secret with local-only values.

### Run on AWS, Azure or Google Cloud

`k8s/overlays/aws` (EKS, RDS, ElastiCache with TLS, MSK with SASL/SCRAM), `k8s/overlays/azure` (AKS, Flexible Server, Azure Cache for Redis, Event Hubs Kafka endpoint) and `k8s/overlays/gcp` (GKE, Cloud SQL with an optional Auth Proxy sidecar, Memorystore, Managed Kafka with SASL/PLAIN) follow the repository's other projects: a SecretStore and an ExternalSecret write `payments-ledger-secrets` (`DATABASE_URL` with `sslmode=require`, `REDIS_URL` with `rediss://`, the `KAFKA_*` client settings) from the cloud's secret manager, a workload identity service account `payments-ledger-java`, and a load balancer that sends everything to the sign-in gateway (on Azure through Gateway API, because support for the managed NGINX ended in November 2026). The gateway has an ExternalSecret of its own and never sees the database. Keycloak comes first and once for all projects: `kubectl apply -k sign-in`, then `shared/sign-in-gateway/k8s/keycloak/overlays/<cloud>`. Each cloud also admits only the source ranges you set (`REPLACE_WITH_ALLOWED_CIDRS` on AWS and Azure, a Cloud Armor policy on Google Cloud); widen them when you open the project. Only a cluster that enforces NetworkPolicy keeps other pods away from the API and the UI. Every `REPLACE_WITH_...` and `<...>` placeholder has to be filled from your own cloud resources first.

Every overlay renders with `kubectl kustomize` (base 18 objects, local 29, aws 24, azure 25, gcp 27), the workflow renders all of them, and a real Kubernetes 1.35 API server accepted them in a dry run. No pod was started from them, none was applied to a real cloud, and no managed service was contacted.

## Sign-in

![Inside the sign-in: the page's gate and forms, the gateway, the token and role checks, the services that keep who did it, and the stores. The color key is in the picture](docs/sign-in.png)

People sign in on Keycloak's page. The [sign-in gateway](../../../shared/sign-in-gateway) keeps their token on the server and gives the browser a cookie that scripts can't read. It passes each request on with the caller's token, and the API checks the token and the role again, for every route, before it reads the request.

| Role | May |
|---|---|
| `auditor` | see everything: payments, accounts, trial balance, statements, reports, and who did what |
| `payments-operator` | also create, capture and void payments. Needs a second step in a cloud |
| `finance` | also refund payments and upload settlement files. Needs a second step in a cloud |
| `admin` | also add merchants and accounts. Needs a second step in a cloud |
| `merchant` | a merchant's own system, not a person: create, capture, void, refund and see its own payments. The payments of others don't exist for it |

- **One table for both ledgers.** `permissions.json` names every route and its roles. The Java and the Python ledger hold the same file, GitHub Actions compares the two, and a route without a line stops the server at start (`SecurityConfig`).
- **A merchant never sees another's payment, even with a repeated key.** The token of a merchant's system names its merchant (`merchant_id`), and that decides before the Idempotency-Key is used. Somebody else's payment is a 404, like one that never was.
- **Who did it.** Every payment step and every settlement file keeps the account's id, which never changes, and the name it had. The history of `GET /v1/payments/{id}` and the list of reconciliations show the name as `by`, to people only: a merchant's system does not learn who works here. The answer to a change never carries it, because that answer is stored and replayed.
- **Keycloak away?** The API goes on with the public keys it has. A token it can't check at all gets a 503 `sign_in_unavailable` and not a 401, so nobody is told to sign in again for nothing.
- **Without sign-in** (`make run`) the API answers to this computer only, the page says so, and the API refuses to start with `DATABASE_URL`.

`docker compose up --build` has one test person for each case. The password of all of them is `payments-ledger-local` (`TEST_PASSWORD`):

| Name | Roles |
|---|---|
| `ava`, `omar`, `fiona`, `adam` | auditor, payments operator, finance, admin |
| `sam` | payments operator and finance |
| `nora` | none yet |

A merchant's system gets a token of its own and calls the same address. The realm for your own computer has two, `blue-heron-books` and `cobalt-cycles`, and `demo-robot` for the demo:

```bash
TOKEN=$(curl -s localhost:8082/realms/payments-ledger-java/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=blue-heron-books -d client_secret=local-merchant-secret | jq -r .access_token)
curl -s -X POST localhost:8080/api/v1/payments -H "Authorization: Bearer $TOKEN" -H 'Idempotency-Key: shop-1' \
  -H 'Content-Type: application/json' -d '{"merchant_id":"blue-heron-books","amount":10000,"currency":"USD"}'
curl -s localhost:8080/api/v1/payments -H "Authorization: Bearer $TOKEN"      # only its own
```

The merchant has to exist first: `make demo` creates both, or `adam` does. In a cloud a merchant signs its request for a token with its own key, and no secret is shared. Accounts, roles and systems are described in `sign-in/sign-in.json`; `make realm` writes the two realm files from it.

What it costs, for a payment read one after the other over HTTP, on a machine with 4 cores that runs everything: 2.5 to 3.2 ms straight from the API with the token check, 7.1 to 7.6 ms through the gateway (medians of 600 reads). With eight callers at once, the same read took 3.5 to 3.7 ms before the sign-in was added and 4.4 ms after; creating and capturing payments stayed at about 100 a second.

## API

The paths below are the API's own. Through the gateway they start with `/api`, and `permissions.json` says who may use each.

All bodies are JSON unless noted. Errors are `application/problem+json` with `type` (`urn:payments-ledger:problem:<code>`), `title`, `status`, `detail`, `code`, `instance` and `request_id`, plus details such as `from_state` and `to_state`. Every mutating POST needs `Idempotency-Key`.

| Method and path | What it does |
|-----------------|--------------|
| `GET /v1/me` | Who is asking, with which roles; `sign_in` is `false` when sign-in is off |
| `POST /v1/accounts` | Create an account (`code`, `type` ASSET, LIABILITY, REVENUE, EXPENSE or EQUITY, `currency`); 409 `already_exists` for a taken code, 400 for a code starting with `merchant:`, which the service creates itself |
| `GET /v1/accounts`, `GET /v1/accounts/balances` | All accounts; every account with its cached balance |
| `GET /v1/accounts/{id}` | One account, with its normal side |
| `GET /v1/accounts/{id}/balance` | Debits, credits and the balance on the account's normal side |
| `GET /v1/accounts/{id}/postings?limit=` | Latest postings, newest first |
| `POST /v1/merchants` | Create a merchant (`id`, `name`, optional `fee_bps`, `fee_fixed`) |
| `GET /v1/merchants`, `GET /v1/merchants/{id}` | Merchants |
| `GET /v1/merchants/{id}/statements` | Daily statements built from the payment events |
| `POST /v1/payments` | Create and authorize a payment (`merchant_id`, `amount`, `currency`, optional `customer_ref`, `description`, `capture: true` to capture at once); 201 |
| `POST /v1/payments/{id}/capture` | Capture the authorized amount, or a smaller `amount` |
| `POST /v1/payments/{id}/void` | Release the hold |
| `POST /v1/payments/{id}/refunds` | Refund `amount` (with an optional `reason`), partial or full; 201 |
| `GET /v1/payments/{id}` | Payment with `allowed_transitions`, `history` and `ledger_transaction_ids` |
| `GET /v1/payments?state=&merchant_id=&limit=` | Payment list, newest first |
| `GET /v1/ledger/transactions/{id}` | A ledger transaction with its postings |
| `GET /v1/ledger/trial-balance` | Every account per currency, and whether each currency balances |
| `POST /v1/reconciliations` | Settlement file as `text/csv` (name in `X-File-Name`, percent-encoded if it is not plain ASCII) or `multipart/form-data` (part `file`), up to 10 MB and 50,000 rows; 201 new, 200 same file |
| `GET /v1/reconciliations`, `GET /v1/reconciliations/{id}` | Stored reports |
| `GET /v1/stats` | Counts per state, ledger size, outbox backlog, replays, conflicts and active backends (used by the UI) |
| `GET /healthz` | Liveness, no dependency checks |
| `GET /readyz` | Readiness: the database when configured |
| `GET /health` | Every component, Redis included |
| `GET /metrics` | Prometheus text: HTTP requests, `ledger_idempotent_replays_total`, `ledger_idempotency_conflicts_total`, `ledger_transactions_total`, `ledger_payment_transitions_total`, `ledger_reconciliation_outcomes_total`, `ledger_outbox_published_total`, `ledger_outbox_pending` and the statement consumer counters |

Error codes: `unauthenticated` (401), `forbidden` (403, names the roles it takes), `sign_in_unavailable` (503), `validation_error` (400), `missing_idempotency_key` (400), `invalid_settlement_file` (400), `payload_too_large` (413), `not_found` (404, also for an unknown merchant), `already_exists` (409), `illegal_transition` (409), `request_in_progress` (409), `idempotency_key_reused` (422), `invalid_amount` (422, capture above the authorized amount or refund above the refundable amount), `service_unavailable` (503), `ledger_invariant_violation` and `internal_error` (500).

Settlement file columns: `processor_ref`, `payment_id`, `amount`, `currency`, `status`, `settled_at`.

### Differences from the Python implementation

The paths, bodies, field names of the shared resources, error codes and statuses, ledger effects and reconciliation outcomes are the same. Where they differ:

- Ids are prefixed strings (`pay_...`, `ltx_...`, `rec_...`, `acc_...`) instead of UUIDs.
- A payment lists `allowed_transitions` (target states) instead of `allowed_actions`, and `history` and `ledger_transaction_ids` are filled on `GET /v1/payments/{id}` (they are `null` in the POST responses).
- This service also has `GET /v1/accounts`, `/v1/accounts/balances`, `/v1/merchants`, `/v1/merchants/{id}/statements`, `/v1/reconciliations` and `/v1/stats`.
- `by` (who did it) is on the list of reconciliations here, and on `GET /v1/reconciliations/{id}` in Python.
- The payment events topic has 3 partitions (Python: 6); Redis DB 10 and prefix `ledger-java` (Python: DB 11, `ledger-py`).
- Only `CAPTURED` payments settle; a payment refunded before its settlement row arrives is reported as `missing_in_ledger`.
- Unknown fields in a body are ignored (Python: 400), and an amount of zero or less is a 400 `validation_error` (Python: 422 `invalid_amount`).
- A JSON body may have 1 MB (Python: 64 KB). Settlement files have the same limits in both.
- Two different settlement files at once both run here, each with a lock on its own hash. Python runs one file at a time, and a second one that has waited 5 seconds gets a 503.
- A running request renews its idempotency key for up to 5 minutes here and for up to 10 minutes in Python, whose settlement files take longer.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `PORT` | 8080 | HTTP port |
| `OIDC_ISSUER_URI`, `OIDC_AUDIENCE` | unset | The Keycloak realm and the audience a token must have. Unset: no sign-in, this computer only |
| `OIDC_JWKS_URI` | the realm's own | Where to read the public keys, when the API reaches Keycloak by another name than the browser |
| `DATABASE_URL` | unset (memory) | `postgresql://user:pass@host:5432/db[?sslmode=...]`; switches on the `postgres` profile and Flyway |
| `DB_POOL_SIZE` | 20 | Hikari pool size |
| `REDIS_URL`, `REDIS_CA_CERT` | unset | Redis fast path (`redis://` or `rediss://`), optional private CA |
| `KAFKA_BOOTSTRAP_SERVERS` | unset (in-process projection) | Kafka brokers; switches on the `kafka` profile |
| `KAFKA_TOPIC_PREFIX` | `ledger-java` | Prefix of both topics and the consumer group |
| `LEDGER_KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR`, `KAFKA_CREATE_TOPICS` | 3, 1, true | Topic creation at start |
| `LEDGER_KAFKA_RETRY_MAXRETRIES` | 3 | Consumer retries before the DLT |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*`, `KAFKA_SSL_CA_LOCATION` | PLAINTEXT | Managed Kafka |
| `LEDGER_RELAY_ENABLED` | true | Run the outbox relay in this process (API role) |
| `LEDGER_KAFKA_STATEMENTSENABLED` | true | Run the statements consumer in this process (worker role) |
| `LEDGER_IDEMPOTENCY_TTL`, `LEDGER_IDEMPOTENCY_LOCKTIMEOUT` | 24h, 30s | Key lifetime; age after which an `IN_PROGRESS` key can be taken over (a running request renews it six times in that span, for at most ten spans) |
| `LEDGER_PROCESSOR_MAXAMOUNT` | 5000000 | The simulated processor declines above this |
| `SPRING_PROFILES_ACTIVE=demo` | off | Seeded ids for reproducible in-memory demo runs; ignored on Postgres, where a second start would repeat stored ids |
| `LOGGING_STRUCTURED_FORMAT_CONSOLE` | unset | `ecs` for JSON log lines |

Merchants without a fee get 290 bps + 30 minor units.

## Tests

```bash
make test-java                    # cd service && mvn -B verify
make test-ui                      # typecheck, lint, format check, Vitest, production build
make test-integration             # mvn -B verify -Pintegration with DATABASE_URL, REDIS_URL, KAFKA_BOOTSTRAP_SERVERS
make test-browser                 # every role signs in with a real browser; needs `make docker-up` in another terminal
```

| Kind | Where | Count (local run) | What it covers |
|------|-------|-------------------|----------------|
| Unit | `service/src/test/java` (all but `regression/` and `it/`) | 198 passed | the sign-in (every route with every role, no sign-in, an expired token, another project's token, a route missing in the table, Keycloak away, one merchant against another, who did what), fees and rounding, account model, journal validation, the transition table, every ledger effect, the payment service, idempotency (replay, 422, 409, merchant scope, 4xx stored and 5xx released, a long request that keeps its key, one that hangs and loses it, stale lock takeover with fencing, expiry, cache lifetime, a burst of concurrent identical requests), request hashing, settlement parsing and every reconciliation outcome, the event codec and schema, the relay and the Kafka publisher with fakes, what the consumer dead-letters and what it waits for, the statement projection, Redis TLS and Kafka security settings, `DATABASE_URL` parsing, and the API over MockMvc (error codes, input that is refused, replay headers, lifecycle, accounts, reconciliation as CSV and multipart, probes, metrics and request ids), with oversized bodies over a real socket and with a database that is down |
| Regression | `service/src/test/java/.../regression` | 4 passed | goldens in `service/src/test/resources/golden/`: the two settlement files in `data/`, both reconciliation reports, the trial balance, the merchant statements, a fee table and the full journal of every scenario payment |
| Integration | `service/src/test/java/.../it` (tag `integration`) | 19 passed | on real Postgres, Redis and Kafka (below) |
| Browser | `frontend/e2e` | 12 passed | the whole Compose stack: every role signs in on Keycloak's page, does what it may and is refused the rest, no token reaches the browser, a page of another site can change nothing, sign-out ends both sessions, a merchant never sees another's payment |
| Web UI | `frontend/src/**/*.test.ts(x)` | 48 passed | the API client (problem+json errors, Idempotency-Key handling, the anti-forgery header), the session and the roles, formatting, and every page against Mock Service Worker handlers |

`mvn -B verify` runs the unit and regression tests (202, none needs a service); the `integration` profile runs only the tagged tests, and each skips itself when its variable is unset. Regenerate the goldens after an intended change with `make golden-update` (`mvn -B verify -Dgolden.update=true`) and review the diff.

The integration tests were run here against PostgreSQL 16, Redis 7 and Apache Kafka 3.9 on localhost (`mvn -B verify -Pintegration`: 19 passed). They cover the migrations creating the system accounts with the ids the service computes, the database rejecting an unbalanced or empty transaction and any change to the journal written around the service, V4 and V5 applied while a payment is being written, the regression scenario on Postgres producing byte-identical goldens, the statements projection ignoring a duplicate event, 20 concurrent identical requests on Postgres, captures and settlement files that touch the same accounts at once without a deadlock, one file uploaded five times at once, a long request that keeps its key, a stale key taken over while the crashed request is fenced, readiness with the database, the time limit of a silent database connection, a Redis that is down, a replay served from Redis, the full lifecycle and reconciliation over HTTP, and the outbox through a live broker to the statements consumer plus a poison message in the DLT. In the HTTP run of 20 concurrent identical `POST /v1/payments`, 1 request created the payment, 12 were replays and 7 got 409 `request_in_progress`; the database held exactly one payment and one ledger transaction for it.

GitHub Actions (`.github/workflows/java-payments-ledger.yml`) runs `mvn -B verify` and a 60-payment in-memory demo, the UI checks, the integration tests with Postgres, Redis and Kafka service containers, the image builds with the compose and kustomize checks, and the browser tests and the demo on the whole stack.

## Limitations

- `missing_in_file` lists every captured payment that has not settled yet, including ones captured after the file's cut-off, because the file carries no cut-off time. A real reconciler would bound it by date.
- Refund payouts are not modelled. A refund credits `cash:clearing`, but settlement files carry the gross captured amounts, so no later settlement brings that money back: the clearing account keeps a credit equal to the refunds of settled payments. A real ledger would post the payout from the bank account.
- Settlement expects the gross captured amount per payment; netting, fees charged by the processor, chargebacks and FX are out of scope.
- The processor is a simulated stand-in.
- Nobody has to approve another person's refund: `finance` alone can send one, and the history says who did.
- The overlays were checked against a Kubernetes API server and never ran in a cluster. The cloud overlays need the repository's Terraform to provision the `payments-ledger-java` project (database, Redis index, secret and workload identity) first.

## Project structure

```
service/src/main/java/dev/akdubey/ledger/
  api/             controllers, idempotency filter, problem+json handler, request ids, views
  ledger/          accounts, journal validation, fees, LedgerService, trial balance
  payment/         payments, transition table, PaymentService, simulated processor
  idempotency/     IdempotencyService, Postgres and in-memory stores, Redis cache, request hashing
  reconciliation/  settlement file parser and ReconciliationService
  outbox/, messaging/  outbox relay, Kafka and local publishers
  statements/      merchant statement projection (Postgres, memory) and the Kafka listener
  store/           LedgerStore (JDBC, memory), transactors, id generator
  security/        SecurityConfig, the token check, the permission table, Actor (who is asking)
  events/, metrics/, error/, config/
service/src/main/resources/  application*.yml, db/migration (V1 to V7)
service/src/test/java/       unit tests, regression/ (goldens), it/ (integration)
permissions.json   every route and its roles, the same file as in the Python ledger
sign-in/           sign-in.json (roles, test people, systems) and the two Keycloak realms made from it
schemas/           payment-events.v1.schema.json
data/              settlement-2026-12-01.csv, settlement-2026-12-02.csv (synthetic)
scripts/           demo.sh, demo.py
frontend/          React web UI: src/pages, src/api, src/components, tests, e2e/ (browser tests), nginx, Dockerfile
k8s/base, k8s/overlays/{local,aws,azure,gcp}
Dockerfile, docker-compose.yml, Makefile
```

## Built with AI assistance

Every command and every number in this README was produced by running the code in this repository locally.

## License

MIT, see [LICENSE](LICENSE).
