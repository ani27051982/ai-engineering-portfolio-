# Real-time Fraud Decisioning Service

[![java / realtime-fraud-decisioning](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-realtime-fraud-decisioning.yml/badge.svg?branch=main)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-realtime-fraud-decisioning.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/java-realtime-fraud-decisioning.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/java-realtime-fraud-decisioning.yml)
![Java](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.2-6DB33F?logo=springboot&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.13%20Training-3776AB?logo=python&logoColor=white)
![Scikit-learn](https://img.shields.io/badge/Scikit--learn-Logistic%20Regression-F7931E?logo=scikitlearn&logoColor=white)
![Keycloak 26.8](https://img.shields.io/badge/Keycloak-26.8-4D4D4D?logo=keycloak&logoColor=white)
![Angular](https://img.shields.io/badge/Angular-22-DD0031?logo=angular&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Event%20Streaming-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Outbox-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Features-DC382D?logo=redis&logoColor=white)
![JUnit 5](https://img.shields.io/badge/JUnit%205-Automated%20Testing-25A162?logo=junit5&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Manifests-326CE5?logo=kubernetes&logoColor=white)

A reference implementation of a real-time card fraud decisioning service, built from scratch on synthetic data. A Python pipeline generates a seeded synthetic transaction dataset, trains a logistic regression and exports it as a small JSON file. A Java 21 and Spring Boot 4.2 service loads that file and, for each transaction, checks idempotency, reads online velocity features, scores the transaction under a time budget, applies hard rules and score bands, and returns APPROVE, REVIEW or DECLINE with reason codes. The service falls back to rules only when the model fails or is too slow.

Two ways to run it. With no configuration everything lives in process memory (event log, review queue, feature store), which is how the offline tests and `make run` work. With `DATABASE_URL`, `REDIS_URL` and `KAFKA_BOOTSTRAP_SERVERS` set, Postgres is the system of record for decisions, the review queue and a transactional outbox; Redis holds feature state and an idempotency fast path; an outbox relay publishes every decision to Kafka, where a separate worker process runs two consumer groups (a case projection for reviewers and a consumer of analyst verdicts) with retries and dead letter topics. No real customer data is used; every number below was measured on synthetic data or on a local run of this repository, and the README says which.

**Fraud Operations** (`frontend/`, Angular 22 with Angular Material) is a web UI on the same API for analysts and operators: the live decision stream with latency percentiles, a form to score synthetic transactions with the decision explained, the review queue with approve and decline, and the model and rules in force. See [Web UI](#web-ui).

In front of all of it stands a sign-in gateway with Keycloak: four roles, of which the payment switch has one that can send payments for scoring and nothing else, account details for analysts only, and every review keeps who decided it. See [Sign-in](#sign-in).

## Architecture

![Architecture: sign-in through the gateway and Keycloak, request path, Postgres and Redis, outbox relay and Kafka consumers, training, deployment. The color key is in the picture](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph Training["Offline training (Python)"]
        GEN["Seeded synthetic data generator"] --> TRAIN["Train logistic regression<br/>(gradient boosting for comparison)"]
        TRAIN --> MODEL[("model/fraud_model.json")]
    end

    subgraph WAY["Way in"]
        GW["Sign-in gateway<br/>limits, circuit breaker"] <-->|"sign-in, renewal"| KC["Keycloak<br/>four roles"]
        GW -->|"pages"| UI["Fraud Operations UI<br/>Angular + nginx"]
    end

    subgraph APIP["API process"]
        CHECK["Sign-in check<br/>token, then role"] --> API["REST API<br/>(validation)"]
        API --> IDEM{"transactionId seen?<br/>in-flight map, Redis SET NX EX,<br/>Postgres primary key"}
        IDEM -->|no| FS["Feature store<br/>velocity 1h and 24h,<br/>device and country"]
        FS --> SCORER["Model scorer<br/>(50 ms budget)"]
        SCORER -->|score and reasons| RULES["Rules engine<br/>hard rules and score bands"]
        SCORER -.->|"error or timeout"| RULES
        RULES --> TX["One Postgres transaction:<br/>decision + review case + outbox row"]
        RELAY["Outbox relay<br/>advisory lock, id order,<br/>idempotent producer"]
    end

    CLIENT["Card switch"] -->|"POST /api/v1/transactions/score<br/>with its own token"| GW
    PERSON["Person's browser"] -->|"cookie"| GW
    GW -->|"/api with the caller's token<br/>score, events, stats,<br/>reviews, model"| CHECK
    KC -->|"public keys"| CHECK
    IDEM -->|"yes: stored decision,<br/>Idempotent-Replay: true"| CLIENT
    TX --> CLIENT

    subgraph Stores["Data stores"]
        PG[("PostgreSQL 16<br/>decisions, review_cases, outbox,<br/>processed_events, case_notifications")]
        REDIS[("Redis 7, DB 2, prefix fraud:<br/>acct:* features, idem:* keys")]
    end
    TX --> PG
    FS <--> REDIS
    IDEM <--> REDIS
    GW <-->|"sessions"| REDIS
    PG -->|"unpublished rows"| RELAY
    PG -.->|"POST /v1/admin/replay"| FS

    subgraph Kafka["Kafka"]
        DEC[["fraud.decisions<br/>3 partitions, key accountId"]]
        RES[["fraud.review-resolutions<br/>key transactionId"]]
        DLT[["fraud.decisions.DLT<br/>fraud.review-resolutions.DLT"]]
    end
    RELAY --> DEC

    subgraph Worker["Worker process"]
        NOTIFIER["fraud-review-notifier<br/>manual ack, retries"]
        RESOLVER["fraud-review-resolutions<br/>manual ack, retries"]
    end
    DEC --> NOTIFIER
    NOTIFIER -->|"case projection"| PG
    RES --> RESOLVER
    RESOLVER -->|"resolve review +<br/>REVIEW_RESOLVED outbox row"| PG
    NOTIFIER -.->|"poison"| DLT
    RESOLVER -.->|"poison or conflict"| DLT
    MODEL -->|"loaded at startup,<br/>parity checked"| SCORER
```

</details>

![Deployment on Kubernetes: load balancer, Keycloak, gateway, UI, API and worker pods, data services and platform on AWS, Azure or Google Cloud. The color key is in the picture](docs/deployment.png)

## Design decisions

* **Event time windows.** Velocity features (count and sum over 1h and 24h) are computed against the transaction timestamp, not the wall clock. That makes replay deterministic: re-applying the decisions to an empty store gives back exactly the same state, which the tests assert for both the in-memory event log and the Postgres `decisions` table. It also means that one timestamp in the future would push every real transaction out of the windows, so the API refuses a timestamp more than 5 minutes ahead of its clock (this also catches epoch milliseconds, which JSON binding reads as seconds) and one before 1970.
* **The model is a JSON file, not a runtime.** Training exports feature names, scaling means and standard deviations, coefficients, intercept and the chosen threshold. Java computes `sigmoid(intercept + sum(coef * (x - mean) / std))` with no ML library on the JVM. The export also carries six parity samples scored by scikit-learn; the service checks them at startup and in a unit test (measured max absolute error on this build: 5.6e-17).
* **Threshold from validation, not from the test set.** The data is split 60/20/20. The REVIEW threshold is the F1 maximising point on the validation split; the metrics below are on the untouched test split. The DECLINE threshold (0.80) and both hard rules are configuration, because they are policy decisions rather than model outputs.
* **Hard rules always win.** A blocked country or an amount over the limit declines regardless of score. The score is still computed and returned so analysts can see it.
* **Time budget and fallback.** The model call runs on a virtual thread with a configurable budget (`fraud.model.timeout-ms`, default 50). On error or timeout the decision is made by rules only, `score` is null, `fallbackUsed` is true and the reasons say `MODEL_ERROR` or `MODEL_TIMEOUT`.
* **Transactional outbox instead of a background publisher.** The decision row, its review case (for REVIEW) and its event row in `outbox` are written in one Postgres transaction, so an event exists if and only if the decision does. Kafka is never called on the request path: a relay thread reads unpublished outbox rows in id order and publishes them. An earlier version published from a background thread fed by the in-memory log; a crash between the decision and the publish lost the event. That path is gone; the in-memory event log is still the default store when no database is configured.
* **One relay at a time.** Every API replica runs a relay loop, but each pass first takes `pg_try_advisory_xact_lock`, so only one replica publishes at once. Each decision and each resolution also holds an advisory lock on its account from before the outbox insert to the commit, so the rows of one account become visible to the relay in id order. Combined with an idempotent producer, events for one account reach their partition in the order they were decided.
* **Three layers of idempotency.** A `CompletableFuture` placed with `putIfAbsent` covers duplicates inside one process (no monitor is held while scoring, which would pin virtual threads). Redis `SET fraud:idem:<id> <owner> NX EX 86400` answers "new or seen" in one round trip across replicas. The `decisions` primary key with `ON CONFLICT DO NOTHING` is the final arbiter: a request that loses the insert race returns the winner's decision. If Redis says "seen" but Postgres has no row yet, the request polls Postgres for up to 2 seconds (`fraud.idempotency.in-flight-wait`) before deciding itself; a request that fails releases its Redis key so a retry can decide. All three compare the whole transaction, not only the id: the same id with another amount, account, device or any other field is answered with 409, never with the stored decision of the other transaction.
* **No decision without features.** If Redis or Postgres cannot be reached or does not answer in time, the request returns 503 with `Retry-After: 1` and no decision is stored. Deciding without velocity features would approve exactly the bursts the features exist to catch. The features are read and the transaction is added to the account's history before the decision is written, so when only that write fails the attempt is already in the history. The feature store therefore keeps the features it gave to each transaction id for 24 hours: a retry is scored on the same features as the first attempt, not against itself, and counts once. An attempt that is never retried stays in the account's velocity windows.
* **Replay beside live traffic.** `POST /v1/admin/replay` re-applies every stored decision without emptying the feature store first, because requests are scored meanwhile and would find every account new. Recording is idempotent per transaction id and atomic per account, so what is there stays, what is missing (after Redis lost its data, or only one of an account's two keys) comes back, a transaction decided meanwhile counts once, a replay that fails half way can run again, and two replicas may replay at once. It adds what is missing; it does not remove an attempt that has no decision. Until a replay after such a loss has finished, accounts it has not reached yet still look new.
* **Consumers commit after they write.** Both consumer groups use manual acknowledgement: the offset is committed only after the Postgres transaction that applied the message has committed. The case projection records each event id in `processed_events` in that same transaction, so a redelivered event changes nothing.
* **Explainable reasons.** Model reasons are the features with the largest positive contribution in log odds (up to three, above 0.25), mapped to codes such as `NEW_DEVICE`, `VELOCITY_1H` or `RISKY_MERCHANT_GIFT_CARDS`. With the committed model five features can never add that much, because their coefficient is negative or small: `SPEND_VELOCITY_1H` and `RISKY_MERCHANT_` with `GROCERY`, `RESTAURANT`, `FUEL` or `TRAVEL` are listed by `GET /v1/model` but appear in no decision.

Deliberately out of scope: currency conversion (amounts are treated as one currency), model monitoring, and a purge of `processed_events` (it grows by one row per consumed event).

## Data stores

| Data | In-memory default | With `DATABASE_URL` / `REDIS_URL` |
|---|---|---|
| Decisions (system of record, replay source) | event log in the JVM | Postgres `decisions` |
| Review queue and resolutions | `ReviewQueue` in the JVM | Postgres `review_cases` |
| Events waiting for Kafka | event log, relay cursor in memory | Postgres `outbox` |
| Case projection and consumer dedupe | in-memory map | Postgres `case_notifications`, `processed_events` |
| Velocity features (1h and 24h windows, last device and country) | per-account maps with locking | Redis `fraud:acct:<accountId>:txns` (sorted set by event time) and `fraud:acct:<accountId>:profile` (hash) |
| Features kept for retries, 24 hours | map per transaction id | Redis `fraud:snap:<transactionId>` |
| Idempotency fast path | not used | Redis `fraud:idem:<transactionId>` |

**Postgres schema.** Flyway migrations in `service/src/main/resources/db/migration`:

* `V1__decisions_reviews_outbox.sql`: `decisions` (primary key `transaction_id`, identity `seq` for replay order, amount, country, device, event time, decision, score, `reasons text[]`, `fallback_used`, model version, latency, checks on decision and score range), `review_cases` (primary key and foreign key `transaction_id`, status PENDING or RESOLVED with a check that outcome and `resolved_at` are set exactly when resolved, an analyst note), `outbox` (identity `id`, unique `event_id uuid`, `event_type`, `partition_key`, `payload jsonb`, `published_at`, `attempts`, `last_error`).
* `V2__review_notifier_projection.sql`: `processed_events` (primary key `consumer_group, event_id`) and `case_notifications` (OPEN or CLOSED per transaction).
* `V3__analyst_note_and_list_order.sql`: note limit of 600 characters (a verdict from Kafka is stored as `[analyst] note`, up to 567), and the index for the resolved list.
* `V4__review_cases_reviewer.sql`: `reviewer_id` and `reviewer_name`, who decided the case. Empty on cases from before there was a sign-in, and on what an old replica writes during an update.

Indexes:

| Index | Serves |
|---|---|
| `decisions_account_time_idx (account_id, event_time)` | lookups by account outside the service (analytics); the service itself does not use it |
| `review_cases_pending_idx (created_at, transaction_id) WHERE status = 'PENDING'` | the analyst queue, oldest first; partial so resolved cases do not grow it |
| `review_cases_resolved_idx (resolved_at DESC, transaction_id DESC) WHERE status = 'RESOLVED'` | the resolved list, last resolved first |
| `outbox_unpublished_idx (id) WHERE published_at IS NULL` | the relay scan; stays as small as the backlog |
| `outbox_published_at_idx (published_at) WHERE published_at IS NOT NULL` | the retention purge |
| `case_notifications_open_idx (opened_at) WHERE status = 'OPEN'` | open cases, oldest first |

**TTLs and retention.** Redis feature keys expire 7 days after an account's last transaction, or the last replay that covered it (the longest window is 24 hours, the rest is slack). Idempotency keys expire after 24 hours (`fraud.idempotency.ttl`); after that the Postgres primary key still answers duplicates. The features kept for retries expire after 24 hours too, in Redis and in memory. In memory they make up most of the feature store: about 400 bytes per transaction in all, so 100 transactions per second need about 3.5 GB of heap a day. With `DATABASE_URL` but no `REDIS_URL`, keep to small volumes. Published outbox rows are deleted by the relay every 10 minutes once they are older than 7 days (`fraud.kafka.relay.retention`, the same as the topic retention). Decisions and review cases are kept.

**If Redis runs full.** The compose and kind setups give Redis 256 MB with `volatile-ttl`, which evicts roughly the keys that expire soonest, so mostly the 24 hour keys, but it can also take one of an account's two keys. Without the profile key the history still counts, and only a change of device or country goes unnoticed until the account's next transaction or a replay writes the profile again. Without the history key the account's earlier transactions count as 0 until a replay. Give Redis enough memory for 7 days of active accounts, or run a replay after evictions (`evicted_keys` in `INFO stats`).

**Database and key space.** The service uses only Redis logical database 2 and the key prefix `fraud:` (`REDIS_URL=redis://host:6379/2`, `fraud.redis.key-prefix`). The service sets `spring.data.redis.database` from the path of `REDIS_URL` itself, so a path that is no number stops the start; a unit test and an integration test check the index.

**If Redis is down.** Measured locally with `REDIS_URL` pointing at a port with nothing listening: `/actuator/health/readiness` reported `DOWN` (component `redis`), `/actuator/health/liveness` stayed `UP`, and `POST /v1/transactions/score` returned 503 with `Retry-After: 1` and stored no decision. In Kubernetes the pod leaves the Service and is not restarted. The idempotency guard on its own fails open (it answers "unknown" and the Postgres key decides), but the feature store cannot, which is why the request is refused. **If Postgres is down** the readiness group (`readinessState,db,redis`) reports `DOWN` and the same 503 handler covers connection and transaction failures. **If either stops answering without closing its connections** (a lost host, a cut network), a Redis command gives up after 200 ms (`spring.data.redis.timeout`) and a Postgres statement after 10 s (`DB_SOCKET_TIMEOUT`), and the answer is the same 503. `OutageIT` runs this case for both, through a proxy that swallows the traffic, with the Postgres limit lowered to 2 s. **If a replica is lost in the middle of a transaction**, Postgres ends that transaction after 30 s of silence (`DB_IDLE_IN_TRANSACTION_TIMEOUT`). Until then it holds the lock of its account, and requests for that account get the 503 after waiting 10 s, each on one of the pool's connections. Flyway uses the same connections and keeps one of them idle in a transaction while it migrates, so raise both timeouts for the one start that runs a long migration on a large table; a migration that outlasts either one fails the start.

### TLS and managed services

The same variables work against the local containers and against RDS, Azure Database for PostgreSQL, Cloud SQL, ElastiCache, Azure Cache for Redis, Memorystore, MSK, Event Hubs and Google Cloud Managed Service for Apache Kafka. Unset, everything stays as it was: plain `redis://`, PLAINTEXT Kafka and no `sslmode`.

| Variable | Default | What it does |
|---|---|---|
| `DATABASE_URL` | unset | `postgresql://user:pass@host:5432/db?sslmode=require` (the form Terraform writes) becomes `jdbc:postgresql://host:5432/db?sslmode=require` plus user and password; the query string is kept. pgJDBC encrypts with `require` without checking the certificate, checks it against `sslrootcert` with `verify-ca` or `verify-full`, and uses `prefer` when no `sslmode` is given. Any other `sslmode` value stops the startup. |
| `REDIS_URL` | unset | `rediss://:token@host:6380/2` turns TLS on, verified against the JVM trust store (ElastiCache, Azure Cache for Redis); the database index is still read from the path. |
| `REDIS_CA_CERT` | unset | PEM text or the path of a PEM file with a private CA (Memorystore's); loaded as the Spring Boot SSL bundle `fraud-redis` that the Redis connection uses. Rejected unless `REDIS_URL` is `rediss://`. |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | unset | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`; required with a SASL protocol. `OAUTHBEARER` (MSK IAM, the Google Cloud default) is rejected with a message, because this client ships no token provider. |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | unset | Required with a SASL protocol; become `sasl.jaas.config` with `PlainLoginModule` or `ScramLoginModule`. Event Hubs: `$ConnectionString` and the namespace connection string. |
| `KAFKA_SSL_CA_LOCATION` | unset | PEM file with the broker's CA (`ssl.truststore.type=PEM`); without it the JVM trust store is used, which holds the public CAs of the three managed services. |
| `KAFKA_REPLICATION_FACTOR` | `1` | Replication factor when the service creates its four topics (3 in the cloud overlays); `FRAUD_KAFKA_REPLICATIONFACTOR` still overrides it. |
| `KAFKA_CREATE_TOPICS` | `true` | `false` when the topics come from an admin or Terraform (Event Hubs) |

`PlatformEnvironmentPostProcessor` reads these before Spring starts and, when `KAFKA_BOOTSTRAP_SERVERS` is set, passes the Kafka settings as `spring.kafka.properties.*`, which Spring Boot hands to the relay's producer, both consumer groups and the admin client. An invalid value stops the startup with a message that names the variable and never shows the password; the Kafka client itself logs `sasl.jaas.config = [hidden]`. `KafkaSecurityTest`, `RedisTlsTest` and `PlatformEnvironmentPostProcessorTest` cover the mapping and the validation, build real Kafka producers, consumers and admin clients from the generated settings (PLAIN and both SCRAM variants with a PEM CA), and check that the Lettuce connection factory gets TLS and the CA bundle.

## Kafka design

| Topic | Partitions | Key | Produced by | Consumed by | Retention (compose and kind setup) |
|---|---|---|---|---|---|
| `fraud.decisions` | 3 | `accountId` | outbox relay (API process) | `fraud-review-notifier` | 7 days |
| `fraud.decisions.DLT` | 3 | original key | dead letter recoverer | operators | 28 days |
| `fraud.review-resolutions` | 3 | `transactionId` | an analyst tool (here: test producers) | `fraud-review-resolutions` | 7 days |
| `fraud.review-resolutions.DLT` | 3 | original key | dead letter recoverer | operators | 28 days |

Topics are created by `kafka-init` in docker compose and by a Job in the kind overlay, with broker auto creation off. The service also declares them through `KafkaAdmin` (partitions from `fraud.kafka.partitions`, replication factor from `fraud.kafka.replication-factor`: 1 locally, 3 in the base Kubernetes config) but sets no retention, so topics that the service creates keep the broker's default. In the kind overlay `KAFKA_CREATE_TOPICS=false` leaves them to the Job; the consumers pick the topics up when they appear. A dead letter topic has the partition count of its source because the recoverer writes a failed record to the same partition number.

**Messages.** JSON, validated against JSON Schema 2020-12 files in `schemas/` (`fraud.decisions.v1.schema.json`, `fraud.review-resolutions.v1.schema.json`) when the outbox row is written and again when a consumer reads it. Decision events carry `eventType` DECISION or REVIEW_RESOLVED, a deterministic `eventId` (UUID v3 of type and transaction id, so a re-published event keeps its id), the decision, score, reasons and the transaction. Headers: `event-id`, `event-type`, `schema-version`, `correlation-id` (the transaction id), `outbox-id`, `content-type`.

**Ordering.** Kafka orders records within a partition; keying by `accountId` puts all of an account's events, including the REVIEW_RESOLVED that follows a REVIEW, in one partition. The relay publishes in outbox id order, which is commit order within an account (see One relay at a time), one relay at a time, through a producer with `enable.idempotence=true`, `acks=all` and at most 5 requests in flight, which keeps order across broker retries. One gap remains: if a send fails in the middle of a batch, records sent after it may already be on the broker, and the next pass sends them again after the failed one. Consumers drop the repeats by event id, and the case projection accepts a REVIEW_RESOLVED that arrives before its DECISION (the late DECISION does not reopen a closed case).

**Delivery semantics.** Producer side, at least once: an event is marked published only after the broker acknowledged it, so a crash between the acknowledgement and the `published_at` update publishes it again with the same event id. Consumer side, effectively once for the stored result: offsets are committed (manual ack, `MANUAL_IMMEDIATE`) only after the Postgres transaction commits; the notifier dedupes on `processed_events`, the resolutions consumer treats a repeated verdict with the same outcome as a duplicate.

**Retries and dead letters.** A listener exception goes to Spring Kafka's `DefaultErrorHandler`: 3 retries with exponential backoff (200 ms, then 400 ms, then 800 ms, capped at 2 s), then a `DeadLetterPublishingRecoverer` writes the original record to `<topic>.DLT` and the offset is committed, so the partition moves on. Messages that cannot succeed on retry skip the retries and go straight to the DLT: invalid JSON, schema violations or an unsupported `schemaVersion` (`InvalidMessageException`), and a verdict that contradicts an already resolved review (`ResolutionConflictException`). Each dead letter carries Spring's `kafka_dlt-*` headers (original topic, partition, offset, consumer group, exception class, stack trace) plus `fraud-dlt-error-class` and `fraud-dlt-error` with the listener's own exception rather than Spring's wrapper.

**Schema evolution.** Both schemas allow additional properties and consumers ignore unknown fields (unit tested), so adding an optional field is a compatible change with no version bump. A breaking change gets a new schema file and `schemaVersion` 2; consumers reject versions they do not know, which sends such records to the DLT instead of misreading them, so consumers are upgraded to accept both versions before producers switch.

**Metrics and lag.** `/actuator/metrics` exposes `fraud.outbox.pending` (gauge), `fraud.outbox.published`, `fraud.outbox.publish.failures`, `fraud.kafka.consumed` (tags `listener`, `result`: applied, duplicate, ignored), `fraud.kafka.dead.lettered` (tag `topic`), Spring Kafka's `spring.kafka.listener` and `spring.kafka.template` timers, and the Kafka client metrics including `kafka.consumer.fetch.manager.records.lag` and `.lag.max` per partition and `kafka.producer.record.send.total`. `GET /v1/admin/messaging` summarises the relay and consumer counters for one process. Lag per group can also be read from committed offsets (`kafka-consumer-groups.sh --describe --group fraud-review-notifier`); in the local run below both groups were at lag 0 three seconds after a 5,500 request load check.

**When the broker is down.** Measured locally by starting the API with `KAFKA_BOOTSTRAP_SERVERS` pointing at a port with nothing listening:

* Startup is not blocked on the broker: the service was ready after 12.2 s, against 4.8 to 5.5 s with the broker up. `KafkaAdmin` gives up on topic creation after `operation-timeout` (5 s) plus `close-timeout` (2 s); before those two settings were added, startup took 25.9 s.
* Readiness stayed `UP` (Kafka is not in the readiness group) and scoring was unaffected: 6 requests returned 200 in 17.5 to 29 ms after a first request of 237 ms.
* The events waited in `outbox`. Each relay pass blocked for `max.block.ms` (2 s) on the first record and stopped there; after about 20 s `fraud.outbox.publish.failures` was 9, the first row had `attempts = 9` and `last_error = TimeoutException: Topic fraud.decisions not present in metadata after 2000 ms.`, and the other 5 rows were untouched. An earlier version kept sending the rest of the batch after the first failure, costing 2 s per row per pass; the publisher now ends the batch at the first send that fails at once.
* SIGTERM still shut down in 3.6 s (log: `Outbox relay stopped after a final drain of 0 events; 6 still pending`). Restarted with the broker reachable, the relay published all 6 (pending 0) by the first check, 2 s after the service was ready.

## Quick start

Requirements: Python 3.13, Java 21, Maven 3.9. For the platform mode also Postgres 16, Redis 7 and Kafka 3.x (or Docker, see below).

```bash
# 1. Train (writes model/fraud_model.json and training/metrics.json; both are committed, so this is optional)
python3 -m pip install -r training/requirements.txt
python3 training/train.py

# 2. Test and run the service in memory (demo profile enables the fault injection endpoint used below)
cd service && mvn -B verify
java -jar target/fraud-decisioning-service-0.1.0.jar --spring.profiles.active=demo

# 3. Or against Postgres, Redis and Kafka: the API (scoring, reviews, outbox relay) and the worker (consumers).
#    With a real database the service insists on sign-in; this is the Keycloak of docker compose (make services).
export OIDC_ISSUER_URI=http://localhost:8082/realms/fraud-decisioning OIDC_AUDIENCE=fraud-decisioning-api
DATABASE_URL=postgresql://fraud:fraud-local@localhost:5432/fraud REDIS_URL=redis://localhost:6379/2 \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 FRAUD_KAFKA_NOTIFIER_ENABLED=false FRAUD_KAFKA_RESOLUTIONS_ENABLED=false \
  java -jar target/fraud-decisioning-service-0.1.0.jar --spring.profiles.active=demo
DATABASE_URL=postgresql://fraud:fraud-local@localhost:5432/fraud REDIS_URL=redis://localhost:6379/2 \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 FRAUD_KAFKA_RELAY_ENABLED=false PORT=8081 \
  java -jar target/fraud-decisioning-service-0.1.0.jar
```

Or with make: `make install train test run`, `make run-platform` and `make run-worker`, then `make demo` in another terminal to replay every example below.

Everything, with sign-in: `make docker-up`, then open http://localhost:8080 and sign in as `anna` with the password `fraud-local`. The other names are under [Sign-in](#sign-in).

To use the web UI against the service on port 8080, without sign-in (Node 22):

```bash
cd frontend && npm ci && npm start     # ng serve on http://localhost:4200, /api proxied to localhost:8080
```

### Examples

These are the calls in `scripts/demo.sh`, run against a fresh API process with the worker beside it, both on local Postgres 16, Redis 7 and Kafka; responses are copied from that run (`latencyMs` and timestamps vary). `latencyMs` covers the features, the model and the rules; it leaves out the idempotency check before them and the database write after them, so a client waits longer than it says. That run was before the sign-in was added: today `scripts/demo.sh` signs in as the test system `demo-robot` when the service wants it, and a resolved review also says `resolvedBy`.

Both ids are up to 64 letters, digits, `.`, `_`, `:` or `-`, starting with a letter or digit, because they are path segments of other endpoints. Earlier versions took any 64 characters. An id outside this pattern, such as the account `jane@example.com`, now gets 400, also in a retry of a transaction that was stored before; map such account ids to ones that fit before upgrading. An open review whose transaction id holds a slash can be resolved only through the topic `fraud.review-resolutions`.

An ordinary purchase:

```bash
curl -s -X POST localhost:8080/v1/transactions/score -H 'Content-Type: application/json' -d '{
  "transactionId":"tx-1001","accountId":"acct-42","amount":42.50,"currency":"USD",
  "merchantCategory":"grocery","country":"US","deviceId":"dev-a","timestamp":"2026-12-01T14:05:00Z"}'
```
```json
{"transactionId":"tx-1001","decision":"APPROVE","score":0.002124,"reasons":[],"modelVersion":"fraud-lr-1.0.0","latencyMs":23.394,"fallbackUsed":false}
```

Sending the same body again returns the stored decision unchanged, with response header `Idempotent-Replay: true`. In the same run, 12 concurrent requests with one new transaction id got one `Idempotent-Replay: false` and eleven `true`; Postgres held 1 decision row and 1 outbox row for it, and the Redis key `fraud:idem:tx-3001` had a TTL of 86,400 s.

The same id with any other detail, here an amount of 9000.00, gets 409 instead of the first decision:

```json
{"title":"Conflict","status":409,"detail":"transactionId tx-1001 was already used for a transaction with different details. Send a retry with exactly the same body, and a new transaction with a new transactionId."}
```

Night time, new device, new country, electronics:

```bash
curl -s -X POST localhost:8080/v1/transactions/score -H 'Content-Type: application/json' -d '{
  "transactionId":"tx-1002","accountId":"acct-42","amount":899.00,"currency":"USD",
  "merchantCategory":"electronics","country":"GB","deviceId":"dev-b","timestamp":"2026-12-02T02:10:00Z"}'
```
```json
{"transactionId":"tx-1002","decision":"REVIEW","score":0.730733,"reasons":["HIGH_AMOUNT","NEW_DEVICE","COUNTRY_MISMATCH"],"modelVersion":"fraud-lr-1.0.0","latencyMs":11.153,"fallbackUsed":false}
```

Fifteen minutes later on yet another device and country, buying gift cards:

```bash
curl -s -X POST localhost:8080/v1/transactions/score -H 'Content-Type: application/json' -d '{
  "transactionId":"tx-1003","accountId":"acct-42","amount":300.00,"currency":"USD",
  "merchantCategory":"gift_cards","country":"FR","deviceId":"dev-d","timestamp":"2026-12-02T02:25:00Z"}'
```
```json
{"transactionId":"tx-1003","decision":"DECLINE","score":0.896543,"reasons":["NEW_DEVICE","COUNTRY_MISMATCH","RISKY_MERCHANT_GIFT_CARDS"],"modelVersion":"fraud-lr-1.0.0","latencyMs":12.848,"fallbackUsed":false}
```

Hard rule (blocked country) declines despite a low score:

```bash
curl -s -X POST localhost:8080/v1/transactions/score -H 'Content-Type: application/json' -d '{
  "transactionId":"tx-1004","accountId":"acct-77","amount":15.00,"currency":"USD",
  "merchantCategory":"grocery","country":"KP","deviceId":"dev-x","timestamp":"2026-12-02T09:00:00Z"}'
```
```json
{"transactionId":"tx-1004","decision":"DECLINE","score":0.001267,"reasons":["BLOCKED_COUNTRY"],"modelVersion":"fraud-lr-1.0.0","latencyMs":4.53,"fallbackUsed":false}
```

Review queue and resolution over HTTP:

```bash
curl -s 'localhost:8080/v1/reviews?status=PENDING'
curl -s -X POST localhost:8080/v1/reviews/tx-1002/resolve -H 'Content-Type: application/json' \
  -d '{"outcome":"DECLINE","note":"customer did not recognise the purchase"}'
```
```json
{"id":"tx-1002","accountId":"acct-42","amount":899.00,"currency":"USD","score":0.730733,"reasons":["HIGH_AMOUNT","NEW_DEVICE","COUNTRY_MISMATCH"],"createdAt":"2026-12-16T04:59:06.169706Z","status":"RESOLVED","outcome":"DECLINE","note":"customer did not recognise the purchase","resolvedAt":"2026-12-16T04:59:06.360972Z"}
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
{"transactionId":"tx-2001","decision":"REVIEW","score":null,"reasons":["MODEL_TIMEOUT","FALLBACK_HIGH_AMOUNT"],"modelVersion":"fraud-lr-1.0.0","latencyMs":57.08,"fallbackUsed":true}
{"transactionId":"tx-2002","decision":"APPROVE","score":null,"reasons":["MODEL_ERROR"],"modelVersion":"fraud-lr-1.0.0","latencyMs":7.077,"fallbackUsed":true}
```

Replay: inspect an account's feature state, re-apply everything in the `decisions` table (the event log in memory mode), inspect again.

```bash
curl -s localhost:8080/v1/admin/features/acct-42
curl -s -X POST localhost:8080/v1/admin/replay
curl -s localhost:8080/v1/admin/features/acct-42
```
```json
{"accountId":"acct-42","transactionsRetained":3,"amountRetained":1241.5,"lastDeviceId":"dev-d","lastCountry":"FR","lastSeen":"2026-12-02T02:25:00Z"}
{"eventsReplayed":7,"accountsRebuilt":3,"durationMs":33.363}
{"accountId":"acct-42","transactionsRetained":3,"amountRetained":1241.5,"lastDeviceId":"dev-d","lastCountry":"FR","lastSeen":"2026-12-02T02:25:00Z"}
```

Stats:

```bash
curl -s localhost:8080/v1/stats
```
```json
{"total":7,"byDecision":{"APPROVE":2,"REVIEW":2,"DECLINE":3},"fallbacks":2,"idempotentReplays":1,"pendingReviews":1,"latencyMs":{"samples":7,"p50":11.153,"p95":57.08,"p99":57.08,"max":57.08},"modelVersion":"fraud-lr-1.0.0","thresholds":{"review":0.29737448075813194,"decline":0.8}}
```

#### What the run left in Postgres and Kafka

The outbox after the walkthrough (`psql`): every decision and the review resolution, each published once.

```
 id |   event_type    | transaction_id | partition_key | attempts | published
----+-----------------+----------------+---------------+----------+-----------
  1 | DECISION        | tx-1001        | acct-42       |        1 | t
  2 | DECISION        | tx-1002        | acct-42       |        1 | t
  3 | DECISION        | tx-1003        | acct-42       |        1 | t
  4 | DECISION        | tx-1004        | acct-77       |        1 | t
  5 | DECISION        | tx-1005        | acct-77       |        1 | t
  6 | REVIEW_RESOLVED | tx-1002        | acct-42       |        1 | t
  7 | DECISION        | tx-2001        | acct-90       |        1 | t
  8 | DECISION        | tx-2002        | acct-90       |        1 | t
```

On `fraud.decisions`, read back with a Python consumer: `acct-42` and `acct-90` landed on partition 0 and `acct-77` on partition 2, each account in decision order (tx-1001, tx-1002, tx-1003, then the REVIEW_RESOLVED for tx-1002). The REVIEW record:

```
partition 0, offset 1, key acct-42
headers {"event-id": "46e901eb-9c8c-3495-b5f0-b85451bb1134", "event-type": "DECISION", "schema-version": "1", "correlation-id": "tx-1002", "outbox-id": "2", "content-type": "application/json"}
value   {"score": 0.730733, "eventId": "46e901eb-9c8c-3495-b5f0-b85451bb1134", "reasons": ["HIGH_AMOUNT", "NEW_DEVICE", "COUNTRY_MISMATCH"], "decision": "REVIEW", "accountId": "acct-42", "eventType": "DECISION", "occurredAt": "2026-12-16T04:59:06.169705987Z", "transaction": {"amount": "899.00", "country": "GB", "currency": "USD", "deviceId": "dev-b", "timestamp": "2026-12-02T02:10:00Z", "merchantCategory": "electronics"}, "fallbackUsed": false, "modelVersion": "fraud-lr-1.0.0", "schemaVersion": 1, "transactionId": "tx-1002"}
```

The worker's case projection, `GET /v1/cases` (served by the API, which reads the same table; newest first):

```json
[{"transactionId":"tx-2001","accountId":"acct-90","status":"OPEN","score":null,"reasons":["MODEL_TIMEOUT","FALLBACK_HIGH_AMOUNT"],"openedAt":"2026-12-16T04:59:06.468314Z","outcome":null,"closedAt":null},{"transactionId":"tx-1002","accountId":"acct-42","status":"CLOSED","score":0.730733,"reasons":["HIGH_AMOUNT","NEW_DEVICE","COUNTRY_MISMATCH"],"openedAt":"2026-12-16T04:59:06.169706Z","outcome":"DECLINE","closedAt":"2026-12-16T04:59:06.360972Z"}]
```

Then an analyst verdict for tx-2001 on `fraud.review-resolutions`, a contradicting verdict, a repeat of the first one, and two broken records on `fraud.decisions`:

```
fraud.review-resolutions  key tx-2001  {"schemaVersion":1,"resolutionId":"res-2001-a","transactionId":"tx-2001","outcome":"APPROVE","note":"customer confirmed the booking","analyst":"analyst-7"}
fraud.review-resolutions  key tx-2001  {"schemaVersion":1,"resolutionId":"res-2001-b","transactionId":"tx-2001","outcome":"DECLINE","analyst":"analyst-9"}
fraud.review-resolutions  key tx-2001  (the first verdict again)
fraud.decisions           key acct-x   {"schemaVersion":1,"eventType":"DECISION"}
fraud.decisions           key acct-y   not json
```

The review was resolved to APPROVE, its REVIEW_RESOLVED went through the outbox, and `GET /v1/cases/tx-2001` showed `"status":"CLOSED","outcome":"APPROVE"`. The worker's `GET /v1/admin/messaging`:

```json
{"outbox":{"pending":0,"relayRunning":false,"published":0,"failedBatches":0},"topics":{"decisions":"fraud.decisions","resolutions":"fraud.review-resolutions"},"consumers":{"consumed|review-notifier|applied":4,"consumed|review-notifier|ignored":5,"consumed|review-resolutions|applied":1,"consumed|review-resolutions|duplicate":1,"dlt|fraud.decisions":2,"dlt|fraud.review-resolutions":1}}
```

The dead letters, with their headers (long values cut here):

```
fraud.review-resolutions.DLT  partition 0, offset 0, key tx-2001
  kafka_dlt-original-topic = fraud.review-resolutions
  kafka_dlt-original-consumer-group = fraud-review-resolutions
  kafka_dlt-exception-cause-fqcn = dev.frauddecisioning.messaging.ResolutionConflictException
  fraud-dlt-error-class = dev.frauddecisioning.messaging.ResolutionConflictException
  fraud-dlt-error = Review tx-2001 is already resolved to APPROVE, resolution res-2001-b says DECLINE
  value {"schemaVersion":1,"resolutionId":"res-2001-b","transactionId":"tx-2001","outcome":"DECLINE","analyst":"analyst-9"}

fraud.decisions.DLT  partition 0, offset 0, key acct-x
  fraud-dlt-error-class = dev.frauddecisioning.messaging.InvalidMessageException
  fraud-dlt-error = Message breaks the fraud.decisions v1 schema: $: required property 'accountId' not found; $: required property 'decision' not found; ...
fraud.decisions.DLT  partition 0, offset 1, key acct-y
  fraud-dlt-error = Not valid JSON: Unrecognized token 'not': was expecting (JSON String, Number, Array, Object or token 'null', 'true' or 'false')
```

Committed offsets afterwards: `fraud-review-notifier` at the end of all three `fraud.decisions` partitions (including the two dead-lettered records) and `fraud-review-resolutions` at the end of its partition, lag 0 for both.

Other endpoints: `GET /v1/admin/events?limit=20` shows the latest events (the outbox with Postgres), `GET /v1/cases?status=OPEN` filters the projection (oldest first, closed cases by closing time, last first), and `GET /v1/model` returns the loaded model (version, type, intercept, each feature with its reason code, coefficient, mean and standard deviation), the thresholds in force and the one exported with the model, the hard and fallback rule settings, the active stores and whether fault injection is on. Invalid requests return an RFC 9457 problem body listing each field error.

## Model metrics (synthetic data)

From `training/metrics.json`: 60,000 synthetic transactions, seed 42, fraud rate 3.02%, held-out test split of 12,000 rows with 362 fraud rows. Precision and recall are at each model's own F1 maximising threshold chosen on the validation split.

| Model (synthetic data, held-out test split) | Exported | Threshold | Precision | Recall | ROC-AUC | PR-AUC |
|---|---|---|---|---|---|---|
| Logistic regression | yes | 0.2974 | 0.6957 | 0.3536 | 0.8805 | 0.4892 |
| Gradient boosting (comparison) | no | 0.1888 | 0.5271 | 0.4033 | 0.8660 | 0.4834 |

These numbers describe how well the models recover patterns planted by `training/fraud_training/data.py`. They say nothing about performance on real transactions. On this data the simpler model ranks as well as the gradient boosting model, which is one reason the logistic regression is the one exported.

## Sign-in

![Inside the sign-in: the pages, the gateway, the token and role checks, the controllers, and the stores that keep who decided. The color key is in the picture](docs/sign-in.png)

People sign in on Keycloak's page. The [sign-in gateway](../../../shared/sign-in-gateway) keeps their token on the server and gives the browser a cookie that scripts can't read. It passes each request on with the caller's token, and the service checks the token and the role again, for every route, before a controller runs.

| Role | May |
|---|---|
| `viewer` | see live decisions, the numbers, and the model with its rules, without account and device |
| `analyst` | also see account details, and decide held payments. Needs a second step in a cloud |
| `admin` | everything a viewer may, and also send test payments, replay, see messaging and use the demo's fault switch. Needs a second step in a cloud |
| `payment-switch` | a system, not a person: send payments for scoring, and nothing else. It can't read a single decision back |

- **One table.** `service/src/main/resources/permissions.json` names every route and its roles. A route without a line stops the service at start (`SecurityConfig`), and a test asks for every route with every role.
- **Accounts are for analysts.** For everybody else the event stream has `accountId` and `deviceId` as `null`, and the feature store, the review queue and the cases are closed.
- **Who decided.** Every resolved review keeps the account's id, which never changes, and the name it had, and `GET /v1/reviews?status=RESOLVED` shows the name as `resolvedBy`. A verdict from Kafka keeps the analyst that its message names, and the topic it came from. The log names who decided, who asked for a replay and who used the fault switch.
- **Keycloak away?** The service goes on with the public keys it has. A token it can't check at all gets a 503 with `Retry-After` and not a 401, so nobody is told to sign in again for nothing.
- **Without sign-in** (`make run`) the service answers to this computer only, the page says so, and the service refuses to start with `DATABASE_URL`.

`docker compose up --build` has one test person for each case. The password of all of them is `fraud-local` (`TEST_PASSWORD`):

| Name | Roles |
|---|---|
| `vera`, `anna`, `adam` | viewer, analyst, admin |
| `sam` | analyst and admin |
| `nora` | none yet |

The payment switch gets a token of its own and calls the same address:

```bash
TOKEN=$(curl -s localhost:8082/realms/fraud-decisioning/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=card-switch -d client_secret=local-card-switch-secret | jq -r .access_token)
curl -s -X POST localhost:8080/api/v1/transactions/score -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"transactionId":"tx-9001","accountId":"acct-9","amount":42.50,"currency":"USD","merchantCategory":"grocery","country":"US","deviceId":"dev-a","timestamp":"2026-12-01T14:05:00Z"}'
curl -s localhost:8080/api/v1/stats -H "Authorization: Bearer $TOKEN"      # 403
```

In a cloud it signs its request for a token with its own key, and no secret is shared. Accounts, roles and systems are described in `sign-in/sign-in.json`; `make realm` writes the two realm files from it.

What it costs, for one payment scored after the other over HTTP on Postgres and Redis, on a machine with 4 cores that runs everything: 3.7 ms before the sign-in was added and 4.1 ms after, straight from the service, and about 4 ms more through the gateway (medians). With eight callers at once a payment took 6.8 ms before and 7.9 ms after, and the machine did 15% fewer a second. The signature of a token is checked once and not with every payment; without that the drop was twice as large. Through the gateway this one machine scored about 450 payments a second. The gateway lets one system send 1,000 a second (`LIMIT_SYSTEM_RATE`); raise it, and the replicas, for more.

## Local load check

`scripts/load_check.py` (standard library only) sends synthetic transactions from a thread pool to a running service, after 500 warm up requests, and reads `/v1/stats` afterwards. Where the service wants a sign-in it signs in as `demo-robot`; through the gateway of docker compose, use `--url http://localhost:8080/api --rate 300`. The numbers below are from before the sign-in was added; what it costs is under [Sign-in](#sign-in).

Method: 5,000 requests, 16 concurrent client threads, on one 4 vCPU Linux container (Intel Xeon, 2.1 GHz), Java 21, Python 3.13. The client, the service and (for the second column) Postgres 16, Redis 7, the Kafka broker and the worker process all shared those four cores, and other workloads were running on the machine. One run each:

| Measure | In memory (default profile) | Postgres + Redis + Kafka (API, worker running beside it) |
|---|---|---|
| Throughput seen by the client | 1,016.7 requests/s | 542.5 requests/s |
| Client round trip p50 / p95 / p99 | 14.1 / 31.1 / 44.9 ms | 25.1 / 61.3 / 84.5 ms |
| In-process decision latency p50 / p95 / p99 (5,500 samples incl. warm up) | 0.34 / 13.8 / 28.4 ms | 9.9 / 37.2 / 49.5 ms |
| Model fallbacks (`MODEL_TIMEOUT`) | 6 | 0 |
| Outbox after the run | n/a | 5,500 published, 0 pending, 0 failed batches |
| Consumer lag 3 s after the run | n/a | 0 for both groups |

Caveat: this is a smoke check, not a benchmark. The Python client shares the cores with everything else and is probably the bottleneck, so throughput is a floor for this machine rather than a capacity figure. The platform column pays for one Postgres transaction (decision, outbox row, review case for REVIEW) and several Redis round trips (idempotency key, feature snapshot and update) per decision. The client's figures include all of that; the in-process latency covers only the features, the model and the rules, so its difference between the columns is the Redis feature store and the busier machine, not Postgres. This run is from before the feature snapshot and update became one round trip. The 6 fallbacks in the in-memory run are model calls that missed the 50 ms budget; the machine was shared with other workloads during the run, and an earlier in-memory run of this check on the same container recorded none, so the count varies from run to run. The random traffic produces many device and country changes, so its decision mix is not meaningful.

## Web UI

`frontend/` holds **Fraud Operations**, a separate deployable that talks to the service over its HTTP API only.

Stack: Angular 22 (standalone components, signals and `httpResource`, the built-in control flow, zoneless change detection, OnPush everywhere), Angular Material 22, strict TypeScript, ESLint with angular-eslint (template accessibility rules on), Prettier. Unit tests use the Vitest runner of `@angular/build:unit-test` with jsdom, so they need no browser, and mock the API with `HttpTestingController`.

| Screen | What it shows | API |
|---|---|---|
| Live decisions | Polls every 2 seconds (pause and resume): decisions and their share by outcome, pending reviews, fallbacks, idempotent replays, latency p50, p95, p99 and max; the newest 100 events, newest first and new rows highlighted, each with amount, merchant, country, decision, score on a bar showing the live review and decline bands, reason codes, `rule hit` and `fallback` markers, and analyst resolutions; filter by decision or fallback only. Counters and percentiles are kept per API process, so with several replicas (2 in `k8s/base`) they change with the replica that answers a poll; pending reviews and the events come from the shared store | `GET /v1/stats`, `GET /v1/admin/events?limit=100` |
| Score a transaction | A form for a synthetic transaction with five scenarios (everyday purchase, night electronics on a new device, gift cards abroad, blocked country, over the amount limit) and client-side checks matching the API's validation. The result: decision, score against the thresholds, hard and fallback rule hits, the model's reasons in order with plain labels, fallback, the latency the service measured, idempotent replay (from the `Idempotent-Replay` header, with a "Send again (same id)" button), and what the feature store now holds for the account | `POST /v1/transactions/score`, `GET /v1/admin/features/{accountId}`, `GET /v1/model` |
| Review queue | Pending cases, oldest first, with amount, score and reasons; a case panel to approve or decline with a note (up to 500 characters); a 409 (resolved meanwhile) or 404 is explained and the list reloaded; the resolved tab shows outcome, who decided, note and time, last resolved first. Each list holds at most 1,000 cases | `GET /v1/reviews?status=`, `POST /v1/reviews/{id}/resolve` |
| Model and rules | Model version, type, intercept, timeout and active stores; the approve, review and decline bands; hard rules (blocked countries, amount limit) and fallback rules; every feature with its reason code and coefficient, by weight; with the `demo` profile, model fault injection (off, error, slow) | `GET /v1/model`, `GET` and `PUT /v1/admin/fault-injection` |

Every page has loading, empty and error states. When the service cannot be reached the page says so ("The fraud decisioning API is not reachable (HTTP 502). Check that the service is running.") with a Retry button, and the live page keeps polling until it is back; problem details from the service are shown with their field errors. Everything shown comes from the API; the UI has no sample data, and the toolbar says that the transactions are synthetic. Who is not signed in sees the start page, and the pages follow the role: only an admin can score a test payment and use the fault switch, only an analyst sees the review queue and accounts. A page that somebody opens by its address names the role it needs.

Per-event latency is not part of the decision event stream, so the live page shows latency as the service's percentiles; the scoring page shows the exact latency of each request.

How it reaches the API: the browser calls `/api/...` on the UI's own origin. `ng serve` forwards it to `http://localhost:8080` (`frontend/proxy.conf.json`), and in the stack the sign-in gateway sends it to the API and everything else to nginx, with the `/api` prefix removed. The service therefore needs no CORS configuration.

```bash
cd frontend
npm ci
npm start                 # dev server on :4200 with the /api proxy; the service must run on :8080
npm run lint              # ESLint (angular-eslint, typescript-eslint)
npm run format:check      # Prettier
npm run typecheck         # tsc on the app, the specs and the browser tests
npm test                  # Vitest + jsdom, no browser
npm run e2e               # every role signs in with a browser; the stack of docker compose must run
npm run build             # production build in dist/fraud-operations/browser
```

The container image (`frontend/Dockerfile`) builds with `node:22-alpine` and serves the result with `nginxinc/nginx-unprivileged:1.27-alpine` on port 8080 as a non-root user. The nginx config (`frontend/nginx/default.conf`) serves the single page app with a history fallback, sets a Content-Security-Policy (scripts from `'self'` only), `X-Content-Type-Options`, `X-Frame-Options`, `Referrer-Policy` and `Permissions-Policy`, gzips text responses, caches hashed assets for a year and `index.html` not at all, and answers `/healthz` for the `HEALTHCHECK` and the probes. It has no way to the API.

## Run on Docker and Kubernetes

The Compose stack was run here, with images built from the same files on this machine: the browser tests and the demo pass against it. CI builds every image itself, starts the stack and runs the same tests.

**Image.** `Dockerfile` (build context: this directory) has a Maven stage (`maven:3.9.11-eclipse-temurin-21`) that resolves dependencies in their own layer and packages the jar with the model and schemas, and a runtime stage (`eclipse-temurin:21.0.8_9-jre-noble`) that runs as uid 10001 with a `HEALTHCHECK` on `/actuator/health/liveness` (bash `/dev/tcp`, because the JRE image has no curl).

```bash
docker build -t realtime-fraud-decisioning:local .
```

**docker compose.** `docker-compose.yml` starts `postgres` (`pgvector/pgvector:pg16`), `redis` (`redis:7-alpine`, append-only file), `kafka` (`apache/kafka:3.9.0`, KRaft, auto topic creation off), `kafka-init` (creates the four topics), `api` (outbox relay on, consumers off), `worker` (consumers on, relay off), `ui` (the web UI, built from `frontend/`), `keycloak` (port 8082) and `gateway` (port 8080), which is the only way to the API and the UI. Every port answers to this computer only. The stack has health checks, `depends_on` conditions and named volumes for the three stores.

```bash
docker compose up --build             # http://localhost:8080, sign in as anna, adam, ... with the password fraud-local
make demo                             # the walkthrough through the gateway, signed in as demo-robot
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --all-groups
docker compose down -v
```

**Kubernetes (kind).** `k8s/base` holds the application only: Deployments `fraud-api` and `fraud-worker` (startup, readiness and liveness probes on the actuator endpoints, requests and limits, `runAsNonRoot`, `readOnlyRootFilesystem` with an `emptyDir` on `/tmp`, all capabilities dropped), a Service for the API, a ConfigMap, an HPA on CPU for the API (2 to 8 replicas at 70%), and a PodDisruptionBudget per Deployment; and the web UI as Deployment and Service `fraud-ui` (nginx as uid 101, `readOnlyRootFilesystem` with an `emptyDir` on `/tmp`, `/healthz` probes, requests and limits). It also takes in the sign-in gateway from `shared/sign-in-gateway/k8s/gateway`, with its settings in the ConfigMap `gateway-config` and the Secret `gateway-secrets`. Its network rules let only the gateway reach the API and the UI, on a cluster that enforces NetworkPolicy. The API and worker Deployments read `DATABASE_URL` from the Secret `fraud-decisioning-secrets`, which base names but never defines. `k8s/overlays/local` sets the images to `realtime-fraud-decisioning:local` and `realtime-fraud-decisioning-ui:local` with `imagePullPolicy: IfNotPresent`, generates that Secret with local-only values, sets one replica of each Deployment and a replication factor of 1, and adds single replica StatefulSets and Services for Postgres (pgvector image), Redis and Kafka plus a Job that creates the topics.

```bash
kind create cluster --name fraud
make k8s-local                                                 # builds, loads the images, Keycloak, then the project
kubectl -n fraud-decisioning rollout status deploy/fraud-api
kubectl -n identity port-forward svc/keycloak 8082:80 &        # the sign-in page
kubectl -n fraud-decisioning port-forward svc/gateway 8080:80  # http://localhost:8080, password local-development-only
```

`KIND_CLUSTER=<name> make k8s-local` takes another cluster than `fraud`.

In production the StatefulSets are replaced by managed Postgres, Redis and Kafka and the Secret comes from a secret manager: see the next section.

## Run on AWS, Azure or Google Cloud

The overlays `k8s/overlays/aws`, `azure` and `gcp` run the same base on EKS, AKS or GKE against the managed services that `../../../infra/terraform/<cloud>` creates. Each is `overlays/local` without the Postgres, Redis and Kafka StatefulSets, the topic Job and the `secretGenerator`, plus:

```text
k8s/overlays/aws    EKS: namespace fraud-decisioning (Pod Security restricted), ServiceAccount
                    realtime-fraud-decisioning with eks.amazonaws.com/role-arn (IRSA), SecretStore for
                    Secrets Manager, ExternalSecrets into fraud-decisioning-secrets and gateway-secrets, ALB Ingress with an ACM
                    certificate limited to inbound-cidrs, ECR images; RDS (sslmode=require), ElastiCache
                    rediss://, MSK SASL_SSL SCRAM-SHA-512 on 9096
k8s/overlays/azure  AKS: the same ServiceAccount with azure.workload.identity/client-id and tenant-id, the
                    azure.workload.identity/use pod label, SecretStore for Key Vault, Gateway API with
                    app routing, limited by azure-allowed-ip-ranges, ACR images; Flexible Server
                    (sslmode=require), Azure Cache for Redis rediss://...:6380, Event Hubs Kafka endpoint
                    :9093 with SASL_SSL PLAIN
k8s/overlays/gcp    GKE: the same ServiceAccount with iam.gke.io/gcp-service-account, SecretStore for
                    Secret Manager, gce Ingress with a ManagedCertificate and a BackendConfig that attaches a
                    Cloud Armor policy, Artifact Registry images; Cloud SQL by private IP (sslmode=require;
                    Cloud SQL Auth Proxy sidecar patch included, commented out), Memorystore with
                    REDIS_CA_CERT, Managed Kafka bootstrap.<cluster>.<region>.managedkafka.<project>.cloud.goog:9092
```

They follow the Terraform contract (`infra/README.md`): namespace `fraud-decisioning`, ServiceAccount `realtime-fraud-decisioning` (the subject the workload identity trusts), and the runtime secret Terraform writes (`DATABASE_URL`, `REDIS_URL`, `REDIS_CA_CERT` on Google Cloud, `KAFKA_*`), which External Secrets Operator syncs into `fraud-decisioning-secrets`. The Deployments read that Secret after the ConfigMap, so its values win over the in-cluster hosts in the base ConfigMap. The API and worker Deployments run under the ServiceAccount; the web UI does not need it. The images are `<registry>/realtime-fraud-decisioning` and `<registry>/realtime-fraud-decisioning-ui`, and every account-specific value is a placeholder such as `<account-id>` or `REPLACE_WITH_IMAGE_TAG`.

Everything goes to the sign-in gateway, and the load balancer checks `/auth/healthz` on it (on Azure through Gateway API, because support for the managed NGINX ended in November 2026). The gateway has an ExternalSecret of its own and never sees the database. Keycloak comes first and once for all projects: `kubectl apply -k sign-in`, then `shared/sign-in-gateway/k8s/keycloak/overlays/<cloud>`. Each cloud also admits only the source ranges you set (`REPLACE_WITH_ALLOWED_CIDRS` on AWS and Azure, a Cloud Armor policy on Google Cloud); widen them when you open the project.

- **AWS:** MSK with SASL/SCRAM over TLS on 9096 (the Terraform default), replication factor 3, and the service creates its four topics. TLS only (9094) is `KAFKA_SECURITY_PROTOCOL=SSL`; IAM (9098) needs a signer this client does not ship.
- **Azure:** Event Hubs with SASL_SSL PLAIN, user `$ConnectionString` and the connection string as password, both from the secret. `KAFKA_CREATE_TOPICS=false`: create `fraud.decisions`, `fraud.decisions.DLT`, `fraud.review-resolutions` and `fraud.review-resolutions.DLT` (3 partitions each) as event hubs with Terraform's `kafka_topics`. The certificate comes from Key Vault, by the names in `k8s/overlays/azure/gateway.yaml`.
- **Google Cloud:** the Terraform secret sets `KAFKA_SASL_MECHANISM=OAUTHBEARER`, which this client does not implement. The overlay overrides it, as env entries on the API and worker containers, with SASL_SSL PLAIN: the service account email as user and its base64 encoded key from the secret `fraud-decisioning-kafka-sasl` as password, which Managed Kafka accepts. The Ingress names its class with the annotation `kubernetes.io/ingress.class: "gce"`, because GKE ignores `spec.ingressClassName`.

```bash
kubectl kustomize k8s/overlays/aws > /dev/null    # azure, gcp likewise
kubectl apply -k k8s/overlays/aws                 # after replacing the placeholders
```

Every overlay renders with `kubectl kustomize` (base 18 objects, local 29, aws 24, azure 25, gcp 27), and a real Kubernetes 1.35 API server accepted them in a dry run. No pod was started from them, none was applied to a real cloud, and the TLS and SASL paths were tested with unit tests, not against a managed service.

## Tests

```bash
python3 -m pytest -q training/tests                 # 13 tests
cd service && mvn -B verify                         # 164 tests, no services needed
cd frontend && npm test                             # 54 web UI tests, no browser needed
# integration tests (tag "integration"); each class is skipped unless its variables are set
cd service && DATABASE_URL=postgresql://user:pass@localhost:5432/fraud REDIS_URL=redis://localhost:6379/2 \
  KAFKA_BOOTSTRAP_SERVERS=localhost:9092 mvn -B verify -Pintegration      # 37 tests
make test-browser                                   # 12 tests; needs make docker-up in another terminal
```

Offline (164 Java, 13 Python, 54 web UI):

* Python: export format and array lengths, parity samples against the plain logistic formula, metrics file, rejection of malformed exports, seeded and imbalanced generator, validity of the committed model.
* `PermissionTableTest` (45): every route with every role, without a sign-in, with an expired token and with another project's token; a route that is missing in the table stops the start.
* `SignInCheckTest` (9), `ActorTest`, `WhoDecidedWhatTest`: whose tokens are refused, Keycloak away or with a new key, a token that is checked once and still ends on time; accounts hidden from everybody but an analyst; who decided, over HTTP and from Kafka.
* `RulesEngineTest` (13): blocked country, amount limit, threshold band edges, invalid thresholds, rules only fallback.
* `InMemoryFeatureStoreTest` (11): 1h and 24h windows, device and country flags, account isolation, pruning, expiry of the features kept for retries; and the 5 tests of `FeatureStoreContract`, which `RedisFeatureStoreIT` runs against Redis too: a retry gets the features of its first attempt and counts once, also with 16 concurrent attempts at one id; an id used for other details is a conflict; a future timestamp does not empty the windows; recording the history again changes nothing.
* `LogisticModelScorerTest` (4): Java and scikit-learn parity, feature names, reason codes.
* `DecisionServiceTest` (10): idempotency (sequential and 16 concurrent duplicates, conflict on other details), 2,000 concurrent requests with no fallback, fallback when the scorer throws, fallback on timeout, hard rule override, review queue, the order and limit of its lists, replay rebuilds feature state.
* `DecisionServiceIdempotencyTest` (11): a new id skips the store lookup, a seen id waits for the other replica, losing the insert race returns the winner's decision, a failed write releases the Redis key and its retry gets the score of the first attempt (0.730733, with the real model), the same id with other details is a conflict on every path, a wrong reuse of an old id does not block the right retry, a replay that fails half way changes nothing, a burst scored during a replay is still declined and counts once.
* `ScoringApiIntegrationTest` (9): controller happy path with idempotent replay header, review resolve (200, 409, 404), blocked country, injected model failure, validation errors (future and pre-1970 timestamps, ids that cannot be a path segment, control characters), 409 for a reused id, replay, stats and health.
* `MessageCodecTest` (7): round trip through the schema, deterministic event ids, producer-side and consumer-side validation, unknown fields tolerated, resolution messages.
* `OutboxRelayTest` (4): backlog published in order and keyed by account, a failed send keeps it and everything after it, resolutions follow their decision on the same key, drain on shutdown.
* `KafkaOutboxPublisherTest` (4): record key and headers, confirmed prefix on failure, ack timeout, a send that fails at once ends the batch.
* `ConsumerListenersTest` (5): cases opened and closed with an ack after each message, redelivery is a duplicate, poison and conflicting messages are not acknowledged.
* `PlatformEnvironmentPostProcessorTest` (11): sign-in off keeps the service on this computer, `DATABASE_URL` to JDBC properties, profiles switched on by the variables, the Redis database index reaching the connection factory; the Terraform `DATABASE_URL` with `sslmode` as pgJDBC parses it, clear errors for invalid URLs that never show the password, the Kafka security and Redis CA settings reaching the environment, invalid Kafka or Redis settings stopping the startup.
* `KafkaSecurityTest` (7): protocol, mechanism, JAAS line (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, quotes escaped) and PEM trust store from the `KAFKA_*` variables, validation messages that never contain the password, the settings reaching Spring's producer, consumer and admin factories, real Kafka clients built from them.
* `RedisTlsTest` (4): `REDIS_CA_CERT` as PEM text or file, rejected without `rediss://` or without a certificate, TLS with the CA bundle reaching the Lettuce connection factory.
* `ApiExceptionHandlerTest` (2): a store that is unreachable or does not answer in time is a 503 with `Retry-After`.
* `ModelInfoApiTest` (2): `GET /v1/model` reports the loaded model, the configured thresholds next to the exported one, the rule settings, no stores and fault injection off; the reason code for each model feature.
* Web UI (54, Vitest with jsdom, in 7 files): signing in and out, an ended sign-in, the pages of each role; problem details and unreachable-service mapping, reason code labels and rule hit sorting, formatters, the transaction id and UTC time helpers; the live page (counters, newest-first stream with rule hits, fallback and resolutions, polling every 2 s, pause, decision filter, recovery after the service was unreachable); the scoring page (request body from a scenario, decision with rule hits, latency and account features, idempotent replay on resend, invalid input and ids never sent, no model reasons explained, no scenario in the future, 400 field errors shown); the review queue (list, resolve with a note and reload, 409 explained and still shown after the reload, resolved tab); the model page (thresholds, rules, features by weight, configured versus exported threshold, fault injection switch, retry); the app shell. All 54 pass locally, as do lint, the format check, the typecheck and the production build.

Browser (12, `frontend/e2e`, Playwright on the whole Compose stack): every role signs in on Keycloak's page, does what it may and is refused the rest; no token reaches the browser; an analyst decides a held payment and others see who did; the payment switch reads nothing; a page of another site can change nothing; sign-out ends both sessions.

Integration (37), run here against local Postgres 16.16, Redis 7.0.15 and the local Kafka broker, each with its own schema (`it_<run>`), key prefix (`fraud:it-<run>:`), topics (`it-<run>.fraud.*`) and consumer groups, all removed afterwards:

| Class | Needs | Tests | Covers |
|---|---|---|---|
| `PostgresStoreIT` | `DATABASE_URL` (one test also `REDIS_URL`) | 16 | Flyway schema and indexes, and the check constraints refusing bad rows; the same id with other details refused on every path; an account's later event waits for the earlier one's commit; a verdict with the longest note and analyst name applied; lists of more than 1,000 cases keep the newest; the `sslmode` of `DATABASE_URL` reaches the server (`disable` connects unencrypted, `require` is refused by a server without TLS and encrypted by one with it); decision, review case and outbox row written together; a failed outbox insert rolls the decision back; resolution and its event in one transaction; retries of one transaction id served from Postgres, also after a restart; two replicas racing on one id store one decision, with and without the Redis guard; relay marks confirmed rows and keeps the rest; only one relay publishes at a time; the notifier projection ignores redelivered events; replay from the decisions table |
| `RedisIT` | `REDIS_URL` | 3 | SET NX EX claims an id once with a TTL and release frees it; an unreachable Redis answers "unknown"; feature keys under the prefix with a TTL |
| `RedisFeatureStoreIT` | `REDIS_URL` | 10 | the 5 `FeatureStoreContract` tests with two store instances as replicas; every key expires; an account that holds a future timestamp from an earlier version recovers and keeps the rest of its history; entries that an earlier version wrote as 42.5 or 42 are not counted again; an account that lost only its profile key is still counted and repaired by recording again |
| `OutageIT` | `DATABASE_URL`, `REDIS_URL` | 3 | Postgres, then Redis, stops answering while the service runs: 503 with `Retry-After` in time, and the retry is decided once the store answers again; a transaction left open by a lost replica blocks its account only until the timeout |
| `KafkaInMemoryOutboxIT` | `KAFKA_BOOTSTRAP_SERVERS` | 2 | in-memory store plus Kafka: events keyed by account, the notifier opens a case; a poison message reaches the DLT with its error and the partition moves on |
| `KafkaPlatformIT` | all three | 3 | over real HTTP: REVIEW decision to Postgres, relay to Kafka in order on one partition, notifier opens the case, a verdict on the resolutions topic resolves the review and closes the case, replay; 12 concurrent retries of one id store 1 decision and 1 outbox row and the Redis key sits in the database named by `REDIS_URL`; a schema-breaking decision event and a conflicting verdict land in their DLTs while a repeated verdict counts as a duplicate |

Last local result: `Tests run: 37, Failures: 0, Errors: 0, Skipped: 0`, BUILD SUCCESS in 33.9 s, on a machine shared with other builds. With only `KAFKA_BOOTSTRAP_SERVERS` set, the 2 `KafkaInMemoryOutboxIT` tests run and the others are skipped; with only `DATABASE_URL` and `REDIS_URL`, the 32 Postgres and Redis tests run and 5 are skipped.

CI: the repository workflow `java-realtime-fraud-decisioning.yml` runs the training script and the Python tests, `mvn -B verify` on Java 21, the integration tests against service containers, a `frontend` job (`npm ci`, lint, format check, typecheck, unit tests, production build) a `container` job that builds both images, checks the realm files and renders the compose file and manifests, and a `sign-in` job that starts the whole stack and runs the browser tests and the demo.

## Configuration

Connection variables (each one also switches on its Spring profile):

| Variable | Example | Effect |
|---|---|---|
| `DATABASE_URL` | `postgresql://fraud:secret@host:5432/fraud[?sslmode=require]` | `postgres` profile: Postgres store, Flyway, outbox |
| `REDIS_URL` | `redis://host:6379/2` or `rediss://` | `redis` profile: Redis feature store; with Postgres also the idempotency guard |
| `KAFKA_BOOTSTRAP_SERVERS` | `host:9092` | `kafka` profile: relay, consumers, topics |
| `REDIS_CA_CERT`, `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CA_LOCATION`, `KAFKA_REPLICATION_FACTOR`, `KAFKA_CREATE_TOPICS` | unset, `PLAINTEXT`, `1`, `true` | TLS and SASL; see TLS and managed services |
| `OIDC_ISSUER_URI`, `OIDC_AUDIENCE` | `http://localhost:8082/realms/fraud-decisioning`, `fraud-decisioning-api` | The Keycloak realm and the audience a token must have. Unset: no sign-in, this computer only, and no `DATABASE_URL` |
| `OIDC_JWKS_URI` | the realm's own | Where to read the public keys, when the service reaches Keycloak by another name than the browser |
| `PORT` | `8080` | HTTP port |
| `DB_POOL_SIZE` | `10` | Hikari pool size |
| `DB_SOCKET_TIMEOUT` | `10` | Seconds a Postgres statement may go without an answer (pgJDBC `socketTimeout`) |
| `DB_IDLE_IN_TRANSACTION_TIMEOUT` | `30s` | Postgres ends a transaction whose client is silent for this long (`idle_in_transaction_session_timeout`); keep it above `fraud.kafka.relay.ack-timeout` |

Properties (as environment variables: upper case, dots to underscores, dashes removed, for example `FRAUD_KAFKA_RELAY_ENABLED`):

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
| `fraud.redis.key-prefix` | `fraud:` | Prefix of every Redis key |
| `fraud.idempotency.ttl` | `24h` | Lifetime of `fraud:idem:*` keys |
| `fraud.idempotency.in-flight-wait` | `2s` | How long a request polls Postgres for another replica's decision |
| `fraud.kafka.topics.decisions` | `fraud.decisions` | Decision events topic (DLT: same name plus `.DLT`) |
| `fraud.kafka.topics.resolutions` | `fraud.review-resolutions` | Analyst verdicts topic |
| `fraud.kafka.partitions` / `fraud.kafka.replication-factor` | `3` / `1` (`KAFKA_REPLICATION_FACTOR`) | Used when the service creates missing topics |
| `fraud.kafka.relay.enabled` | `true` | Run the outbox relay in this process |
| `fraud.kafka.relay.batch-size` / `interval` | `200` / `200ms` | Rows per pass, idle pause between passes |
| `fraud.kafka.relay.ack-timeout` | `12s` | Longest wait for broker acknowledgements of one batch |
| `fraud.kafka.relay.retention` | `7d` | Published outbox rows older than this are deleted |
| `fraud.kafka.notifier.enabled` / `group-id` | `true` / `fraud-review-notifier` | Case projection consumer |
| `fraud.kafka.resolutions.enabled` / `group-id` | `true` / `fraud-review-resolutions` | Verdict consumer |
| `fraud.kafka.retry.max-retries` / `initial-interval` / `multiplier` / `max-interval` | `3` / `200ms` / `2.0` / `2s` | Consumer retry backoff before the DLT |

Profiles: `demo` (fault injection on), and `postgres`, `redis`, `kafka`, normally switched on by the variables above. The producer settings (`acks=all`, idempotence, `delivery.timeout.ms` 10 s, `max.block.ms` 2 s) and consumer settings (auto commit off, manual immediate ack, 3 listener threads) are in `application-kafka.yml`.

What was run here: the offline build and the Python tests; the 37 integration tests against local Postgres, Redis and Kafka; the API and worker as two local processes for the walkthrough, the Kafka checks, the load check and the broker-down and Redis-down checks above. The Compose stack ran with the browser tests and the demo, on images built from the same files. What was not run here: a Kubernetes cluster (the manifests passed a dry run on an API server) and the managed cloud services.

## Structure

```
.
├── model/fraud_model.json            exported model (shared by training and service)
├── schemas/                          JSON Schemas of the Kafka messages (packaged into the jar)
├── training/
│   ├── train.py                      generate, split, train, evaluate, export
│   ├── fraud_training/               data generator, features, export and validation
│   ├── tests/                        test_export.py, test_cli.py
│   ├── metrics.json
│   └── requirements.txt
├── service/
│   ├── pom.xml                       Maven profile "integration" runs the tagged integration tests
│   └── src/
│       ├── main/java/dev/frauddecisioning/
│       │   ├── api/                  controllers (scoring, reviews, cases, admin, model, messaging), problem responses
│       │   ├── config/               properties, wiring per profile, DATABASE_URL and REDIS_URL mapping, Kafka security, Redis TLS
│       │   ├── decision/             DecisionService pipeline and DTOs
│       │   ├── events/               in-memory event log and replay
│       │   ├── features/             FeatureStore, in-memory and Redis
│       │   ├── idempotency/          Redis SET NX EX guard
│       │   ├── messaging/            codec and schemas, Kafka publisher, consumers, case projection
│       │   ├── model/                model loading, vectorizer, logistic scorer
│       │   ├── outbox/               outbox relay
│       │   ├── review/               in-memory review queue
│       │   ├── rules/                hard rules, score bands, fallback
│       │   ├── security/             SecurityConfig, the token check, the permission table, Actor (who is asking)
│       │   ├── stats/                counters and latency percentiles
│       │   └── store/                DecisionStore: in-memory and Postgres (JDBC)
│       ├── main/resources/           application*.yml, permissions.json, db/migration (Flyway), redis (Lua script)
│       └── test/java/.../it/         integration tests
├── sign-in/                          sign-in.json (roles, test people, systems) and the two Keycloak realms made from it
├── k8s/
│   ├── base/                         API, worker and web UI Deployments, Services, ConfigMaps, HPA, PDBs, the sign-in gateway
│   ├── overlays/local/               kind: images, Secrets, Postgres, Redis, Kafka, topic Job, network rules
│   └── overlays/aws, azure, gcp/     EKS, AKS, GKE: workload identity, External Secrets, load balancer, managed Kafka settings
├── frontend/                         Fraud Operations web UI (Angular 22, Angular Material)
│   ├── src/app/core/                 API client (httpResource), the session, DTO types, error mapping, reason codes
│   ├── src/app/features/             live, score, reviews, model pages (with specs)
│   ├── src/app/shared/               decision pill, score bar, reason chips, page header, formatters
│   ├── e2e/                          browser tests (Playwright)
│   ├── nginx/                        nginx config and security headers
│   └── Dockerfile                    node:22-alpine build, nginx-unprivileged runtime
├── scripts/                          demo.sh, load_check.py
├── docs/                             architecture.png, deployment.png, sign-in.png
├── Dockerfile                        multi-stage, non-root, health check
├── docker-compose.yml
└── Makefile
```

## Built with AI assistance

Every result above was produced by running the code in this repository.

## License

MIT, see [LICENSE](LICENSE).
