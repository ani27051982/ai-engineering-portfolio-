# Order Saga with a Guarded AI Issue Agent

[![nodejs / order-saga-ai](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/nodejs-order-saga-ai.yml/badge.svg?branch=main)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/nodejs-order-saga-ai.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/ani27051982/ai-engineering-portfolio-/badges/nodejs-order-saga-ai.json)](https://github.com/ani27051982/ai-engineering-portfolio-/actions/workflows/nodejs-order-saga-ai.yml)
![Node.js](https://img.shields.io/badge/Node.js-22-5FA04E?logo=nodedotjs&logoColor=white)
![TypeScript](https://img.shields.io/badge/TypeScript-Typed-3178C6?logo=typescript&logoColor=white)
![React](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Event%20Streaming-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Outbox-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Cache-DC382D?logo=redis&logoColor=white)
![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-Tracing-000000?logo=opentelemetry&logoColor=white)
![Vitest](https://img.shields.io/badge/Vitest-Automated%20Testing-6E9F18?logo=vitest&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Manifests-326CE5?logo=kubernetes&logoColor=white)
![Keycloak](https://img.shields.io/badge/Keycloak-Sign--in-4D4D4D?logo=keycloak&logoColor=white)

A reference implementation of an event-driven order workflow in TypeScript with an LLM agent inside it. An orchestrated saga takes each order through inventory, payment and shipping, and compensates in reverse order when the order is cancelled. Postgres is the system of record when `DATABASE_URL` is set: orders, order items, saga state, the transactional outbox, processed message ids, dead letters, the human review queue, agent decisions and idempotency keys live in per-service schemas, created by node-pg-migrate migrations. Every state change and its outgoing event are written in one transaction. A relay publishes the outbox to Kafka with an idempotent producer, keyed by order id; several relay replicas can run at once because each claims its rows with `SELECT ... FOR UPDATE SKIP LOCKED`. Each service consumes in its own consumer group and commits offsets only after its database transaction; failed records go through a per-consumer retry topic with backoff and then to a dead-letter topic, and every payload is checked against a versioned JSON Schema on produce and consume. Redis, when `REDIS_URL` is set, holds `Idempotency-Key` reservations for `POST /orders`, a cache of `GET /orders/:id` that is invalidated when the order changes, and a cache of agent decisions by issue id in front of Postgres; when Redis is down, every path falls back to Postgres. Offline (the default, used by the unit tests, `npm run demo` and a plain `npm start`) the same code runs on SQLite (`node:sqlite`) with a database-backed queue instead of Kafka. Consumers are idempotent by message id everywhere, and a W3C `traceparent` in every message header links one order's OpenTelemetry spans across all services. When a step fails or an order needs attention (payment declined, item out of stock, address rejected, a customer note), the saga hands the issue to an "order issue agent": an LLM that classifies the issue and proposes one action as JSON. Code, not the prompt, decides whether that action may run: a zod schema, per-category action allowlists, refund and substitution limits and a confidence threshold, with everything else routed to a human review queue. It runs offline with a deterministic rule-based stand-in for the model. A React web UI, Order Operations (`frontend/`), shows orders with their saga timelines and compensations, places synthetic orders, and shows the agent's decisions with the guardrail verdict, the review queue, dead letters and the Kafka consumers; see [Web UI](#web-ui). People sign in through Keycloak, a gateway keeps their tokens out of the browser, and the API checks the token and the role on every route and keeps who placed, decided and replayed; see [Sign-in](#sign-in).

## Architecture

![Architecture: sign-in through the gateway and Keycloak, then one order from POST /orders through the outbox, Kafka, the services and the issue agent, with Postgres, Redis and the deployment targets](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    UI["Order Operations UI<br/>React in the browser"] -->|"cookie"| GW["Sign-in gateway<br/>sessions, limits, breaker"]
    CL["A shop's system"] -->|"its own token,<br/>Idempotency-Key"| GW
    GW -->|"pages"| NG["nginx<br/>static files"]
    GW <-->|"sign-in"| KC["Keycloak<br/>accounts and roles"]
    GW -->|"/api with the caller's token:<br/>orders, catalog, decisions,<br/>reviews, dead letters, stats"| API["API process (PROCESS_ROLE=api)<br/>Fastify, token and role check"]
    KC -->|"public keys"| API
    GW -->|"sessions"| RD
    API -->|"SET NX EX saga:idem:key"| RD[("Redis<br/>idempotency keys,<br/>order views, decisions")]
    API --> OS["Orders service<br/>order + saga state + first command<br/>in one Postgres transaction"]
    OS --> OB[("messaging.outbox")]
    OB --> RL["Outbox relay in each worker<br/>FOR UPDATE SKIP LOCKED, schema check,<br/>send (acks=all, idempotent), then mark"]
    RL -->|"key = order id<br/>headers: message-id, type,<br/>schema-version, traceparent"| K[("Kafka topics<br/>*.commands, saga.replies<br/>(database queue offline)")]
    K --> C["Consumer group per service<br/>in the worker processes;<br/>commit after the database tx,<br/>dedupe by message id"]
    C -->|"handler failed"| RT[("consumer.retry topics<br/>attempt, not-before time")]
    RT -->|"retry group, same handler"| C
    C -->|"attempts used up or poison"| DLT[("dead-letters topic<br/>error and origin in headers")]
    DLT --> REC["Dead-letter recorder<br/>messaging.dead_letters"]
    REC -->|"StepDeadLettered"| OB
    C --> INV["Inventory<br/>row locks, reserve / release"]
    C --> PAY["Payments<br/>authorize / void"]
    C --> SHP["Shipping<br/>address check, label"]
    C --> SG["Saga orchestrator<br/>state machine, compensations"]
    C --> AG["Order issue agent"]
    INV & PAY & SHP & AG -->|"replies via their own outbox writes"| OB
    SG -->|"ResolveIssue"| AG
    SG -->|"after commit: INCR order version"| RD
    AG --> LLM["LLM: stand-in, OpenAI or Anthropic<br/>called once per issue"]
    LLM --> GR{"Guardrails in code<br/>schema, allowlist, limits,<br/>confidence"}
    GR -->|"in policy"| DEC["IssueDecided<br/>agent.decisions, then Redis"]
    GR -->|"malformed or out of policy"| HR["Human review queue<br/>GET /reviews"]
    HR -->|"POST /reviews/:id/resolve"| SG
    DEC --> SG
    OS & INV & PAY & SHP & SG & AG & REC --- PG[("Postgres<br/>schemas orders, inventory, payments,<br/>shipping, agent, messaging")]
```

</details>

![Deployment on Kubernetes: load balancer, Keycloak, gateway, UI, API and worker pods, data services and platform on AWS, Azure or Google Cloud. The color key is in the picture](docs/deployment.png)

### Saga states

| State | Meaning | Leaves on |
|-------|---------|-----------|
| `RESERVING_INVENTORY` | waiting for inventory | `InventoryReserved`, `StockShortage` |
| `AUTHORIZING_PAYMENT` | waiting for the card processor | `PaymentAuthorized`, `PaymentDeclined` |
| `CREATING_SHIPMENT` | waiting for shipping | `ShipmentCreated`, `AddressRejected` |
| `RESOLVING_ISSUE` | waiting for the agent's guarded decision | `IssueDecided`, or `ReviewResolved` when the reviewer is faster than a delayed `IssueDecided` |
| `AWAITING_HUMAN` | decision escalated; a review is open | `ReviewResolved` |
| `AWAITING_CUSTOMER` | the agent asked the customer for information (order on hold) | none in this project |
| `COMPENSATING` | undoing completed steps, newest first | `ShipmentCancelled`, `PaymentVoided`, `InventoryReleased` |
| `COMPLETED`, `CANCELLED` | final | a cancelled order goes back to `COMPENSATING` for a late effect (below) |

The four waiting states from `RESERVING_INVENTORY` to `RESOLVING_ISSUE` also leave on `StepDeadLettered`, which starts compensation, but only when it names the command the saga is waiting for: a late notice about a step that already succeeded is logged as `ignored`.

**A cancelled order keeps nothing.** A command can still run after it was dead-lettered and its order cancelled, for example when Kafka redelivers it after a crash. Its reply (`InventoryReserved`, `PaymentAuthorized` or `ShipmentCreated`) then finds the saga in `COMPENSATING` or `CANCELLED`, and the saga undoes that effect too: it releases the stock, voids the authorization or cancels the label (`CancelShipment`). Every service writes its effect and its reply in one transaction, so no effect can stay behind unseen, whatever the order of replays, late replies, redeliveries and crashes. The label does exist for the moment between the two messages.

**A compensation that is dead-lettered is not skipped.** The order stays in `COMPENSATING` with status `on_hold` until the dead `VoidPayment`, `ReleaseInventory` or `CancelShipment` is replayed.


## Design decisions

* **Postgres is the system of record; SQLite keeps the project runnable offline.** Every read and write goes through repository interfaces (`src/store/types.ts`) with two implementations: `PostgresStore` (node-postgres pool, parameterized SQL, per-service schemas) and `SqliteStore` (`node:sqlite`, one connection serialized by an async lock). `DATABASE_URL` picks Postgres; without it nothing changes from the offline behaviour, and the unit tests, `npm run demo` and `npm start` need no server. The 166 offline tests run on SQLite; the Postgres integration tests run the same seven saga scenarios to the same final states on Postgres, and the same cancellation scenarios.
* **Outbox in the same transaction, broker treated as external.** A service handler writes its state change, its outgoing messages and the `processed_messages` row for the incoming message in one database transaction, so either all of it happens or none of it does. The relay publishes first and marks the outbox row second; a crash in between publishes the same message id again, which is the classic at-least-once outbox, and consumers absorb it.
* **Concurrency is decided by the database, not by the process count.** On Postgres the saga row is read `FOR UPDATE` for each message, stock rows are locked in SKU order before a reservation and before a release (so neither can deadlock with another over the same SKUs), and a `CHECK (reserved <= on_hand)` constraint is the last guard against overselling; a test runs 8 concurrent reservations against 3 units and gets exactly 3. The outbox relay and the database queue claim rows with `FOR UPDATE SKIP LOCKED`, so API and worker replicas can be scaled without coordination.
* **Kafka is the transport, not a side channel.** With `MESSAGE_TRANSPORT=kafka` every command and reply of the saga travels over Kafka; there is no other path between the services. The database queue (`MESSAGE_TRANSPORT=queue`, the default; on SQLite or Postgres) stays as the offline transport. Both run the same `Consumer` class, outbox and saga; only receiving, acknowledging and retrying differ. Details in [Kafka design](#kafka-design).
* **Two layers of idempotency, and Redis only in front of them.** Transport: each consumer records the message ids it has handled and skips repeats. Business: `POST /orders` maps an `Idempotency-Key` to the order it created and the request body hash, so a retry returns the same order (200 with `idempotent-replayed: true`) and a different body under the same key is a 409. With Redis, the key is first reserved with `SET NX EX` so concurrent duplicates across API replicas are answered without touching Postgres (409 "still being processed" while the first request runs, then a replay); the unique key in `orders.idempotency_keys` still decides when Redis is down or has lost the key. On top of both, the saga ignores replies that do not match its current state and logs them as `ignored`; only a late effect on a cancelled order is acted on, by undoing it.
* **Caches that cannot serve stale data after a change.** The order view is cached under a version number that the saga increments in Redis after each committed change, instead of deleting a key: a reader that loaded the old row just before the write stores it under the old version, which nobody asks for again. Agent decisions are written to Redis only after the Postgres commit, so Redis never holds a decision Postgres does not.
* **Retries with a dead end.** On Kafka, a failed record goes to the consumer's retry topic and then to the dead-letter topic (see [Kafka design](#kafka-design)). On the database queue, `receive` leases a message for the visibility timeout; a crashed consumer's message reappears when the lease runs out. A failed handler is retried after `base * 2^(attempt-1)` milliseconds, half fixed and half random (equal jitter), capped. After the last attempt the message moves to the dead letters, and if it was a saga command the same transaction tells the saga (`StepDeadLettered`) so the order compensates instead of waiting forever. The exception is a command that itself undoes a step: the order then waits, on hold, for its replay. A database that cannot be reached is not a failed attempt (see [When the database is down](#when-the-database-is-down)).
* **Compensation in reverse.** The saga keeps a stack of completed steps. Cancelling pops it: void the payment authorization, then release the inventory reservation, each waiting for its reply before the next. A shipment is the last step, so it is undone only when its label turns up late.
* **The agent proposes, code decides.** The model returns `{category, action, rationale, confidence, customer_message, substitute_sku?}`. The guardrails reject anything that fails the zod schema, a category that does not fit the trigger, an action outside the category's allowlist, a second payment retry, a refund above `AGENT_REFUND_LIMIT_CENTS`, a substitution that was not offered, is out of stock or costs the shop more than `AGENT_SUBSTITUTION_LIMIT_CENTS`, and any decision with confidence below `AGENT_CONFIDENCE_THRESHOLD`. Every rejection becomes `escalate_to_human` with a fixed, safe customer message and a review in the queue; the model's proposal is kept for the reviewer.
* **One model call per issue, auditable and replay-safe.** Issue ids are derived from saga state (`<order>-issue-<n>`). The raw model output is stored by issue id right after the call, and the guarded decision is stored by issue id and emitted through the outbox. A repeated `ResolveIssue` returns the stored decision (from Redis when it has it, else from Postgres, which then refills Redis); a crash between the call and the commit reuses the stored output.
* **Human decisions go through the same path.** A reviewer may pick only an action that the category allows (escalation excluded, and `ship_partial` only when something is available to ship), and a substitution must name an offered SKU. The resolution is written with an outbox event in one transaction and reaches the saga like any other reply.
* **Explicit trace propagation.** There is no global context manager: each span gets its parent context passed in, and a consumer rebuilds its parent from the message's `traceparent`. The HTTP request, every relay publish, every consumer, the agent decision and the LLM call of one order form a single trace (asserted by a test with the in-memory exporter). A reviewer's `POST /reviews/:id/resolve` starts its own trace.
* **Separate processes and schemas, one codebase.** `PROCESS_ROLE=api` serves HTTP only, `PROCESS_ROLE=worker` runs the outbox relay and every consumer behind a probe-only server, and `all` (the default) does both in one process. Each service touches only its own schema (`orders`, `inventory`, `payments`, `shipping`, `agent`; `messaging` holds the outbox, dedupe, dead letters and queue) and they communicate only through messages, so a service could move to its own database without changing the message flow.
* **Deterministic simulators.** The card processor, address validator and carrier are rule-based so every path can be reproduced: payment tokens choose the outcome, postal code `00000` makes the carrier label service fail on every attempt.

## Data stores

### Postgres: what it holds and why

Postgres holds everything that must survive a restart and be shared between replicas. The first migration, `migrations/001_initial-schema.sql`, creates six schemas, and `002_who-did-it.sql` adds who placed, decided and replayed; `node-pg-migrate` records them in `public.pgmigrations` and takes an advisory lock, so replicas that start together wait for one another. The app runs it on start unless `DB_MIGRATE=false`; Compose and Kubernetes run it once as a separate step (`npm run migrate` does the same by hand).

| Schema | Tables | Notes |
|--------|--------|-------|
| `orders` | `orders`, `order_items`, `idempotency_keys`, `saga_instances`, `saga_log` | status and saga state are `CHECK` lists; `idempotency_keys` stores the key, a 64-character request hash and the order id |
| `inventory` | `stock`, `reservations` | `CHECK (reserved <= on_hand)`; reservations keyed by (order, SKU), so the lines of an order that share a SKU are reserved as one sum |
| `payments` | `authorizations`, `attempts` | one attempt row per (order, attempt number) |
| `shipping` | `shipments` | one shipment per order (`UNIQUE`); a cancelled label is deleted, the saga log keeps its number |
| `agent` | `model_calls`, `decisions`, `reviews` | raw model output and the guarded decision as `jsonb`, keyed by issue id; one review per decision |
| `messaging` | `outbox`, `processed_messages`, `dead_letters`, `queue_messages` | `outbox.message_id` is a `uuid UNIQUE`; `processed_messages` has the primary key (consumer, message id), which is the dedupe |

Times are `timestamptz`, money is integer cents, addresses and payloads are `jsonb`, ids that grow are identity columns. Indexes follow the queries: partial indexes on the rows that are still open (`outbox_unpublished ... WHERE published_at IS NULL`, `reviews_open ... WHERE status = 'open'`, `dead_letters_not_replayed`, `orders_open_by_status`, `saga_instances_active`), `saga_log (order_id, id)` for the timeline, `queue_messages (topic, available_at, delivery_id)` for the database queue, `orders (customer_id, created_at DESC)` and an expression index on `decision ->> 'outcome'` for review reports. The pool size is `PG_POOL_MAX` (10).

Rows after the 8-order demo on Postgres, Redis and the local Kafka broker (`npm run demo -- --reset` with all three variables set, a local run):

| Table | Rows |
|-------|------|
| `orders.orders` | 8 (5 completed, 2 cancelled, 1 on hold) |
| `messaging.outbox` | 75, all published |
| `messaging.processed_messages` | 75 |
| `orders.saga_log` | 75 |
| `agent.model_calls`, `agent.decisions` | 7, 7 |
| `agent.reviews` | 1 |
| `payments.authorizations` | 7 |
| `shipping.shipments` | 5 |
| `messaging.dead_letters` | 1 (the carrier outage) |
| `messaging.queue_messages` | 0 (Kafka carried the messages) |

### Redis: what it holds and why

Redis is optional and never the only copy of anything. Keys carry `REDIS_KEY_PREFIX` (`saga:`):

| Key | Value | TTL | Why Redis |
|-----|-------|-----|-----------|
| `saga:idem:<Idempotency-Key>` | `{"state":"pending",requestHash}` from `SET NX EX`, then `{"state":"done",requestHash,orderId,traceId}` | 30 s while pending (`IDEMPOTENCY_LOCK_SECONDS`), 24 h when done (`IDEMPOTENCY_TTL_SECONDS`) | one atomic command decides the winner among concurrent duplicates on any API replica, and replays are answered without a Postgres transaction |
| `saga:order:<id>:v` | version counter, `INCR` after each committed saga change | 24 h | lets cached views of older versions expire unread |
| `saga:order:<id>:view:<v>` | the `GET /orders/:id` body for that version | 30 s (`ORDER_CACHE_TTL_SECONDS`) | order views are read often while a client polls and change only a few times per order |
| `saga:decision:<issueId>` | the guarded agent decision | 24 h (`DECISION_CACHE_TTL_SECONDS`) | a redelivered or replayed `ResolveIssue` is answered without a Postgres read or a model call |

After the full-stack demo above, Redis DB 7 held 23 keys under the prefix: 8 `idem:demo-<n>`, 8 `order:<id>:v` and 7 `decision:<issue>`; the 30-second views had already expired. `saga:idem:demo-1` read `{"state":"done","requestHash":"60f11a1f...","orderId":"ord-58140afd","traceId":"632e0814..."}` with a TTL of 86064 seconds.

**When Redis is down**: the client is created with no offline queue, one retry and a 500 ms command timeout (`REDIS_COMMAND_TIMEOUT_MS`), so a dead Redis costs a request milliseconds. Every operation then falls back: idempotency is decided by the unique key in Postgres, views and decisions are read from Postgres, invalidations are skipped (so a view cached just before the outage can be served for up to its 30-second TTL once Redis is back), and one log line per 10 seconds says so. `/health` stays 200 with `"redis":"down"` because Redis is not needed for correctness. `tests/redis.integration.test.ts` checks this against a closed port: orders are created, replayed, completed and read, and `/health` reports `"redis":"down"`.

## Kafka design

Kafka is the production transport (`MESSAGE_TRANSPORT=kafka`, set by `docker-compose.yml` and the Kubernetes ConfigMap). The offline default is the database queue, so the unit tests and `npm run demo` need no broker. The client is kafkajs 2.2.4, imported lazily: the queue path never loads it.

**Run here against a live broker.** The Kafka integration tests (`tests/kafka.integration.test.ts`, 5 tests) and the end-to-end test (`tests/e2e.integration.test.ts`, Postgres, Redis and Kafka together) pass against a local Apache Kafka 3.9.0 broker on `localhost:9092` (single node, KRaft). Each run uses its own topic and consumer group prefix (`it-order-saga-<run id>-...`) and deletes its topics and groups when it finishes. The 8-order demo also ran against that broker (results in [The demo](#the-demo)). Before that, the Kafka code was tested only with the in-memory fake client (`InMemoryKafka`) and a fake kafkajs object, which the offline tests still use.

### Topics, keys and consumer groups

Every topic has 3 partitions (`KAFKA_PARTITIONS`) and every record's key is the order id, so all messages for one order land on one partition, in the order the outbox wrote them. Group ids carry the prefix `order-saga.` (`KAFKA_GROUP_PREFIX`); topic names take an optional `KAFKA_TOPIC_PREFIX`.

| Topic | Message types | Consumer group |
|-------|---------------|----------------|
| `inventory.commands` | `ReserveInventory`, `ReleaseInventory` | `order-saga.inventory` |
| `payments.commands` | `AuthorizePayment`, `VoidPayment` | `order-saga.payments` |
| `shipping.commands` | `CreateShipment`, `CancelShipment` | `order-saga.shipping` |
| `agent.commands` | `ResolveIssue` | `order-saga.issue-agent` |
| `saga.replies` | `InventoryReserved`, `StockShortage`, `InventoryReleased`, `PaymentAuthorized`, `PaymentDeclined`, `PaymentVoided`, `ShipmentCreated`, `ShipmentCancelled`, `AddressRejected`, `IssueDecided`, `ReviewResolved`, `StepDeadLettered` | `order-saga.saga` |
| `<consumer>.retry` (5 topics: `inventory`, `payments`, `shipping`, `issue-agent`, `saga`) | failed records of that consumer | `order-saga.<consumer>.retry` |
| `dead-letters` (`KAFKA_DEAD_LETTER_TOPIC`) | records out of attempts, and poison records | `order-saga.dead-letter-recorder` |

The producer uses kafkajs' Java-compatible partitioner (murmur2), so a key maps to the same partition as with Java or librdkafka clients. Topics are created by the worker's admin client when missing (`KAFKA_CREATE_TOPICS=true`, the default) or by the `kafka-init` step in Compose; broker-side auto-creation is off so a misspelled topic fails instead of appearing.

### Ordering

Within one order, commands to a service and replies to the saga are read in the order they were written, because they share a key and therefore a partition, and each consumer handles one record at a time per partition. The saga does not depend on ordering for correctness anyway: it sends one command per step and waits for its reply, and it ignores replies that do not match its state. Across orders there is no ordering. One worker handles one record at a time per consumer group (`partitionsConsumedConcurrently: 1`), so a slow model call holds up the other issues of that worker; parallelism comes from more worker replicas, up to one per partition.

A record that goes through a retry topic leaves its partition: later records of the same order on the main topic are not held back while it waits. For this saga that is safe: it never has two commands for the same service in flight for one order, and the one reply that can be overtaken by a message from another sender, `IssueDecided` by the `ReviewResolved` of a fast reviewer, may arrive second. A design where it mattered would need blocking retries in the partition instead.

### Producer: idempotent, acks=all, mark after ack

The outbox relay reads unpublished rows in order, checks each payload against its JSON Schema, sends the batch with `acks: -1` (all in-sync replicas) through a producer created with `idempotent: true` and `maxInFlightRequests: 1`, and marks the rows published only after the send resolves. On Postgres the relay reads its batch with `SELECT ... FOR UPDATE SKIP LOCKED` inside a transaction that stays open until the rows are marked, so several worker replicas can relay at once: each locks a different batch, and rows another relay holds are skipped instead of waited on. `tests/postgres.integration.test.ts` runs three relays side by side over 24 rows and checks that every row was published exactly once. Two relays could reorder two rows of the same order only if both were unpublished at the same moment; the saga makes that rare by waiting for each reply before it sends the next command, and it ignores a reply that does not match its state (see [Ordering](#ordering)). The idempotent producer stops broker-side duplicates and reordering when the client retries a send whose acknowledgement was lost. It does not cover a crash between the ack and marking the rows: the next relay pass sends the same message ids again, and consumers drop them (below). kafkajs logs a warning that a bounded producer retry count can weaken its exactly-once guarantee; `KAFKA_PRODUCER_RETRIES` (default 5) is bounded on purpose so a broker outage reaches the relay, which keeps the rows and retries with backoff.

Headers on every record:

| Header | Content |
|--------|---------|
| `message-id` | outbox message id (UUID), the dedupe key |
| `message-type` | for example `ReserveInventory` |
| `schema-version` | `1` today |
| `traceparent` | W3C trace context of the publish span |
| `order-id`, `causation-id` | correlation |
| `content-type` | `application/json` |

### Consumers: commit after the database transaction

Each consumer group runs with `autoCommit: false`. For each record the consumer opens a span from the `traceparent` header, validates the payload, and runs the handler. The handler's state change, its outgoing outbox rows and the `processed_messages` row for the message id are one database transaction (Postgres, or SQLite offline). Only after that transaction commits does the consumer call `commitOffsets` with the next offset. If the process dies before the commit, Kafka redelivers the record to the group, the consumer finds the message id in `processed_messages` and skips it. So delivery is at least once, and the effect on each service's state is once per message id: effectively once, without Kafka transactions. Kafka transactions would not help here because the state lives in the database, not in Kafka; the outbox plus the dedupe table is what makes the write and the "already handled" mark atomic. The one external side effect, the model call in the issue agent, is cached by issue id for the same reason.

### Retries and dead letters

When a handler fails, the consumer writes the record to its own retry topic with `x-attempt`, `x-retry-at` (now plus backoff: after the n-th failed delivery, `BROKER_BACKOFF_BASE_MS * 2^(n-1)` capped at `BROKER_BACKOFF_MAX_MS`, half fixed and half random), `x-last-error` and the original topic, partition and offset, and then commits the original offset. The retry group waits until `x-retry-at` (heartbeats keep the group alive) and runs the same handler with the same dedupe. After `BROKER_MAX_ATTEMPTS` deliveries the record goes to `dead-letters` with these headers added:

`x-error`, `x-attempts`, `x-original-topic`, `x-original-partition`, `x-original-offset`, `x-consumer-group`, `x-dead-lettered-at`, `x-poison`

The offset is committed only after the retry or dead-letter record is acknowledged by the broker; if that send fails, nothing is committed and the original record is delivered again. The dead-letter recorder group stores each dead letter in the `dead_letters` table and, when it was a saga command, writes `StepDeadLettered` to the outbox in the same transaction, so the saga compensates instead of waiting (a dead compensation command puts the order on hold instead). It deduplicates by the dead-letter record's own topic, partition and offset. `GET /dead-letters` lists them, without payment tokens, addresses and free text, and `POST /dead-letters/:id/replay` produces the record again, once: the same key, message id, schema version and value (also one that was not JSON), without the retry and dead-letter headers. A command is replayed only while its order still waits for it; otherwise the answer is a 409, because running it would charge, reserve or ship for an order that has moved on. After a carrier outage the cancelled order is therefore placed again, not replayed.

Poison records skip the retries: a record with no `message-id`, a value that is not JSON, an unknown message type, an unsupported schema version or a payload that fails its schema goes straight to `dead-letters` with `x-poison: true`. The relay applies the same check before producing; a row that fails it is sent to `dead-letters` with `x-error` "rejected on produce: ..." instead of to its topic.

### Schemas and evolution

The zod schemas in `src/messaging/schemas.ts` are the source of truth. `npm run schemas` writes one JSON Schema per message type and version to `schemas/` (19 files, for example `schemas/ReserveInventory.v1.json`, each with `$id`, `x-topic` and `x-schema-version`). The version travels in the `schema-version` header. Objects are open (unknown fields are kept), so adding an optional field is a compatible change that stays version 1 and old consumers ignore it. A breaking change gets a new version: add a `v2` schema, deploy consumers that accept both, then switch producers. A consumer that sees a version or a message type it does not know dead-letters the record as poison instead of guessing. `CancelShipment` and `ShipmentCancelled` are types that workers from before them do not know, and a rolling update runs old and new workers side by side: stop the old workers before the new ones start (`kubectl scale deployment/order-saga-worker --replicas=0`, then apply), or replay such dead letters once every worker is new; until then their orders stay in `COMPENSATING`.

### Metrics and lag

`GET /messaging/stats` returns per consumer `processed`, `duplicates`, `retried`, `deadLettered` and `poison`, the relay's `pending`, `published`, `sendErrors` and `rejectedOnProduce`, the dead-letter recorder's counts (all of them counters of the process that answers, so an API process, which runs neither relay nor consumers, returns an empty `consumers` list and only `pending`), and for each of the 11 consumer groups the lag per partition (high watermark minus committed offset, read with the admin client). `GET /health` adds `transport` and `queueDepth`, which on Kafka is the total lag (null when the broker cannot be reached). Every publish and consume is also a span in the order's trace.

### When the broker is down

The HTTP API keeps accepting orders: they are written to the database with their outbox rows, and the relay retries with backoff and counts `sendErrors`. Consumers reconnect in the background, and `start()` does not wait for the broker. In a local run on the SQLite store with `KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:1` (a closed port, no broker), the server started listening immediately, `POST /orders` returned 201 with status `processing`, `/health` returned `"transport":"kafka"`, `"queueDepth":null` and `"outboxPending":1`, and each of the 11 consumer groups logged a "connect ECONNREFUSED 127.0.0.1:1; retrying" line. When the broker comes back, the outbox drains in order and consumers resume from their committed offsets.

### When the database is down

A failure to reach the database says nothing about the message in hand, so it uses up none of its attempts. Both stores report it as `StoreUnavailable` (refused, reset or timed-out connections, a statement that got no answer for 10 seconds, a server that is stopping, starting, full or read-only after a failover, a SQLite file locked by another process). On Kafka the consumer keeps the record, uncommitted, and tries it again with the usual backoff (at most `BROKER_BACKOFF_MAX_MS` apart) while it heartbeats to its group. On the database queue the message is handed back with its attempt as soon as the database answers, and the worker loop backs off meanwhile. A database host that is lost closes nothing, so only that 10-second limit ends the statements in hand; their connections are closed and the next try opens new ones. A shutdown does not wait for the database to come back: the record stays uncommitted and the next start gets it. In a local run with an API and a worker process on Kafka, 30 orders were posted, Postgres was stopped at once with `pg_ctl -m immediate` and started again 4 seconds later: all 30 orders completed, with no dead letter; with Postgres stopped again, the worker exited 3.9 seconds after SIGTERM. In another local run the connections of a worker went silent instead of being closed (a TCP proxy in front of Postgres): it exited 10.1 seconds after SIGTERM.

On shutdown (SIGINT or SIGTERM) the server closes HTTP, stops the relay loop, lets every consumer finish and commit the record in hand, runs a last relay pass (up to 10 seconds, rows that do not make it stay in the outbox), and disconnects the producer and the admin client (for the latter it waits at most 2 seconds, because it may still be trying to reach a broker that is down).

### Message on the wire

The first record on `inventory.commands` from an earlier local run of `npm run demo -- --kafka-memory` (the demo on the in-memory fake, with 3 partitions per topic; the record format has not changed since):

```json
{
  "topic": "inventory.commands",
  "partition": 0,
  "offset": "0",
  "key": "ord-5cf8244b",
  "value": {"orderId": "ord-5cf8244b", "lines": [{"sku": "JACKET-M", "quantity": 1, "unitPriceCents": 12900}]},
  "headers": {
    "message-id": "8c0566da-79dc-4c55-a8ae-50822ff21378",
    "message-type": "ReserveInventory",
    "schema-version": "1",
    "content-type": "application/json",
    "traceparent": "00-8e5702aa74a8d454759e2b1e2638564e-3b34ca67018003d6-01",
    "order-id": "ord-5cf8244b"
  },
  "timestamp": "1797393776958"
}
```

The headers of the dead letter from the same run (order 8, carrier outage, 4 attempts in the demo):

```json
{
  "message-id": "25a128c3-09cb-451c-a460-24356f6997cf",
  "message-type": "CreateShipment",
  "schema-version": "1",
  "content-type": "application/json",
  "traceparent": "00-28b9a6d3d8bedf7d5c61895801faff0a-222a06a9548cad9d-01",
  "order-id": "ord-13c0cc86",
  "causation-id": "492a9730-de86-4c4b-8d97-dc9e3785064c",
  "x-original-topic": "shipping.commands",
  "x-original-partition": "0",
  "x-original-offset": "1",
  "x-error": "carrier label service unavailable",
  "x-attempts": "4",
  "x-consumer-group": "order-saga.shipping.retry",
  "x-dead-lettered-at": "1797393777394",
  "x-poison": "false"
}
```

The rest of that run's output: the same final states as the queue demo (COMPLETED 5, CANCELLED 2, AWAITING_CUSTOMER 1), and

```
relay: published 75, send errors 0; dead-letter recorder: recorded 1; consumer lag after drain: 0
records per topic: agent.commands 7, dead-letters 1, inventory.commands 13, inventory.retry 0, issue-agent.retry 0, payments.commands 10, payments.retry 0, saga.replies 38, saga.retry 0, shipping.commands 7, shipping.retry 3
```

### Running it on Kafka

```bash
# the integration tests against a local broker (each run creates and then deletes its own topics)
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:kafka

# the demo against a real broker, with Postgres and Redis (empties the app's tables and Redis keys first)
DATABASE_URL=postgresql://user:pass@localhost:5432/order_saga REDIS_URL=redis://localhost:6379/7 \
MESSAGE_TRANSPORT=kafka KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run demo -- --reset

# the server
npm run build && MESSAGE_TRANSPORT=kafka KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm start

# the demo on the in-memory fake, no broker needed
npm run demo -- --kafka-memory
```

On a real broker the demo uses a fresh topic and group prefix per run (`demo-<id>.`) and deletes that run's topics and groups at the end. The test and demo commands above were run here against the local broker, and the server was run against it as one API process and two workers (see [API and worker processes](#api-and-worker-processes)); `docker compose up` was not run (no Docker daemon).

## Quick start

Requires Node.js 22.16 or later (`node:sqlite` is built in; Node prints an experimental warning for it when the SQLite store is used).

```bash
npm ci
npm test              # 195 tests offline; 67 more need Postgres, Redis or Kafka and are skipped
npm run demo          # 8 synthetic orders on SQLite and the database queue, prints each order's timeline
npm run demo -- --kafka-memory   # the same demo on the Kafka transport with the in-memory fake client
npm run build && npm start     # HTTP API on http://localhost:3000, for this computer only and without sign-in; data in data/orders.db

# with the real stores (a local run of each of these is shown below)
export DATABASE_URL=postgresql://user:pass@localhost:5432/order_saga REDIS_URL=redis://localhost:6379/7
npm run migrate                # node-pg-migrate up (the app also migrates on start unless DB_MIGRATE=false)
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:integration   # 67 tests against all three

# everything, with sign-in: open http://localhost:8080 and sign in as olga with the password order-saga-local
docker compose up --build

# the web UI against the API on :3000 (a second terminal)
cd frontend && npm ci && npm run dev    # http://localhost:5173
```

`npm run dev` starts the server from source with tsx. No API key is needed: without one the issue agent uses the rule-based stand-in. With `DATABASE_URL` set the API starts only with sign-in, so that it can't run open on real orders by mistake.

### The demo

`npm run demo` places eight orders through the HTTP API in process, runs the workers until the queue is empty (on Kafka: until the outbox is empty and every consumer group's lag is 0), lets a reviewer approve the one held decision, and prints each timeline (`>` sent by the saga, `<` received). The demo uses 4 delivery attempts instead of 5 to keep it short. Excerpts from a local run on the synthetic catalog, SQLite in memory:

```
Agent: stub (rule-based stand-in (not a model))
Transport: database queue (sqlite)
Store: SQLite in memory, cache: none

== 2. Payment declined, processor down ==
order ord-e9c62c1c  status cancelled  saga CANCELLED  total $149.00
  > ReserveInventory   1 x BAG-20F
  < InventoryReserved
  > AuthorizePayment   attempt 1, $149.00
  < PaymentDeclined    processor_unavailable
  > ResolveIssue       payment_declined
  < IssueDecided       retry_payment (accepted, confidence 0.86)
  > AuthorizePayment   attempt 2, $149.00
  < PaymentDeclined    processor_unavailable
  > ResolveIssue       payment_declined
  < IssueDecided       cancel_and_refund (accepted, confidence 0.8)
  > ReleaseInventory
  < InventoryReleased
  customer message draft: "We could not process the payment for order ord-e9c62c1c, so we have cancelled it. You have not been charged."
  cancel reason: cancelled by agent: cancel_and_refund

== 7. Substitution over the value limit (human review) ==
order ord-91280631  status completed  saga COMPLETED  total $219.00
  > ReserveInventory   1 x PACK-45
  < StockShortage      PACK-45 requested 1, available 0
  > ResolveIssue       stock_shortage
  < IssueDecided       escalate_to_human (escalated, proposed substitute_item, substitution_over_limit, confidence 0.8)
  < ReviewResolved     substitute_item by ops-sam
  > ReserveInventory   1 x PACK-55
  < InventoryReserved
  > AuthorizePayment   attempt 1, $219.00
  < PaymentAuthorized
  > CreateShipment
  < ShipmentCreated    tracking LTS097245EECE

== 8. Carrier outage (dead letter) ==
order ord-26942622  status cancelled  saga CANCELLED  total $189.00
  > ReserveInventory   1 x TENT-2P
  < InventoryReserved
  > AuthorizePayment   attempt 1, $189.00
  < PaymentAuthorized
  > CreateShipment
  < StepDeadLettered   CreateShipment: carrier label service unavailable
  > VoidPayment
  < PaymentVoided
  > ReleaseInventory
  < InventoryReleased
  cancel reason: step failed: CreateShipment was dead-lettered

== Summary ==
idempotent replay of demo-1: HTTP 200, same order: true
final states: COMPLETED 5, CANCELLED 2, AWAITING_CUSTOMER 1
reviews opened: 1 (substitution_over_limit), resolved by a reviewer: 1
agent model calls: 7, decisions: 7
dead letters: CreateShipment after 4 attempts
duplicate deliveries skipped: 0, failed deliveries retried or dead-lettered: 4
spans recorded: 177; spans in each order's trace: 13, 29, 23, 23, 19, 19, 11, 23
time to drain (includes retry backoff waits): 647 ms

== Messaging ==
inventory    processed 13, duplicates 0, retried 0, dead-lettered 0, poison 0
payments     processed 10, duplicates 0, retried 0, dead-lettered 0, poison 0
shipping     processed 6, duplicates 0, retried 3, dead-lettered 1, poison 0
issue-agent  processed 7, duplicates 0, retried 0, dead-lettered 0, poison 0
saga         processed 38, duplicates 0, retried 0, dead-lettered 0, poison 0
```

The other orders: the happy path completes; partial stock (3 stoves ordered, 2 in stock) is accepted as `ship_partial` and the total drops from $147.00 to $98.00; an out-of-stock headlamp is replaced with an approved substitute at the original price; an invalid postal code after payment puts the order on hold with `request_customer_info`; a delivery-instruction note is classified as `delivery_instruction` and the saga proceeds. Order 7's trace has fewer spans because the reviewer's request starts its own trace.

The same demo with the other stores and transports, each a local run on this machine (the summary lines that differ from the run above; final states, reviews, agent calls and decisions, the dead letter and the per-consumer counters were identical in all four):

| Run | Store, cache, transport | Spans | Time to drain | Other output |
|-----|-------------------------|-------|---------------|--------------|
| `npm run demo` | SQLite in memory, none, database queue | 177 | 647 ms | |
| `npm run demo -- --kafka-memory` | SQLite in memory, none, Kafka on `InMemoryKafka` | 179 | 788 ms | relay published 75, consumer lag after drain 0 |
| `DATABASE_URL=... REDIS_URL=... npm run demo -- --reset` | Postgres 16, Redis 7, database queue on Postgres | 177 | 930 ms | `redis: order views 0 hits / 8 misses, decisions 0 hits / 7 misses, idempotency keys 1 hits / 8 reserved` |
| the same plus `MESSAGE_TRANSPORT=kafka KAFKA_BOOTSTRAP_SERVERS=localhost:9092` | Postgres 16, Redis 7, Kafka 3.9.0 broker | 179 | 5011 ms | relay published 75, send errors 0, lag after drain 0; `deleted this run's 11 topics and 11 consumer groups` |

On both Kafka runs the carrier-outage order's trace has 25 spans instead of 23. The single idempotency hit in the Redis runs is the demo's replay of `demo-1`; the order views and decisions miss because each is read once.

### Fault injection

`npx tsx scripts/demo.ts --chaos` enqueues 25 percent of messages twice and fails 25 percent of handler runs before they start (seeded). The final states are the same as without faults. From one local run (the counts vary between runs because retries wait on the real clock):

```
final states: COMPLETED 5, CANCELLED 2, AWAITING_CUSTOMER 1
agent model calls: 7, decisions: 7
dead letters: CreateShipment after 4 attempts, CreateShipment after 4 attempts
duplicate deliveries skipped: 25, failed deliveries retried or dead-lettered: 33
```

The second dead letter is the duplicated copy of the same failing command: dead letters are recorded per delivery, and the saga ignores the second `StepDeadLettered` because the order is no longer in a waiting state.

`--chaos` also works with `--kafka-memory`. Three local runs in a row all ended in the same final states as above, with one dead letter each and 17, 22 and 21 duplicates skipped. In an earlier series of four runs, one ended differently: a `StockShortage` reply to the saga failed its injected faults on all 4 attempts and was dead-lettered, and that order stayed in `RESERVING_INVENTORY`. A dead-lettered saga reply has no automatic follow-up (only dead-lettered commands notify the saga); it shows in `GET /dead-letters` and is put back with `POST /dead-letters/:id/replay`. With 25 percent of handler runs failing and 4 attempts, about 1 delivery in 256 is dead-lettered, so this is expected now and then under the injected faults.

### Place an order over HTTP

With the server running without sign-in (`npm start`, SQLite and the database queue), from the project directory. [Sign-in](#sign-in) shows the same as a shop's system. `examples/` holds the request bodies. Outputs from a local run:

```bash
curl -s localhost:3000/health
# {"status":"ok","transport":"queue","database":"sqlite","redis":"off","agent":{"provider":"stub","model":"rule-based stand-in (not a model)"},"queueDepth":0,"outboxPending":0,"deadLetters":0,"openReviews":0}

curl -s -X POST localhost:3000/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: qs-1' -d @examples/partial-stock.json
# {"orderId":"ord-80566b94","status":"processing","traceId":"2b19f0d5178a78a8e0b8e7b89e6044d2"}

# same key, same body: the same order, not a new one (by now the saga has finished it)
curl -s -i -X POST localhost:3000/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: qs-1' -d @examples/partial-stock.json
# HTTP/1.1 200 OK
# idempotent-replayed: true
# {"orderId":"ord-80566b94","status":"completed","traceId":"2b19f0d5178a78a8e0b8e7b89e6044d2"}

# same key, different body
curl -s -X POST localhost:3000/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: qs-1' -d @examples/happy-path.json
# {"error":"Idempotency-Key was already used with a different request body","orderId":"ord-80566b94"}   (HTTP 409)

curl -s localhost:3000/orders/ord-80566b94
```

Excerpt of the order view from that run: status, saga state, and the agent decision from the timeline. The timeline has ten entries, from `ReserveInventory` to `ShipmentCreated`.

```json
{
  "id": "ord-80566b94",
  "status": "completed",
  "totalCents": 9800,
  "lines": [{"sku": "STOVE-MINI", "quantity": 2, "unitPriceCents": 4900}],
  "traceId": "2b19f0d5178a78a8e0b8e7b89e6044d2",
  "saga": {"state": "COMPLETED", "completedSteps": ["inventory", "payment"], "pendingIssueId": null,
           "paymentAttempts": 1, "paymentRetries": 0, "trackingNumber": "LTS4559041286", "cancelReason": null},
  "timeline": [
    {
      "at": "2026-12-16T04:47:35.884Z",
      "direction": "in",
      "type": "IssueDecided",
      "state": "RESOLVING_ISSUE",
      "detail": {
        "issueId": "ord-80566b94-issue-1",
        "category": "stock_shortage",
        "proposedAction": "ship_partial",
        "action": "ship_partial",
        "outcome": "accepted",
        "reasons": [],
        "confidence": 0.78,
        "rationale": "Part of the order is available; ship it and refund the rest.",
        "customerMessage": "Part of order ord-80566b94 is out of stock. We are shipping what we have and will not charge you for the missing items.",
        "provider": "stub",
        "refundCents": 4900
      }
    }
  ]
}
```

With Redis configured, a second `Idempotency-Key` request that arrives while the first is still being written gets `409 {"error":"a request with this Idempotency-Key is still being processed; retry shortly"}`, and `GET /orders/:id` is served from Redis until the saga changes the order.

### Human review queue

A card flagged as suspected fraud is escalated by the agent itself; the reviewer may choose only from the category's allowlist.

```bash
curl -s -X POST localhost:3000/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: qs-2' -d @examples/suspected-fraud.json
curl -s localhost:3000/reviews
# {"reviews":[{"id":"rev-ecf7618b","issueId":"ord-5ee3c478-issue-1","orderId":"ord-5ee3c478","trigger":"payment_declined",
#   "category":"payment_declined","proposedAction":"escalate_to_human","reasons":["agent_escalated"],
#   "allowedActions":["retry_payment","request_customer_info","cancel_and_refund"],"status":"open",...}]}

curl -s -X POST localhost:3000/reviews/rev-ecf7618b/resolve -H 'Content-Type: application/json' \
  -d '{"action": "ship_partial", "reviewer": "ops-sam"}'
# {"error":"action must be one of: retry_payment, request_customer_info, cancel_and_refund"}   (HTTP 400)

curl -s -X POST localhost:3000/reviews/rev-ecf7618b/resolve -H 'Content-Type: application/json' \
  -d '{"action": "cancel_and_refund", "reviewer": "ops-sam", "note": "card flagged by issuer"}'
```

The order then ends `CANCELLED` with `cancelReason` "cancelled by reviewer ops-sam: cancel_and_refund", and its timeline reads `ReserveInventory InventoryReserved AuthorizePayment PaymentDeclined ResolveIssue IssueDecided ReviewResolved ReleaseInventory InventoryReleased` (no payment to void, because it was declined).

### Dead letters

```bash
curl -s -X POST localhost:3000/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: qs-3' -d @examples/carrier-outage.json
curl -s localhost:3000/dead-letters
# {"deadLetters":[{"id":1,"messageId":"ef63eefb-...","topic":"shipping.commands","type":"CreateShipment",
#   "payload":{"orderId":"ord-e98f09ea","address":{"name":"[hidden]","street":"[hidden]","city":"[hidden]","postalCode":"[hidden]","country":"[hidden]"},...},
#   "attempts":5,"lastError":"carrier label service unavailable","deadAt":1798366146497,"replayedAt":null}]}

curl -s -X POST localhost:3000/dead-letters/1/replay
# {"error":"not replayed: order ord-e98f09ea no longer waits for CreateShipment (its saga is CANCELLED)"}   (HTTP 409)
```

After five failed deliveries the order is `CANCELLED` ("step failed: CreateShipment was dead-lettered") with the payment voided before the inventory is released. A command goes back on its topic only while its order waits for it, which for a cancelled order is never: replaying this one would ship a parcel nobody pays for. What can be replayed is a compensation (`VoidPayment`, `ReleaseInventory`, `CancelShipment`) of an order that is on hold, and a reply to the saga that was dead-lettered.

`GET /messaging/stats` after those three orders, from the same run; the shipping consumer failed four times on the outage order and dead-lettered it on the fifth:

```
{"transport":"queue","consumers":[
  {"name":"inventory","topic":"inventory.commands","processed":6,"duplicates":0,"retried":0,"deadLettered":0,"poison":0},
  {"name":"payments","topic":"payments.commands","processed":4,"duplicates":0,"retried":0,"deadLettered":0,"poison":0},
  {"name":"shipping","topic":"shipping.commands","processed":1,"duplicates":0,"retried":4,"deadLettered":1,"poison":0},
  {"name":"issue-agent","topic":"agent.commands","processed":2,"duplicates":0,"retried":0,"deadLettered":0,"poison":0},
  {"name":"saga","topic":"saga.replies","processed":15,"duplicates":0,"retried":0,"deadLettered":0,"poison":0}],
 "relay":{"pending":0},
 "lag":[{"group":"inventory","topic":"inventory.commands","lag":0,"partitions":[]}, ...]}
```

An earlier run of the carrier-outage order alone on the Kafka transport with the in-memory fake (a short script around the test helper `makeKafkaSystem`) gave `"relay":{"pending":0,"published":10,"sendErrors":0,"rejectedOnProduce":0}`, `"deadLetterRecorder":{"recorded":1,"duplicates":0}` and 11 lag entries, all on partition 1 because every record had the same order id as key, for example:

```
{"group":"order-saga.shipping.retry","topic":"shipping.retry","lag":0,"partitions":[
  {"partition":0,"committed":-1,"high":0,"lag":0},{"partition":1,"committed":4,"high":4,"lag":0},{"partition":2,"committed":-1,"high":0,"lag":0}]}
```

(`committed: -1` means the group has not committed on that partition yet.)

### API and worker processes

The same build runs as separate processes. A local run with one `PROCESS_ROLE=api` process and two `PROCESS_ROLE=worker` processes on Postgres, Redis and the local Kafka broker (`node dist/src/main.js` three times, with its own topic, group and key prefix, on empty tables):

```
api    /health  {"status":"ok","transport":"kafka","database":"postgres","redis":"ok",...,"queueDepth":0,"outboxPending":0,"deadLetters":0,"openReviews":0}
worker /health  {"status":"ok","transport":"kafka","database":"postgres","redis":"ok",...}
worker POST /orders  404   (workers serve only /health and /live)

happy-path:     ord-d700c552 completed COMPLETED
partial-stock:  ord-fd9dc489 completed COMPLETED
carrier-outage: ord-c1fad467 cancelled CANCELLED step failed: CreateShipment was dead-lettered
messaging stats on the api: "consumers":[] and "relay":{"pending":0} (the workers count), 11 consumer groups, total lag 0
```

The orders were posted to the API process only; both workers ran an outbox relay and joined the same consumer groups, so the partitions of each topic were split between them. The run's 11 topics, 11 consumer groups and Redis keys were deleted afterwards.

### Issue agent: categories and allowed actions

| Trigger | Categories the agent may choose | Allowed actions |
|---------|--------------------------------|-----------------|
| payment declined | `payment_declined` | `retry_payment` (once), `request_customer_info`, `cancel_and_refund`, `escalate_to_human` |
| stock shortage | `stock_shortage` | `ship_partial`, `substitute_item`, `request_customer_info`, `cancel_and_refund`, `escalate_to_human` |
| address rejected | `address_invalid` | `request_customer_info`, `cancel_and_refund`, `escalate_to_human` |
| customer note | `delivery_instruction` | `proceed`, `escalate_to_human` |
| | `cancellation_request` | `cancel_and_refund`, `escalate_to_human` |
| | `change_request` | `substitute_item`, `request_customer_info`, `proceed`, `escalate_to_human` |
| | `question` | `request_customer_info`, `proceed`, `escalate_to_human` |

`proceed` is an addition to the six actions in the original design: it lets a note that needs nothing (a delivery instruction) continue the saga. Guardrail reasons recorded on an escalation: `agent_error`, `malformed_output`, `unknown_category`, `category_not_allowed`, `unknown_action`, `action_not_allowed`, `retry_limit_reached`, `refund_over_limit`, `nothing_to_ship`, `substitute_missing`, `substitute_not_offered`, `substitute_out_of_stock`, `substitution_over_limit`, `low_confidence`.

The stand-in (`RuleBasedStandIn` in `src/agent/providers.ts`) is a deterministic classifier, not a model. Its output goes through the same parsing and guardrails as a real model's. With `ANTHROPIC_API_KEY` or `OPENAI_API_KEY` set, the same prompt (`SYSTEM_PROMPT` plus the issue context, allowlists and offered substitutes as JSON) goes to the Anthropic Messages API or OpenAI Chat Completions over plain `fetch`. A provider error, timeout or refusal becomes `agent_error` and an escalation. The adapters are tested only against a stubbed `fetch`; no real API was called while building this project.

## Web UI

`frontend/` is Order Operations, a React app for the people who run the shop's orders. It talks only to the HTTP API above, through `/api` on its own origin: in development the Vite dev server forwards `/api/*` to the backend, and everywhere else the sign-in gateway does. It shows each person only the pages of their roles. It never reads a database, and everything it shows comes from the API; when the API does not answer it says so instead of showing anything.

Stack: React 19, TypeScript (strict), Vite 8, React Router 8, TanStack Query 5 for server state (polling while a saga runs), Tailwind CSS 4. ESLint (typescript-eslint strict type-checked, react-hooks) and Prettier; Vitest with Testing Library and jsdom for the tests, with `fetch` mocked.

| Screen | What it shows | API |
|--------|---------------|-----|
| Overview | health (transport, database, Redis, agent provider, queue depth, unpublished outbox rows, dead letters, open reviews), order counts by status, recent orders and the latest agent decisions | `GET /status`, `GET /orders`, `GET /agent/decisions` |
| Orders | orders newest first, filtered by status, refreshed every 5 s | `GET /orders?status=&limit=` |
| Order detail | lines and total, saga state, the issue agent's decision for the order, and the saga timeline: each command sent and reply received, ignored replies, failed steps, and compensation steps marked, with a sentence naming them in the order they ran. Polls every 2 s until the order is final | `GET /orders/:id`, `GET /agent/decisions?orderId=` |
| Place order | the catalog with current stock, lines, and six synthetic scenarios (happy path, partial stock, suspected fraud, carrier outage, processor down, bad address). Sends an `Idempotency-Key` that is kept until you ask for a new one, so a second submit shows the idempotent replay, and a changed body shows the 409 | `GET /catalog`, `POST /orders` |
| Issue agent | every decision: what the model proposed, the action taken, confidence, refund, the guardrail outcome (accepted or escalated) with its reasons, the rationale and the draft customer message | `GET /agent/decisions?outcome=` |
| Review queue | open and resolved reviews; resolve with one of the actions the reviewer is allowed, as whoever is signed in, except orders they placed (without sign-in the page asks for a name) | `GET /reviews`, `POST /reviews/:id/resolve` |
| Dead letters | dead-lettered deliveries with attempts and last error, the newest 200, and who replayed them; replay after a confirmation, or the reason why a letter cannot be replayed any more | `GET /dead-letters`, `POST /dead-letters/:id/replay` |
| Messaging | relay counters, per-consumer processed, duplicate, retried, dead-lettered and poison counts, and consumer lag (per partition on Kafka); behind an API process the lag only | `GET /messaging/stats` |

The header shows who is signed in with their roles, Sign out, the transport, the database and the agent: "model stand-in" when the backend reports the rule-based stand-in, otherwise the provider and model name.

Three read-only routes were added to the API for the UI, with tests in `tests/api.test.ts` and `tests/postgres.integration.test.ts`: `GET /orders`, `GET /agent/decisions` and `GET /catalog` (see [API](#api)).

```bash
# the API on :3000 (SQLite and the database queue, or with the variables of the Quick start)
npm run dev
# the UI on :5173, forwarding /api to http://127.0.0.1:3000 (API_PROXY_TARGET changes it)
cd frontend
npm ci
npm run dev
npm run lint && npm run format:check && npm run typecheck && npm test && npm run build
npm run e2e        # a browser against the running docker compose stack; npx playwright install chromium first
```

`npm test` in `frontend/` runs 60 tests in 14 files: the HTTP client (offline and gateway errors, the anti-forgery header), signing in and out, an ended sign-in, pages and links by role, the saga helpers, the header, and every page, including the timeline's compensation steps, the idempotent replay and 409 on the order form, the guardrail reasons on the agent page, resolving a review, replaying a dead letter and the offline error state. With the API and the Vite dev server running locally, the catalog, order placement, the order list, the decisions list and the stats were also fetched through the dev proxy.

In Docker Compose the `ui` service builds `frontend/Dockerfile` (a Node 22 build stage, then `nginxinc/nginx-unprivileged:1.27-alpine` running as uid 101 on port 8080 with a `HEALTHCHECK` on `/healthz`) and the gateway shows it on http://localhost:8080. nginx serves the build with a fallback to `index.html` for client-side routes, long caching for hashed assets, gzip, and security headers (a Content-Security-Policy that allows only the page's own origin, `X-Frame-Options: DENY`, `nosniff`, `no-referrer`), and has no way to the API: the gateway in front sends `/api` there, so the browser needs no CORS. In Kubernetes the same image runs as `order-saga-ui`.

## Run on Docker and Kubernetes

The Compose stack ran locally with sign-in, and eleven browser tests went through it with a real Keycloak (the images held the same files as the Dockerfiles make; the Dockerfiles themselves are built by the workflow). The base and every overlay render with `kubectl kustomize`, and a Kubernetes 1.35 API server accepted all of them in a server-side dry run, except Google's own kinds, which it does not know. **Nothing was deployed to a cluster or a cloud.**

### Docker Compose

```bash
docker compose up --build                       # everything on http://localhost:8080, with sign-in
docker compose up --build --scale worker=3      # more relay and consumer replicas
docker compose --profile demo run --rm demo     # the 8-order demo against the same broker and Redis
```

| Service | Image | Role |
|---------|-------|------|
| `postgres` | `pgvector/pgvector:pg16` | system of record, volume `postgres-data`, health check `pg_isready` |
| `redis` | `redis:7-alpine` | cache, and the gateway's sessions, no persistence, `maxmemory 256mb` with `volatile-lru`, health check `redis-cli ping` |
| `kafka` | `apache/kafka:3.9.0` | single-node KRaft broker, auto-creation off, `kafka:9092` inside, `localhost:9094` from the host |
| `kafka-init` | `apache/kafka:3.9.0` | one shot: creates the 11 topics with 3 partitions |
| `migrate` | this image | one shot: `node-pg-migrate up` once Postgres is healthy |
| `api` | this image | `PROCESS_ROLE=api`, reached through the gateway only, starts after `migrate` and `kafka-init` completed and Redis is healthy |
| `worker` | this image | `PROCESS_ROLE=worker`, 2 replicas, same conditions |
| `ui` | `frontend/Dockerfile` | the web UI's files, reached through the gateway only |
| `keycloak` | `keycloak/keycloak:26.8.4` | accounts and roles from `sign-in/realm-local.json`; `localhost:8082` from this computer |
| `gateway` | `shared/sign-in-gateway` | the way in, on http://localhost:8080 |
| `demo` (profile `demo`) | this image | the demo on in-memory SQLite with the broker and Redis (key prefix `saga-demo:`) |

The pgvector image is the standard Postgres image of this portfolio; this project uses no vector columns. The passwords and keys in the Compose file are local development values, and every port answers to this computer only.

The image (`Dockerfile`) is multi-stage: a build stage compiles TypeScript with dev dependencies, a second stage installs production dependencies only, and the runtime stage (`node:22.16.0-bookworm-slim`, pinned) copies `dist/`, `migrations/` and those `node_modules`, runs as the non-root `node` user and has a `HEALTHCHECK` on `/health`. On Postgres it writes nothing to disk, so the root filesystem can be read-only.

```bash
docker build -t order-saga-ai:local .
```

### Kubernetes (kind)

`k8s/base` has a Deployment per process (`order-saga-api`, `order-saga-worker`), each with an init container that runs the migrations, readiness on `/health` (database reachable), liveness on `/live` (event loop only), CPU and memory requests and limits, `runAsNonRoot`, `readOnlyRootFilesystem`, no privilege escalation and all capabilities dropped. The API has a Service, a HorizontalPodAutoscaler on CPU (70 percent, 2 to 6 replicas) and a PodDisruptionBudget; the worker has a PodDisruptionBudget. Settings come from the ConfigMap `order-saga-config` and from the Secret `order-saga-secrets` (`DATABASE_URL`, `REDIS_URL`, optional model API keys), which the base references but does not define. `ui.yaml` adds the web UI: Deployment `order-saga-ui` (2 replicas, uid 101, read-only root filesystem with an `emptyDir` for `/tmp`, probes on `/healthz`), a Service on port 80 and a PodDisruptionBudget. The base also takes in the sign-in gateway from `shared/sign-in-gateway/k8s/gateway`, with its settings in the ConfigMap `gateway-config` and the Secret `gateway-secrets` (`REDIS_URL`, `SESSION_KEYS`). Its network rules let only the gateway reach the UI and the API.

`k8s/overlays/local` sets the images to `order-saga-ai:local` and `order-saga-ui:local` with `imagePullPolicy: IfNotPresent`, one replica of each process, generates the Secret from local development values, and adds single-replica StatefulSets with Services for Postgres (`pgvector/pgvector:pg16`, 1 Gi volume), Redis and Kafka (KRaft, 2 Gi volume), all in the namespace `order-saga`.

```bash
docker build -t order-saga-ai:local .
kind create cluster --name order-saga
docker build -t order-saga-ui:local frontend
kind load docker-image order-saga-ai:local --name order-saga
kind load docker-image order-saga-ui:local --name order-saga
docker build -t sign-in-gateway:local ../../../shared/sign-in-gateway
docker build -t sign-in-keycloak:local ../../../shared/sign-in-gateway/keycloak
kind load docker-image sign-in-gateway:local sign-in-keycloak:local --name order-saga
kubectl create namespace identity
kubectl -n identity create configmap realm-order-saga --from-file=order-saga.json=sign-in/realm-local.json
kubectl apply -k ../../../shared/sign-in-gateway/k8s/keycloak/overlays/local
kubectl apply -k k8s/overlays/local
kubectl -n order-saga rollout status deploy/gateway
kubectl -n identity port-forward svc/keycloak 8082:80 &        # the sign-in page
kubectl -n order-saga port-forward svc/gateway 8080:80         # http://localhost:8080, password local-development-only
```

In production Postgres, Redis and Kafka are managed services (backups, failover, a multi-broker Kafka with replication factor 3, as the base ConfigMap assumes); the Secret, `KAFKA_BOOTSTRAP_SERVERS` and the TLS and SASL settings change, and the local overlay's StatefulSets are not used (see [Run on AWS, Azure or Google Cloud](#run-on-aws-azure-or-google-cloud)).

### Managed services: Kafka, Redis and PostgreSQL over TLS

Locally everything is plaintext (`PLAINTEXT` Kafka, `redis://`, a `DATABASE_URL` without `sslmode`), and those stay the defaults. Managed services need these settings, which the Terraform runtime secret provides:

| Variable | Default | Meaning |
|----------|---------|---------|
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL` |
| `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | unset | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` with the user and password; a `SASL_*` protocol requires the user and password, and its mechanism is `PLAIN` when unset |
| `KAFKA_SSL_CA_LOCATION` | unset | CA bundle for the broker certificate (PEM text or a file path); without it the system CAs are used |
| `KAFKA_CREATE_TOPICS`, `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR` | `true`, `3`, `1` | the worker creates the 11 topics that are missing, through the same TLS and SASL connection |
| `REDIS_URL` | unset | `rediss://` turns on TLS with certificate verification (ElastiCache, Azure Cache for Redis on 6380, Memorystore on 6378) |
| `REDIS_CA_CERT` | unset | CA for `rediss://` (PEM text or a file path), for Memorystore's server CA |
| `DATABASE_URL` | unset | `?sslmode=require` (the Terraform URL) connects over TLS; `disable`, `require`, `verify-ca` and `verify-full` mean what they mean in libpq; `allow` and `prefer` are treated as `require` (no fallback to plaintext) |
| `DATABASE_CA_CERT` | unset | CA for `verify-ca` and `verify-full` (PEM text or a file path); with `require` it checks the chain, not the host name |

The producer, every consumer and the admin client get the same TLS and SASL settings, and the pool and the migrations runner the same Postgres TLS options. A setting that cannot work stops startup with the variable named and never the password: an unknown protocol or mechanism (`OAUTHBEARER` and `AWS_MSK_IAM` are refused, kafkajs ships no signer for them), a `SASL_*` protocol without a user or password, a CA with a plaintext protocol, an unreadable CA file, a `REDIS_URL` that is not `redis://` or `rediss://`, or an unknown `sslmode`. `node dist/src/migrate.js` runs the migrations with only `DATABASE_URL` and `DATABASE_CA_CERT` (exit 2 when `DATABASE_URL` is unset, 1 on an error); the cloud overlays use it in the init containers. `tests/cloud.test.ts` (12) covers the mapping into the kafkajs, ioredis and pg configs and the validation. Here the integration tests also ran against a TLS stack started for the purpose with a self-signed CA (Postgres 16 with `ssl=on` and `sslmode=verify-full`, Redis with TLS, and Kafka 3.9 with a SASL_SSL listener using PLAIN): `Tests 17 passed (17)`, all there were at the time, and the built server answered `/health` against that stack with the Kafka transport, Postgres and Redis all ok.

### Run on AWS, Azure or Google Cloud

```text
k8s/overlays/aws    EKS: IRSA, ALB ingress, ExternalSecret from AWS Secrets Manager, ECR images,
                    RDS (sslmode=require), ElastiCache rediss://, MSK SASL/SCRAM-SHA-512 on 9096
k8s/overlays/azure  AKS: workload identity (client-id annotation, pod label), application routing
                    with Gateway API, ExternalSecret from Key Vault, ACR images, Flexible Server
                    (sslmode=require), Azure Cache for Redis rediss://...:6380,
                    Event Hubs Kafka endpoint :9093 with SASL_SSL PLAIN and $ConnectionString
k8s/overlays/gcp    GKE: Workload Identity (iam.gke.io/gcp-service-account), gce ingress with a
                    ManagedCertificate and a BackendConfig, ExternalSecret from Secret Manager,
                    Artifact Registry images, Cloud SQL (sslmode=require), Memorystore with
                    REDIS_CA_CERT, Managed Kafka bootstrap...managedkafka...cloud.goog:9092 with SASL/PLAIN
```

The overlays expect the infrastructure from `infra/terraform/` and use its names: namespace `order-saga`, database `order_saga_ai`, the images `order-saga-ai` and `order-saga-ai-ui`, and the runtime secret it writes to each cloud's secret store. The cloud identity trusts `system:serviceaccount:order-saga:order-saga-ai`, so each overlay adds a ServiceAccount named `order-saga-ai`, annotated with the workload identity, and runs the API and the worker under it. A SecretStore and an ExternalSecret sync the runtime secret (`DATABASE_URL`, `REDIS_URL`, `KAFKA_*`) and an operator-managed secret (optionally a model API key) into `order-saga-secrets`, the Secret the base already reads. The init containers run `node dist/src/migrate.js` instead of the node-pg-migrate CLI, so `sslmode=require` means TLS as in libpq. The load balancer sends everything to the sign-in gateway, which has an ExternalSecret of its own: it never sees the database or the model keys. Keycloak comes first and once for all projects: `kubectl apply -k sign-in`, then `shared/sign-in-gateway/k8s/keycloak/overlays/<cloud>`. Each cloud also admits only the address ranges you name: `inbound-cidrs` on the ALB, `azure-allowed-ip-ranges` on Azure, a Cloud Armor policy on GKE (`REPLACE_WITH_ALLOWED_CIDRS`, `REPLACE_WITH_CLOUD_ARMOR_POLICY`). Widen them when you open the project. Only a cluster that enforces NetworkPolicy keeps other pods away from the API and the UI. Values that depend on your account are placeholders such as `<account-id>` and `REPLACE_WITH_IMAGE_TAG`.

- **AWS:** MSK with SASL/SCRAM on port 9096 (the Terraform default). MSK does not create topics on first use; the worker creates the 11 topics with replication factor 3. TLS-only (9094) is a config change; IAM auth (9098) is not supported by kafkajs.
- **Azure:** the way in is Gateway API (`az aks update --enable-gateway-api --enable-app-routing-istio`), because support for the managed NGINX ended in November 2026. Event Hubs exposes Kafka on 9093 with SASL_SSL PLAIN, user `$ConnectionString` and the connection string as the password; the replication factor is 1. The 11 topics are more than the Standard tier's 10 event hubs per namespace, so set `eventhubs_sku_overrides = { "order-saga-ai" = "Premium" }` in Terraform, which moves this project alone. The app creates them when the SAS rule may manage event hubs; otherwise create them with Terraform's `kafka_topics` and set `KAFKA_CREATE_TOPICS=false`.
- **GCP:** the Terraform runtime secret sets `KAFKA_SASL_MECHANISM=OAUTHBEARER`, which kafkajs does not implement (startup would stop with that message). The overlay overrides it in the API and the worker with SASL/PLAIN, the service account email and a service account key from the secret `order-saga-kafka-gcp`, which Managed Kafka accepts. Memorystore's CA arrives as `REDIS_CA_CERT`.

Every overlay renders with `kubectl kustomize` (base 19 objects, local 30, aws 25, azure 26, gcp 27), and the workflow renders all five; none was applied to a real cluster, and no managed service was contacted.

## Sign-in

![Inside the sign-in: the page's gate and links, the gateway, the token and role checks, the services that keep who did it, and the stores. The color key is in the picture](docs/sign-in.png)

People sign in on Keycloak's page. The [sign-in gateway](../../../shared/sign-in-gateway) keeps their token on the server and gives the browser a cookie that scripts can't read. It passes each request on with the caller's token, and the API checks the token and the role again, for every route, before it reads the request.

| Role | May |
|---|---|
| `viewer` | see the overview, orders, the catalog and the agent's decisions |
| `order-desk` | also place orders |
| `reviewer` | also decide held orders, except orders they placed themselves. Needs a second step in a cloud |
| `operator` | also see and replay dead letters, and see messaging. Needs a second step in a cloud |
| `shop` | a system, not a person: place orders, and see the ones it placed. Others don't exist for it |

- **One table.** `PERMISSIONS` in `src/auth.ts` names every route and its roles. A route that is missing there stops the server at start.
- **Who did it.** Each order keeps who placed it, each review who decided it and each dead letter who replayed it: the account's id, which never changes, and the name it had. The reviewer comes from the sign-in, and a name in the request is ignored.
- **Idempotency-Keys belong to an account,** so nobody gets an answer about somebody else's order by using the same key.
- **Keycloak away?** The API goes on with the public keys it has. A token it can't check at all gets a 503 and not a 401, so nobody is told to sign in again for nothing.
- **Without sign-in** (`npm start`, `npm run dev`) the API answers to this computer only, the page says so, and the API refuses to start with `DATABASE_URL` or another `HOST`.

`docker compose up --build` has one test person for each case. The password of all of them is `order-saga-local` (`TEST_PASSWORD`):

| Name | Roles |
|---|---|
| `vera`, `olga`, `rita`, `oscar` | viewer, order desk, reviewer, operator |
| `sam` | order desk and reviewer, to see that nobody decides their own order |
| `nora` | none yet |

A shop's system gets a token of its own and calls the same address:

```bash
TOKEN=$(curl -s localhost:8082/realms/order-saga/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=demo-shop -d client_secret=local-shop-secret | jq -r .access_token)
curl -s -X POST localhost:8080/api/orders -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: shop-1' -d @examples/happy-path.json
curl -s localhost:8080/api/orders -H "Authorization: Bearer $TOKEN"      # only what demo-shop placed
```

In a cloud the shop signs its request for a token with its own key, and no secret is shared. Accounts, roles and systems are described in `sign-in/sign-in.json`; `shared/sign-in-gateway/keycloak/make_realm.py` writes the two realm files from it.

What it costs, on a laptop-sized machine with 4 cores and everything on it, one request after the other, for a list of 50 orders: 0.9 ms before, 1.2 ms with the token check, 4.3 ms through the gateway (medians of 1,000 requests).

## API

With sign-in, every route but `/health` and `/live` needs a token: 401 without a valid one, 403 without the role. Those two are for the inside, and the gateway does not pass them on.

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/me` | who is signed in: `signIn`, `name`, `fullName`, `roles`. Without sign-in the local user with every role |
| POST | `/orders` | `{customerId, lines[{sku, quantity}], paymentToken, shippingAddress, note?}` with an `Idempotency-Key` header. 201 new, 200 replay (`idempotent-replayed: true`), 409 key reused with another body, 409 key still being processed (Redis reservation held by another request), 400 invalid (also text with a character Postgres cannot store: U+0000 or half of a surrogate pair) |
| GET | `/orders?status=&limit=` | orders newest first (`id`, `customerId`, `status`, `sagaState`, `totalCents`, `createdAt`, `updatedAt`), optionally one status; `limit` 1 to 200, default 50; 400 for an unknown status or a bad limit. Read-only, for the UI |
| GET | `/orders/:id` | status, lines, total, trace id, `placedBy`, saga state and the full timeline including agent decisions and ignored replies, without the payment token; served from Redis when it has the current version |
| GET | `/reviews?status=open\|resolved\|all&limit=` | human review queue (default `open`, the longest waiting first; the others newest first), with the actions a reviewer may choose and, with sign-in, `placedByYou`; `limit` as above |
| POST | `/reviews/:id/resolve` | `{action, note?, substituteSku?}`, and without sign-in `reviewer`; 400 action not allowed, 403 an order you placed, 404 unknown, 409 already resolved |
| GET | `/agent/decisions?outcome=accepted\|escalated&orderId=&limit=` | the issue agent's decisions newest first, optionally of one order: the model's proposal, the action taken, the guardrail outcome and its reasons; `limit` as above. Read-only, for the UI |
| GET | `/catalog` | products with price, current available stock and allowed substitutes. Read-only, for the UI |
| GET | `/dead-letters?limit=` | dead-lettered deliveries, newest first, with attempts and last error; payment tokens, addresses, notes and any field not known to be harmless read `[hidden]`; `limit` as above |
| POST | `/dead-letters/:id/replay` | put a dead letter back on its topic once; 409 if already replayed, or if it is a command its order no longer waits for |
| GET | `/messaging/stats` | per consumer processed, duplicates, retried, dead-lettered and poison counts; relay counters; consumer lag per group (on Kafka per partition) |
| GET | `/status` | the same as `/health`, for people who are signed in |
| GET | `/health` | readiness: 200 with transport, `database` (`sqlite` or `postgres`), `redis` (`off`, `ok` or `down`), agent provider, queue depth (on Kafka: total consumer lag, null if the broker is unreachable), unpublished outbox rows, dead letters, open reviews; 503 when the database does not answer |
| GET | `/live` | liveness: `{"status":"ok"}` while the event loop answers, no dependency checks |

Worker processes (`PROCESS_ROLE=worker`) serve only `/health` and `/live`. Every request accepts an incoming W3C `traceparent` header and continues that trace.

Payment tokens for the simulated processor: `tok_ok` (any unlisted token) authorizes, `tok_processor_flaky` declines once then authorizes, `tok_processor_down` always declines with `processor_unavailable`, `tok_insufficient_funds`, `tok_suspected_fraud`. Catalog SKUs and stock are in `src/catalog.ts`; on Postgres the stock rows are seeded once (existing rows are kept, so a restart does not reset stock).

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `PROCESS_ROLE` | `all` | `api` (HTTP only), `worker` (relay and consumers, probe-only HTTP) or `all` |
| `PORT`, `HOST` | `3000`, `0.0.0.0` | HTTP listener (the API, or the worker's probes). Without sign-in the API listens on `127.0.0.1` and refuses any other address |
| `OIDC_ISSUER_URI`, `OIDC_AUDIENCE` | unset | the Keycloak realm and the audience of this API's tokens; both switch sign-in on. The API needs them when `DATABASE_URL` is set |
| `OIDC_JWKS_URI` | the issuer's `/protocol/openid-connect/certs` | where the API reads the realm's public keys, such as Keycloak's address inside the cluster |
| `DATABASE_URL` | unset | `postgresql://...`; when set, Postgres is the system of record, otherwise SQLite; `?sslmode=require` for TLS |
| `DATABASE_CA_CERT`, `REDIS_CA_CERT` | unset | CA certificates for TLS (see [Managed services](#managed-services-kafka-redis-and-postgresql-over-tls)) |
| `PG_POOL_MAX` | `10` | connections in the Postgres pool per process |
| `DB_MIGRATE` | `true` | run the migrations on start (with an advisory lock); `false` when a separate step runs them |
| `DB_PATH` | `data/orders.db` | SQLite file when `DATABASE_URL` is unset (gitignored) |
| `REDIS_URL` | unset | `redis://host:6379/N` (`rediss://` for TLS); when unset nothing is cached and the database alone enforces idempotency |
| `REDIS_KEY_PREFIX` | `saga:` | prefix of every Redis key |
| `IDEMPOTENCY_LOCK_SECONDS`, `IDEMPOTENCY_TTL_SECONDS` | `30`, `86400` | how long a reservation may stay pending; how long a completed key is replayed from Redis |
| `ORDER_CACHE_TTL_SECONDS` | `30` | TTL of a cached order view |
| `DECISION_CACHE_TTL_SECONDS` | `86400` | TTL of a cached agent decision |
| `REDIS_COMMAND_TIMEOUT_MS` | `500` | per-command timeout before falling back to the database |
| `MESSAGE_TRANSPORT` | `queue` | `queue` (database queue on SQLite or Postgres) or `kafka`; the old value `sqlite` still means `queue` |
| `POLL_INTERVAL_MS` | `50` | worker loop interval on the database queue |
| `TRACE_CONSOLE` | unset | `true` prints finished spans with the console exporter |
| `LLM_PROVIDER` | anthropic if its key is set, else openai if its key is set, else `stub` | `stub`, `openai` or `anthropic` |
| `ANTHROPIC_API_KEY`, `ANTHROPIC_MODEL` | unset, `claude-sonnet-5-5` | Anthropic Messages API |
| `OPENAI_API_KEY`, `OPENAI_MODEL`, `OPENAI_BASE_URL` | unset, `gpt-4o-mini`, `https://api.openai.com/v1` | OpenAI Chat Completions |
| `LLM_TIMEOUT_MS` | `20000` | per-call timeout; a timeout escalates to a human |
| `AGENT_CONFIDENCE_THRESHOLD` | `0.7` | below this, decisions go to the review queue |
| `AGENT_REFUND_LIMIT_CENTS` | `25000` | largest refund or credit the agent may decide alone |
| `AGENT_SUBSTITUTION_LIMIT_CENTS` | `2000` | largest price difference the shop absorbs on a substitution |
| `AGENT_MAX_PAYMENT_RETRIES` | `1` | payment retries the agent may request |
| `BROKER_MAX_ATTEMPTS` | `5` | failed deliveries before a message is dead-lettered (both transports); an unreachable database is not counted |
| `BROKER_VISIBILITY_TIMEOUT_MS` | `30000` | lease on a received message (database queue only) |
| `BROKER_BACKOFF_BASE_MS`, `BROKER_BACKOFF_MAX_MS` | `100`, `5000` | retry backoff (both transports; on Kafka it sets `x-retry-at`) |
| `KAFKA_BOOTSTRAP_SERVERS` | unset | comma-separated `host:port` list; required when `MESSAGE_TRANSPORT=kafka` |
| `KAFKA_CLIENT_ID` | `order-saga-ai` | client id sent to the broker |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*`, `KAFKA_SSL_CA_LOCATION` | `PLAINTEXT`, unset, unset | TLS and SASL (see [Managed services](#managed-services-kafka-redis-and-postgresql-over-tls)) |
| `KAFKA_TOPIC_PREFIX` | empty | prefix for every topic name |
| `KAFKA_GROUP_PREFIX` | `order-saga` | consumer groups are `<prefix>.<consumer>`, `<prefix>.<consumer>.retry` and `<prefix>.dead-letter-recorder` |
| `KAFKA_DEAD_LETTER_TOPIC` | `dead-letters` | dead-letter topic |
| `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR` | `3`, `1` | used when the app creates missing topics |
| `KAFKA_CREATE_TOPICS` | `true` | `false` when topics are created outside the app (Compose does) |
| `KAFKA_PRODUCER_RETRIES` | `5` | kafkajs send retries before the relay backs off and tries again |
| `KAFKA_CONNECTION_TIMEOUT_MS`, `KAFKA_REQUEST_TIMEOUT_MS` | `3000`, `30000` | kafkajs timeouts |
| `KAFKA_LOG_LEVEL` | `warn` | `nothing`, `error`, `warn`, `info` or `debug` |

## Tests

```bash
npm test                  # offline: SQLite, the database queue and the in-memory Kafka fake
npm run test:integration  # Postgres, Redis and Kafka; each file is skipped when its variables are missing
```

262 tests in 17 files (vitest). 195 run offline and need nothing; 67 in four `*.integration.test.ts` files need real services and are skipped (with `describe.skipIf`) unless their variables are set. A local `npm test` run reports `Test Files 13 passed | 4 skipped (17)` and `Tests 195 passed | 67 skipped (262)`. The web UI's 60 tests are described in [Web UI](#web-ui). Eleven browser tests (`frontend/e2e`) go through the whole Compose stack with a real Keycloak: every role, a stranger, an account without a role, signing out, a forged request and a shop's system. Most offline tests use a manual clock instead of sleeps; the Kafka transport tests run on the system clock with backoff shortened to milliseconds.

* `broker.test.ts` (7): delivery and ack, redelivery after the visibility timeout, backoff bounds with jitter, retry scheduling, dead-lettering with the hook in the same transaction, replay, duplicate injection.
* `reliability.test.ts` (7): a handler that fails mid-transaction leaves neither the state change nor the event; events survive a crash before the relay runs; a crash between publish and mark republishes and the effect still happens once; every message delivered twice still reserves, charges and ships once; a consumer crash recovers after the lease; five orders reach the same final states under 30 percent duplicates and transient failures; a step that keeps failing is dead-lettered and compensated in reverse.
* `compensation.test.ts` (47): the rule that a cancelled order keeps nothing, for `ReserveInventory`, `AuthorizePayment` and `CreateShipment`, on the database queue and on the Kafka transport with the in-memory client. The scenarios (`compensation.scenarios.ts`) also run on Postgres: the command runs after its order was cancelled; the dead-letter notice arrives before and after the reply; the reply itself is dead-lettered and replayed; each compensation command is dead-lettered and replayed; `ResolveIssue` is dead-lettered. On Kafka also a crash between the dead letter and the commit. 65 seeded runs with random failures, duplicates and replays check the rule for every order. Then: a notice about a finished or an earlier command cancels nothing, a command without an order is not replayed, and a review resolved before the saga has read the decision counts.
* `outage.test.ts` (8): two seconds without a database cost five orders in flight nothing with the default settings, on Kafka and in the dead-letter recorder; the queue hands a message back with its attempt; nothing spins; a stop is not held up; which Postgres and SQLite errors count as unreachable.
* `saga.test.ts` (15): happy path, payment retry, retry then cancel with inventory released, insufficient funds on hold, partial shipment, substitution, invalid address on hold, note then proceed, fraud cancelled by a reviewer, void before release on a reviewer's cancel, stale replies ignored, lines that share a SKU (ordered, substituted, short), no partial shipment of nothing.
* `guardrails.test.ts` (16): in-policy acceptance, action outside the allowlist, unknown action and category, wrong category for the trigger, refund limit, partial-shipment refund value, substitution checks (also against what the order already holds), sharing a short SKU between lines, text that cannot be stored, retry limit, low confidence, malformed and schema-invalid output and provider errors, fenced JSON, the agent's own escalation, and the stand-in's classifications.
* `agent.test.ts` (6): decision caching by issue id, stored model output reused after a crash, provider failure escalates, an out-of-policy decision is never executed, reviewer approval of an over-limit substitution, low-confidence note resumed by a reviewer.
* `tracing.test.ts` (2): traceparent round trip and rejection of malformed headers; one order's HTTP, relay, consumer, agent and LLM spans form one trace with the expected parent links (in-memory exporter).
* `api.test.ts` (16): idempotent create and replay, 409, 400s, order view with the agent decision, review queue endpoints, dead-letter endpoints (hidden payment tokens, addresses and free text; a refused and an allowed replay), limits and counts, text Postgres could not store, health with `database` and `redis`; the worker's probe-only server and `PROCESS_ROLE` parsing; the read-only listings for the UI: orders newest first with a status filter, 400 for a bad status or limit, agent decisions with their outcome filter (an agent escalation is `accepted` by the guardrails, a low-confidence proposal is `escalated` with reason `low_confidence`), and the catalog's stock after an order (all through `fastify.inject`).
* `auth.test.ts` (29): every route with every role, without a sign-in, with one that has ended and with another project's token; a route without an entry; forged and unusable tokens; Keycloak away, back and with a new key; whose orders, keys, decisions and replays are whose; and where the API refuses to start without sign-in. The tokens are signed in the test and the public keys come over HTTP.
* `adapters.test.ts` (5): OpenAI and Anthropic request shape and response parsing with a stubbed `fetch`, HTTP errors and refusals, provider selection, settings from the environment.
* `cloud.test.ts` (12): Kafka security defaults, MSK SCRAM, Event Hubs PLAIN, SSL-only and a CA mapped to kafkajs options, every validation error without the password in it, a SASL_SSL kafkajs client built without connecting; `rediss://` with and without a CA; `sslmode` mapped to the pg `ssl` option for the pool, the settings and the migration entrypoint's exit codes; PEM text or a file path for each CA.
* `kafka.test.ts` (25), all on the in-memory fake client or a fake kafkajs object:
  * fake client (3): same key goes to one partition in order; offsets are committed only on request and uncommitted records are redelivered to the next group member; partitions are split between members and handed over when one leaves.
  * codec and schemas (3): message to record (key, value, headers) and back; poison detection (missing headers, bad JSON, unknown type, unknown version, invalid payload); the committed `schemas/` files equal what the code generates.
  * relay (3): rows are marked only after the broker ack and orders are still accepted while the broker is down; a crash between ack and mark resends the same message id and the consumer applies it once; a payload that fails its schema is parked on the dead-letter topic on produce.
  * saga over Kafka (9): seven scenarios reach the same final states as on the database queue, with each order on one partition; retry topic with `x-attempt` 2 and 3, then a dead letter with error and origin headers, compensation and a refused replay over HTTP; a dead-lettered reply replayed as the record it was; records that could not be read replayed unchanged; a dead letter whose attempt count or time is no usable number is still recorded; a poison record goes straight to the dead-letter topic and the saga compensates; an offset is committed only after the handler's transaction, and a restart before the commit redelivers with the effect applied once; no commit when the retry record cannot be produced; `/messaging/stats` and `/health` on both transports.
  * an API process (3): the lag of all 11 groups without consumers of its own, null when the broker is gone; it disconnects on stop, without waiting for a broker that never answers.
  * kafkajs adapter (3): idempotent producer with `acks: -1`, key, value and headers; consumer with auto-commit off, Buffer header decoding, explicit offset commits and admin offset mapping; kafkajs is loaded only on demand.
  * settings (1): `queue` is the default (`sqlite` still accepted), and `kafka` requires bootstrap servers.

Integration tests (each file isolated: Postgres tables are truncated with `TRUNCATE ... RESTART IDENTITY` before each test, Redis keys go under a per-run prefix `saga:it-<run>:` and are deleted with `SCAN` and `DEL` afterwards, Kafka topics and consumer groups carry a per-run prefix `it-order-saga-<run>-` and are deleted afterwards; the files run one at a time with `--no-file-parallelism`):

* `postgres.integration.test.ts` (56, needs `DATABASE_URL`): `sslmode=disable` connects in plaintext and `sslmode=require` over TLS (or is refused by a server without TLS); the migration is recorded once in `pgmigrations` and a second run applies nothing, with the expected tables per schema; seven orders reach the same final states as on SQLite and leave consistent rows (all outbox rows published, decisions, released stock, shipments, saga log, no oversold stock); four concurrent requests with one `Idempotency-Key` create one order and three replays; three outbox relays side by side publish 24 rows exactly once with `FOR UPDATE SKIP LOCKED`; 8 concurrent reservations against 3 units reserve exactly 3; duplicates and transient failures still give one authorization and one shipment per order; the orders and decisions listings read back newest first from Postgres; a release and a reservation over the same SKUs do not deadlock; a dead letter with text Postgres cannot store is kept and replayed unchanged, and one whose attempt count or time does not fit its column is kept too; the work lists are limited and counted as on SQLite; the 19 cancellation scenarios of `compensation.scenarios.ts` on each transport, and 5 seeded random runs; the server gone for two seconds behind a TCP proxy costs no order anything, nor do connections that go silent without being closed, and a shutdown meanwhile waits only for the query timeout; a connection that breaks between two statements fails its transaction, not the process.
* `redis.integration.test.ts` (5, needs `REDIS_URL`; the database is SQLite in memory): the key is reserved with `SET NX EX`, stored as done with a 24-hour TTL, replayed, and a different body is a 409; a held key gives 409 and a burst of six concurrent requests creates one order; `GET /orders/:id` is a miss then a hit, and after the saga changes the order the version moves and the new state is served; a decision is cached by issue id, a redelivered issue is answered from Redis, and after the Redis key is deleted the decision comes from Postgres, which refills Redis, with no second model call; with Redis on a closed port, orders are created, replayed, completed and read, and `/health` reports `"redis":"down"`.
* `kafka.integration.test.ts` (5, needs `KAFKA_BOOTSTRAP_SERVERS`): several orders to their final states with keys, partitions and headers read back from `saga.replies`; a failing command and a poison record dead-lettered and both orders compensated; redelivery after a restart without commit, applied once; a shipment created for a cancelled order is cancelled; records held while the database is away, a stop meanwhile, and the orders finished after the restart.
* `e2e.integration.test.ts` (1, needs all three): five orders over HTTP on Postgres, Redis and Kafka (two complete; a declined payment the agent retries and then cancels; a carrier outage that is dead-lettered and compensated by voiding the payment and releasing stock; an invalid postal code the agent puts on hold), a retried request answered from Redis, then checks in Postgres: order statuses and saga states, `VoidPayment` then `ReleaseInventory` in the saga log, the authorization `voided`, no reservations or shipments for the cancelled orders, one dead letter, five agent decisions each cached in Redis, every outbox row published, no queue rows, consumer lag 0 and `/health` on all three stores.

Local runs against PostgreSQL 16.16, Redis 7.0.15 and Apache Kafka 3.9.0 on localhost:

```bash
DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/order_saga \
REDIS_URL=redis://localhost:6379/7 \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:integration
#  Test Files  4 passed (4)
#       Tests  67 passed (67)
#    Duration  67.47s

KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:kafka     # 5 passed, 41.52s
```

The broker tests also take `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*` and `KAFKA_SSL_CA_LOCATION`, and the store tests `DATABASE_CA_CERT` and `REDIS_CA_CERT`, so they run unchanged against TLS endpoints (see [Managed services](#managed-services-kafka-redis-and-postgresql-over-tls)). Most of that time is the Kafka file, whose tests each start 11 consumer groups on the broker; in an earlier run with fewer tests, run alone, the Postgres file took 2.42 s, the Redis file 1.29 s and the end-to-end file 9.41 s. With `KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:1` (nothing listening) an earlier local run of the Kafka file failed in about 10 seconds with a kafkajs connection error instead of hanging.

`npm run build` type-checks and compiles `src` and `scripts`; `npm run typecheck` also covers the tests. `npm run schemas` regenerates `schemas/` from the zod schemas.

## Project structure

```
src/
  main.ts              entry point: PROCESS_ROLE api, worker or all; graceful shutdown
  migrate.ts           migrations only, from DATABASE_URL (used by the cloud overlays' init containers)
  auth.ts              the token check, the roles and the permission table
  server.ts            Fastify routes, request span hooks, /health and /live, the worker's probe server
  system.ts            opens the store and cache, wires services, transport, relay and consumers; tick, drain, start, stats
  config.ts            settings from environment variables (role, database, Redis, transport, Kafka, agent), TLS and SASL
  cache.ts             Redis: idempotency reservations, versioned order views, decision cache; no-op cache without Redis
  db.ts                clocks and JSON helpers
  tracing.ts           tracer provider, traceparent inject and extract, span helpers
  catalog.ts           synthetic product catalog
  contracts.ts         topics and message payload types
  text.ts              text both stores can keep: no U+0000, no half surrogate pairs
  store/
    types.ts           repository interfaces and the Store (transactions, outbox relay)
    postgres.ts        Postgres repositories, pool, nested transactions as savepoints, SKIP LOCKED relay, migrations runner
    sqlite.ts          the same repositories on node:sqlite (offline default)
  messaging/
    broker.ts          database queue: lease, ack, backoff with jitter, dead letters, fault injection
    outbox.ts          outbox writer and relay
    consumer.ts        idempotent consumer with one transaction per message, per-consumer counters
    redact.ts          which fields of a dead-lettered payload an operator sees
    schemas.ts         message types, topics and versioned zod schemas; validation on produce and consume
    kafka/
      client.ts        the small producer, consumer and admin interface the transport uses
      kafkajs.ts       that interface on kafkajs (idempotent producer, manual commits, admin offsets, cleanup)
      memory.ts        in-memory fake: partitions by key, consumer groups, commits, redelivery
      codec.ts         message to record and back: key, JSON value, headers, poison detection
      transport.ts     outbox relay, consumer groups, retry and dead-letter topics, recorder, lag, drain
  services/
    orders.ts          order creation with Idempotency-Key (Redis, then the database), order view
    saga.ts            saga orchestrator: state machine, issues, compensations, timeline
    inventory.ts       reservations with row locks
    payments.ts        simulated card processor
    shipping.ts        address validation, simulated carrier, label cancellation
  agent/
    policy.ts          categories, allowlists, zod schema, guardrails
    providers.ts       prompt, rule-based stand-in, OpenAI and Anthropic adapters
    service.ts         issue agent consumer, call and decision cache, review queue
migrations/            node-pg-migrate SQL migrations (001_initial-schema.sql, 002_who-did-it.sql)
scripts/demo.ts        synthetic orders and their timelines (--chaos, --kafka-memory, --reset, or a real broker)
scripts/gen-schemas.ts writes schemas/ from the zod schemas
schemas/               JSON Schema per message type and version (19 files, v1)
tests/                 vitest suite: offline tests and *.integration.test.ts
Dockerfile             multi-stage image, non-root, HEALTHCHECK
docker-compose.yml     Postgres, Redis, Kafka (KRaft), topic creation, migrations, API, workers, demo profile
k8s/base/              Deployments for api, worker and ui, Services, HPA, PDBs, ConfigMap
k8s/overlays/local/    kind overlay: local images, Secret generator, Postgres, Redis and Kafka StatefulSets
k8s/overlays/aws/, azure/, gcp/  EKS, AKS and GKE: workload identity, ExternalSecret, ingress, managed services
sign-in/               roles, test people and systems, and the two Keycloak realms made from them
examples/              request bodies used in this README
frontend/              Order Operations web UI (React, Vite, TanStack Query, Tailwind)
  src/api/             typed client for the routes above, response types
  src/pages/           overview, orders, order detail, place order, issue agent, reviews, dead letters, messaging
  src/components/      layout, saga timeline, decision card, badges, shared UI pieces
  src/lib/             saga and status helpers, synthetic order scenarios, formatting
  nginx/               nginx config: SPA fallback, security headers
  e2e/                 browser tests of the whole stack with sign-in (Playwright)
  Dockerfile           Node build stage, unprivileged nginx runtime on port 8080
```

## Built with AI assistance

Every command output and every number in this README (test counts aside) was produced by running the code in this repository locally on the synthetic data, except where it says otherwise. The Postgres, Redis and Kafka paths were run here against local PostgreSQL 16.16, Redis 7.0.15 and Apache Kafka 3.9.0 servers. The Docker images (API and UI), `docker-compose.yml` and the Kubernetes manifests were not built, started or applied here (no Docker daemon or cluster); `docker compose config` and `kubectl kustomize` were run on them. The web UI was tested with Vitest and jsdom and its requests were checked through the Vite dev proxy against a local API; it was not opened in a browser. No real model API was called.

## License

MIT, see [LICENSE](LICENSE).
