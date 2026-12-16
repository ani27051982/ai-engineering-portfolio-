# Order Saga with a Guarded AI Issue Agent

A personal reference implementation of an event-driven order workflow in TypeScript with an LLM agent inside it. An orchestrated saga takes each order through inventory, payment and shipping, and compensates in reverse order when the order is cancelled. Every state change and its outgoing event are written in one SQLite transaction (transactional outbox). In production mode (`MESSAGE_TRANSPORT=kafka`, what `docker compose up` runs) a relay publishes the outbox to Kafka with an idempotent producer, keyed by order id; each service consumes in its own consumer group and commits offsets only after its SQLite transaction, failed records go through a per-consumer retry topic with backoff and then to a dead-letter topic, and every payload is checked against a versioned JSON Schema on produce and consume. Offline (the default, used by the tests and `npm run demo`) the same outbox, consumers and saga run on a SQLite-backed queue. Consumers are idempotent by message id in both modes, and a W3C `traceparent` in every message header links one order's OpenTelemetry spans across all services. When a step fails or an order needs attention (payment declined, item out of stock, address rejected, a customer note), the saga hands the issue to an "order issue agent": an LLM that classifies the issue and proposes one action as JSON. Code, not the prompt, decides whether that action may run: a zod schema, per-category action allowlists, refund and substitution limits and a confidence threshold, with everything else routed to a human review queue. It runs offline with a deterministic rule-based stand-in for the model, and it is small enough to read in one sitting.

## Architecture

![Architecture: one order from POST /orders through the outbox, broker, services and the issue agent](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    CL["Client"] -->|"POST /orders + Idempotency-Key"| OS["Orders service<br/>order + saga state + first command<br/>in one SQLite transaction"]
    OS --> OB[("Outbox table")]
    OB --> RL["Outbox relay<br/>schema check, send (acks=all,<br/>idempotent), then mark"]
    RL -->|"key = order id<br/>headers: message-id, type,<br/>schema-version, traceparent"| K[("Kafka topics<br/>*.commands, saga.replies<br/>(SQLite queue offline)")]
    K --> C["Consumer group per service<br/>auto-commit off, commit after<br/>the SQLite tx, dedupe by message id"]
    C -->|"handler failed"| RT[("consumer.retry topics<br/>attempt, not-before time")]
    RT -->|"retry group, same handler"| C
    C -->|"attempts used up or poison"| DLT[("dead-letters topic<br/>error and origin in headers")]
    DLT --> REC["Dead-letter recorder<br/>dead_letters table"]
    REC -->|"StepDeadLettered"| OB
    C --> INV["Inventory<br/>reserve / release"]
    C --> PAY["Payments<br/>authorize / void"]
    C --> SHP["Shipping<br/>address check, label"]
    C --> SG["Saga orchestrator<br/>state machine, compensations"]
    C --> AG["Order issue agent"]
    INV & PAY & SHP & AG -->|"replies via their own outbox writes"| OB
    SG -->|"ResolveIssue"| AG
    AG --> LLM["LLM: stand-in, OpenAI or Anthropic<br/>called once per issue"]
    LLM --> GR{"Guardrails in code<br/>schema, allowlist, limits,<br/>confidence"}
    GR -->|"in policy"| DEC["IssueDecided"]
    GR -->|"malformed or out of policy"| HR["Human review queue<br/>GET /reviews"]
    HR -->|"POST /reviews/:id/resolve"| SG
    DEC --> SG
```

</details>

### Saga states

| State | Meaning | Leaves on |
|-------|---------|-----------|
| `RESERVING_INVENTORY` | waiting for inventory | `InventoryReserved`, `StockShortage` |
| `AUTHORIZING_PAYMENT` | waiting for the card processor | `PaymentAuthorized`, `PaymentDeclined` |
| `CREATING_SHIPMENT` | waiting for shipping | `ShipmentCreated`, `AddressRejected` |
| `RESOLVING_ISSUE` | waiting for the agent's guarded decision | `IssueDecided` |
| `AWAITING_HUMAN` | decision escalated; a review is open | `ReviewResolved` |
| `AWAITING_CUSTOMER` | the agent asked the customer for information (order on hold) | none in this project |
| `COMPENSATING` | undoing completed steps, newest first | `PaymentVoided`, `InventoryReleased` |
| `COMPLETED`, `CANCELLED` | final | |

The four waiting states from `RESERVING_INVENTORY` to `RESOLVING_ISSUE` also leave on `StepDeadLettered`, which starts compensation.

## Design decisions

* **Outbox in the same transaction, broker treated as external.** A service handler writes its state change, its outgoing messages and the `processed_messages` row for the incoming message in one SQLite transaction, so either all of it happens or none of it does. The relay publishes first and marks the outbox row second; a crash in between publishes the same message id again, which is the classic at-least-once outbox, and consumers absorb it.
* **Kafka is the transport, not a side channel.** With `MESSAGE_TRANSPORT=kafka` every command and reply of the saga travels over Kafka; there is no other path between the services. The SQLite queue stays as the offline transport so the tests, the demo and a plain `npm start` need no broker. Both run the same `Consumer` class, outbox and saga; only receiving, acknowledging and retrying differ. Details in [Kafka design](#kafka-design).
* **Two layers of idempotency.** Transport: each consumer records the message ids it has handled and skips repeats. Business: `POST /orders` maps an `Idempotency-Key` to the order it created and the request body hash, so a retry returns the same order (200 with `idempotent-replayed: true`) and a different body under the same key is a 409. On top of both, the saga ignores replies that do not match its current state and logs them as `ignored`.
* **Retries with a dead end.** On Kafka, a failed record goes to the consumer's retry topic and then to the dead-letter topic (see [Kafka design](#kafka-design)). On the SQLite queue, `receive` leases a message for the visibility timeout; a crashed consumer's message reappears when the lease runs out. A failed handler is retried after `base * 2^(attempt-1)` milliseconds, half fixed and half random (equal jitter), capped. After the last attempt the message moves to `dead_letters`, and if it was a saga command the same transaction tells the saga (`StepDeadLettered`) so the order compensates instead of waiting forever.
* **Compensation in reverse.** The saga keeps a stack of completed steps. Cancelling pops it: void the payment authorization, then release the inventory reservation, each waiting for its reply before the next.
* **The agent proposes, code decides.** The model returns `{category, action, rationale, confidence, customer_message, substitute_sku?}`. The guardrails reject anything that fails the zod schema, a category that does not fit the trigger, an action outside the category's allowlist, a second payment retry, a refund above `AGENT_REFUND_LIMIT_CENTS`, a substitution that was not offered, is out of stock or costs the shop more than `AGENT_SUBSTITUTION_LIMIT_CENTS`, and any decision with confidence below `AGENT_CONFIDENCE_THRESHOLD`. Every rejection becomes `escalate_to_human` with a fixed, safe customer message and a review in the queue; the model's proposal is kept for the reviewer.
* **One model call per issue, auditable and replay-safe.** Issue ids are derived from saga state (`<order>-issue-<n>`). The raw model output is stored by issue id right after the call, and the guarded decision is stored by issue id and emitted through the outbox. A repeated `ResolveIssue` returns the stored decision; a crash between the call and the commit reuses the stored output. The decision, including what the model proposed and which guardrails fired, is part of the order's timeline.
* **Human decisions go through the same path.** A reviewer may pick only an action that the category allows (escalation excluded), and a substitution must name an offered SKU. The resolution is written with an outbox event in one transaction and reaches the saga like any other reply.
* **Explicit trace propagation.** There is no global context manager: each span gets its parent context passed in, and a consumer rebuilds its parent from the message's `traceparent`. The HTTP request, every relay publish, every consumer, the agent decision and the LLM call of one order form a single trace (asserted by a test with the in-memory exporter). A reviewer's `POST /reviews/:id/resolve` starts its own trace.
* **One process, separate tables.** All services run in one Node process and share one SQLite file, but each touches only its own tables (`orders`/`saga_*`, `inv_*`, `pay_*`, `ship_*`, `agent_*`) and they communicate only through messages. On Kafka each service already has its own consumer group, so moving a service out would mean giving it its own database; the message flow would stay the same.
* **Deterministic simulators.** The card processor, address validator and carrier are rule-based so every path can be reproduced: payment tokens choose the outcome, postal code `00000` makes the carrier label service fail on every attempt.

## Kafka design

Kafka is the production transport (`MESSAGE_TRANSPORT=kafka`, set by `docker-compose.yml`). The offline default is the SQLite queue, so tests and `npm run demo` need no broker. The client is kafkajs 2.2.4, imported lazily: the SQLite path never loads it.

**Kafka paths in this repository were tested with an in-memory fake client (`InMemoryKafka`) and with a fake kafkajs object for the adapter. They have not been run against a live broker here: there is no broker or Docker daemon in the environment this was written in. The integration tests in `tests/kafka.integration.test.ts` and `docker-compose.yml` were written but not run.**

### Topics, keys and consumer groups

Every topic has 3 partitions (`KAFKA_PARTITIONS`) and every record's key is the order id, so all messages for one order land on one partition, in the order the outbox wrote them. Group ids carry the prefix `order-saga.` (`KAFKA_GROUP_PREFIX`); topic names take an optional `KAFKA_TOPIC_PREFIX`.

| Topic | Message types | Consumer group |
|-------|---------------|----------------|
| `inventory.commands` | `ReserveInventory`, `ReleaseInventory` | `order-saga.inventory` |
| `payments.commands` | `AuthorizePayment`, `VoidPayment` | `order-saga.payments` |
| `shipping.commands` | `CreateShipment` | `order-saga.shipping` |
| `agent.commands` | `ResolveIssue` | `order-saga.issue-agent` |
| `saga.replies` | `InventoryReserved`, `StockShortage`, `InventoryReleased`, `PaymentAuthorized`, `PaymentDeclined`, `PaymentVoided`, `ShipmentCreated`, `AddressRejected`, `IssueDecided`, `ReviewResolved`, `StepDeadLettered` | `order-saga.saga` |
| `<consumer>.retry` (5 topics: `inventory`, `payments`, `shipping`, `issue-agent`, `saga`) | failed records of that consumer | `order-saga.<consumer>.retry` |
| `dead-letters` (`KAFKA_DEAD_LETTER_TOPIC`) | records out of attempts, and poison records | `order-saga.dead-letter-recorder` |

The producer uses kafkajs' Java-compatible partitioner (murmur2), so a key maps to the same partition as with Java or librdkafka clients. Topics are created by the app's admin client when missing (`KAFKA_CREATE_TOPICS=true`, the default) or by the `kafka-init` step in Compose; broker-side auto-creation is off so a misspelled topic fails instead of appearing.

### Ordering

Within one order, commands to a service and replies to the saga are read in the order they were written, because they share a key and therefore a partition, and each consumer handles one record at a time per partition. The saga does not depend on ordering for correctness anyway: it sends one command per step and waits for its reply, and it ignores replies that do not match its state. Across orders there is no ordering, and partitions are processed in parallel.

A record that goes through a retry topic leaves its partition: later records of the same order on the main topic are not held back while it waits. For this saga that is safe, because the saga never has two commands for the same service in flight for one order. A design where it mattered would need blocking retries in the partition instead.

### Producer: idempotent, acks=all, mark after ack

The outbox relay reads unpublished rows in order, checks each payload against its JSON Schema, sends the batch with `acks: -1` (all in-sync replicas) through a producer created with `idempotent: true` and `maxInFlightRequests: 1`, and marks the rows published in one SQLite transaction only after the send resolves. The idempotent producer stops broker-side duplicates and reordering when the client retries a send whose acknowledgement was lost. It does not cover a crash between the ack and marking the rows: the next relay pass sends the same message ids again, and consumers drop them (below). kafkajs logs a warning that a bounded producer retry count can weaken its exactly-once guarantee; `KAFKA_PRODUCER_RETRIES` (default 5) is bounded on purpose so a broker outage reaches the relay, which keeps the rows and retries with backoff.

Headers on every record:

| Header | Content |
|--------|---------|
| `message-id` | outbox message id (UUID), the dedupe key |
| `message-type` | for example `ReserveInventory` |
| `schema-version` | `1` today |
| `traceparent` | W3C trace context of the publish span |
| `order-id`, `causation-id` | correlation |
| `content-type` | `application/json` |

### Consumers: commit after the SQLite transaction

Each consumer group runs with `autoCommit: false`. For each record the consumer opens a span from the `traceparent` header, validates the payload, and runs the handler. The handler's state change, its outgoing outbox rows and the `processed_messages` row for the message id are one SQLite transaction. Only after that transaction commits does the consumer call `commitOffsets` with the next offset. If the process dies before the commit, Kafka redelivers the record to the group, the consumer finds the message id in `processed_messages` and skips it. So delivery is at least once, and the effect on each service's state is once per message id: effectively once, without Kafka transactions. Kafka transactions would not help here because the state lives in SQLite, not in Kafka; the outbox plus the dedupe table is what makes the write and the "already handled" mark atomic. The one external side effect, the model call in the issue agent, is cached by issue id for the same reason.

### Retries and dead letters

When a handler fails, the consumer writes the record to its own retry topic with `x-attempt`, `x-retry-at` (now plus backoff: after the n-th failed delivery, `BROKER_BACKOFF_BASE_MS * 2^(n-1)` capped at `BROKER_BACKOFF_MAX_MS`, half fixed and half random), `x-last-error` and the original topic, partition and offset, and then commits the original offset. The retry group waits until `x-retry-at` (heartbeats keep the group alive) and runs the same handler with the same dedupe. After `BROKER_MAX_ATTEMPTS` deliveries the record goes to `dead-letters` with these headers added:

`x-error`, `x-attempts`, `x-original-topic`, `x-original-partition`, `x-original-offset`, `x-consumer-group`, `x-dead-lettered-at`, `x-poison`

The offset is committed only after the retry or dead-letter record is acknowledged by the broker; if that send fails, nothing is committed and the original record is delivered again. The dead-letter recorder group stores each dead letter in the `dead_letters` table and, when it was a saga command, writes `StepDeadLettered` to the outbox in the same transaction, so the saga compensates instead of waiting. It deduplicates by the dead-letter record's own topic, partition and offset. `GET /dead-letters` lists them and `POST /dead-letters/:id/replay` produces the original record again, once.

Poison records skip the retries: a record with no `message-id`, a value that is not JSON, an unknown message type, an unsupported schema version or a payload that fails its schema goes straight to `dead-letters` with `x-poison: true`. The relay applies the same check before producing; a row that fails it is sent to `dead-letters` with `x-error` "rejected on produce: ..." instead of to its topic.

### Schemas and evolution

The zod schemas in `src/messaging/schemas.ts` are the source of truth. `npm run schemas` writes one JSON Schema per message type and version to `schemas/` (17 files, for example `schemas/ReserveInventory.v1.json`, each with `$id`, `x-topic` and `x-schema-version`). The version travels in the `schema-version` header. Objects are open (unknown fields are kept), so adding an optional field is a compatible change that stays version 1 and old consumers ignore it. A breaking change gets a new version: add a `v2` schema, deploy consumers that accept both, then switch producers. A consumer that sees a version it does not know dead-letters the record as poison instead of guessing.

### Metrics and lag

`GET /messaging/stats` returns per consumer `processed`, `duplicates`, `retried`, `deadLettered` and `poison`, the relay's `pending`, `published`, `sendErrors` and `rejectedOnProduce`, the dead-letter recorder's counts, and for each of the 11 consumer groups the lag per partition (high watermark minus committed offset, read with the admin client). `GET /health` adds `transport` and `queueDepth`, which on Kafka is the total lag (null when the broker cannot be reached). Every publish and consume is also a span in the order's trace.

### When the broker is down

The HTTP API keeps accepting orders: they are written to SQLite with their outbox rows, and the relay retries with backoff and counts `sendErrors`. Consumers reconnect in the background, and `start()` does not wait for the broker. In a local run with `KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:1` (a closed port, no broker), the server started listening immediately, `POST /orders` returned 201 with status `processing`, `/health` returned `"transport":"kafka"`, `"queueDepth":null` and `"outboxPending":1`, and each of the 11 consumer groups logged a "connect ECONNREFUSED 127.0.0.1:1; retrying" line. When the broker comes back, the outbox drains in order and consumers resume from their committed offsets.

On shutdown (SIGINT or SIGTERM) the server closes HTTP, stops the relay loop, lets every consumer finish and commit the record in hand, runs a last relay pass (up to 10 seconds, rows that do not make it stay in the outbox), and disconnects the producer and admin client.

### Message on the wire

The first record on `inventory.commands` from a local run of `npm run demo -- --kafka-memory` (the demo on the in-memory fake, with 3 partitions per topic):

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

The rest of that run's output: the same final states as the SQLite demo (COMPLETED 5, CANCELLED 2, AWAITING_CUSTOMER 1), and

```
relay: published 75, send errors 0; dead-letter recorder: recorded 1; consumer lag after drain: 0
records per topic: agent.commands 7, dead-letters 1, inventory.commands 13, inventory.retry 0, issue-agent.retry 0, payments.commands 10, payments.retry 0, saga.replies 38, saga.retry 0, shipping.commands 7, shipping.retry 3
```

### Running it on Kafka

```bash
docker compose up --build          # broker, topic creation, then the app on :3000 with MESSAGE_TRANSPORT=kafka
docker compose --profile demo run --rm demo     # the 8-order demo against the same broker

# or from the host against the Compose broker (listener on localhost:9094)
MESSAGE_TRANSPORT=kafka KAFKA_BOOTSTRAP_SERVERS=localhost:9094 npm run demo
npm run build && MESSAGE_TRANSPORT=kafka KAFKA_BOOTSTRAP_SERVERS=localhost:9094 npm start

# the demo on the in-memory fake, no broker needed
npm run demo -- --kafka-memory
```

On a real broker the demo uses a fresh topic prefix and group prefix per run (`demo-<id>.`) so reruns do not mix. None of the Compose or real-broker commands above were run here.

## Quick start

Requires Node.js 22 or later (`node:sqlite` is built in; Node prints an experimental warning for it).

```bash
npm ci
npm test              # 76 tests, offline (3 more need a Kafka broker and are skipped)
npm run demo          # 8 synthetic orders on the SQLite queue, prints each order's timeline
npm run demo -- --kafka-memory   # the same demo on the Kafka transport with the in-memory fake client
npm run build && npm start     # HTTP API on http://localhost:3000, data in data/orders.db
docker compose up --build      # Kafka mode: broker, topic creation and the app (not run here)
```

`npm run dev` starts the server from source with tsx. No API key is needed: without one the issue agent uses the rule-based stand-in.

### The demo

`npm run demo` places eight orders through the HTTP API in process, runs the workers until the queue is empty (on Kafka: until the outbox is empty and every consumer group's lag is 0), lets a reviewer approve the one held decision, and prints each timeline (`>` sent by the saga, `<` received). The demo uses 4 delivery attempts instead of 5 to keep it short. Excerpts from a local run on the synthetic catalog:

```
Agent: stub (rule-based stand-in (not a model))
Transport: SQLite queue

== 2. Payment declined, processor down ==
order ord-29147770  status cancelled  saga CANCELLED  total $149.00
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
  customer message draft: "We could not process the payment for order ord-29147770, so we have cancelled it. You have not been charged."
  cancel reason: cancelled by agent: cancel_and_refund

== 7. Substitution over the value limit (human review) ==
order ord-11e62bc8  status completed  saga COMPLETED  total $219.00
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
  < ShipmentCreated    tracking LTS775713AAF6

== 8. Carrier outage (dead letter) ==
order ord-196e5836  status cancelled  saga CANCELLED  total $189.00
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
time to drain (includes retry backoff waits): 606 ms

== Messaging ==
inventory    processed 13, duplicates 0, retried 0, dead-lettered 0, poison 0
payments     processed 10, duplicates 0, retried 0, dead-lettered 0, poison 0
shipping     processed 6, duplicates 0, retried 3, dead-lettered 1, poison 0
issue-agent  processed 7, duplicates 0, retried 0, dead-lettered 0, poison 0
saga         processed 38, duplicates 0, retried 0, dead-lettered 0, poison 0
```

`npm run demo -- --kafka-memory` runs the same orders through the Kafka transport (outbox relay, consumer groups, retry and dead-letter topics) on the in-memory fake client. In a local run it reached the same final states, agent calls, reviews and per-consumer counters as above; it recorded 179 spans instead of 177 (the carrier-outage order's trace had 25 instead of 23) and drained in 619 ms. Its Kafka-specific output is in [Message on the wire](#message-on-the-wire). With `MESSAGE_TRANSPORT=kafka` and `KAFKA_BOOTSTRAP_SERVERS` set, `npm run demo` runs against a real broker instead (not run here).

The other orders: the happy path completes; partial stock (3 stoves ordered, 2 in stock) is accepted as `ship_partial` and the total drops from $147.00 to $98.00; an out-of-stock headlamp is replaced with an approved substitute at the original price; an invalid postal code after payment puts the order on hold with `request_customer_info`; a delivery-instruction note is classified as `delivery_instruction` and the saga proceeds. Order 7's trace has fewer spans because the reviewer's request starts its own trace.

### Fault injection

`npx tsx scripts/demo.ts --chaos` enqueues 25 percent of messages twice and fails 25 percent of handler runs before they start (seeded). The final states are the same as without faults. From one local run (the counts vary between runs because retries wait on the real clock):

```
final states: COMPLETED 5, CANCELLED 2, AWAITING_CUSTOMER 1
agent model calls: 7, decisions: 7
dead letters: CreateShipment after 4 attempts, CreateShipment after 4 attempts
duplicate deliveries skipped: 24, failed deliveries retried or dead-lettered: 32
```

The second dead letter is the duplicated copy of the same failing command: dead letters are recorded per delivery, and the saga ignores the second `StepDeadLettered` because the order is no longer in a waiting state.

`--chaos` also works with `--kafka-memory`. Over four local runs, three ended in the same final states as above; in one, a `StockShortage` reply to the saga failed its injected faults on all 4 attempts and was dead-lettered, and that order stayed in `RESERVING_INVENTORY`. A dead-lettered saga reply has no automatic follow-up (only dead-lettered commands notify the saga); it shows in `GET /dead-letters` and is put back with `POST /dead-letters/:id/replay`. With 25 percent of handler runs failing and 4 attempts, about 1 delivery in 256 is dead-lettered, so this is expected to happen now and then under the injected faults.

### Place an order over HTTP

With the server running (`npm start`), from the project directory. `examples/` holds the request bodies.

```bash
curl -s localhost:3000/health
# {"status":"ok","transport":"sqlite","agent":{"provider":"stub","model":"rule-based stand-in (not a model)"},"queueDepth":0,"outboxPending":0,"deadLetters":0,"openReviews":0}

curl -s -X POST localhost:3000/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: qs-1' -d @examples/partial-stock.json
# {"orderId":"ord-a668dc36","status":"processing","traceId":"081b602b022e621c62f532d1b8f905b0"}

# same key, same body: the same order, not a new one
curl -s -i -X POST localhost:3000/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: qs-1' -d @examples/partial-stock.json
# HTTP/1.1 200 OK
# idempotent-replayed: true
# {"orderId":"ord-a668dc36","status":"processing","traceId":"081b602b022e621c62f532d1b8f905b0"}

# same key, different body
curl -s -X POST localhost:3000/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: qs-1' -d @examples/happy-path.json
# {"error":"Idempotency-Key was already used with a different request body","orderId":"ord-a668dc36"}   (HTTP 409)

curl -s localhost:3000/orders/ord-a668dc36
```

Excerpt of the order view from that run: status, saga state, and the agent decision from the timeline. The timeline has ten entries, from `ReserveInventory` to `ShipmentCreated`.

```json
{
  "id": "ord-a668dc36",
  "status": "completed",
  "totalCents": 9800,
  "lines": [{"sku": "STOVE-MINI", "quantity": 2, "unitPriceCents": 4900}],
  "traceId": "081b602b022e621c62f532d1b8f905b0",
  "saga": {"state": "COMPLETED", "completedSteps": ["inventory", "payment"], "pendingIssueId": null,
           "paymentAttempts": 1, "paymentRetries": 0, "trackingNumber": "LTS743221169B", "cancelReason": null},
  "timeline": [
    {
      "at": "2026-12-16T03:29:03.207Z",
      "direction": "in",
      "type": "IssueDecided",
      "state": "RESOLVING_ISSUE",
      "detail": {
        "issueId": "ord-a668dc36-issue-1",
        "category": "stock_shortage",
        "proposedAction": "ship_partial",
        "action": "ship_partial",
        "outcome": "accepted",
        "reasons": [],
        "confidence": 0.78,
        "rationale": "Part of the order is available; ship it and refund the rest.",
        "customerMessage": "Part of order ord-a668dc36 is out of stock. We are shipping what we have and will not charge you for the missing items.",
        "provider": "stub",
        "refundCents": 4900
      }
    }
  ]
}
```

### Human review queue

A card flagged as suspected fraud is escalated by the agent itself; the reviewer may choose only from the category's allowlist.

```bash
curl -s -X POST localhost:3000/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: qs-2' -d @examples/suspected-fraud.json
curl -s localhost:3000/reviews
# {"reviews":[{"id":"rev-9dabe70e","issueId":"ord-26810bab-issue-1","orderId":"ord-26810bab","trigger":"payment_declined",
#   "category":"payment_declined","proposedAction":"escalate_to_human","reasons":["agent_escalated"],
#   "allowedActions":["retry_payment","request_customer_info","cancel_and_refund"],"status":"open",...}]}

curl -s -X POST localhost:3000/reviews/rev-9dabe70e/resolve -H 'Content-Type: application/json' \
  -d '{"action": "ship_partial", "reviewer": "ops-sam"}'
# {"error":"action must be one of: retry_payment, request_customer_info, cancel_and_refund"}   (HTTP 400)

curl -s -X POST localhost:3000/reviews/rev-9dabe70e/resolve -H 'Content-Type: application/json' \
  -d '{"action": "cancel_and_refund", "reviewer": "ops-sam", "note": "card flagged by issuer"}'
```

The order then ends `CANCELLED` with `cancelReason` "cancelled by reviewer ops-sam: cancel_and_refund", and its timeline reads `ReserveInventory InventoryReserved AuthorizePayment PaymentDeclined ResolveIssue IssueDecided ReviewResolved ReleaseInventory InventoryReleased` (no payment to void, because it was declined).

### Dead letters

```bash
curl -s -X POST localhost:3000/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: qs-3' -d @examples/carrier-outage.json
curl -s localhost:3000/dead-letters
# {"deadLetters":[{"id":1,"topic":"shipping.commands","type":"CreateShipment","attempts":5,
#   "lastError":"carrier label service unavailable","replayedAt":null,...}]}
```

After five failed deliveries the order is `CANCELLED` ("step failed: CreateShipment was dead-lettered") with the payment voided before the inventory is released. `POST /dead-letters/1/replay` puts the message back on its topic once; the saga ignores a late reply for an order it already cancelled.

`GET /messaging/stats` after that order, from a local run (SQLite transport, `npm start`); the shipping consumer failed four times and dead-lettered on the fifth:

```
{"transport":"sqlite","consumers":[
  {"name":"inventory","topic":"inventory.commands","processed":2,"duplicates":0,"retried":0,"deadLettered":0,"poison":0},
  {"name":"payments","topic":"payments.commands","processed":2,"duplicates":0,"retried":0,"deadLettered":0,"poison":0},
  {"name":"shipping","topic":"shipping.commands","processed":0,"duplicates":0,"retried":4,"deadLettered":1,"poison":0},
  {"name":"issue-agent","topic":"agent.commands","processed":0,"duplicates":0,"retried":0,"deadLettered":0,"poison":0},
  {"name":"saga","topic":"saga.replies","processed":5,"duplicates":0,"retried":0,"deadLettered":0,"poison":0}],
 "relay":{"pending":0},
 "lag":[{"group":"inventory","topic":"inventory.commands","lag":0,"partitions":[]}, ...]}
```

The same order on the Kafka transport with the in-memory fake (a local run of a short script around the test helper `makeKafkaSystem`) gave the same consumer counters, plus `"relay":{"pending":0,"published":10,"sendErrors":0,"rejectedOnProduce":0}`, `"deadLetterRecorder":{"recorded":1,"duplicates":0}` and 11 lag entries, all on partition 1 because every record had the same order id as key, for example:

```
{"group":"order-saga.shipping.retry","topic":"shipping.retry","lag":0,"partitions":[
  {"partition":0,"committed":-1,"high":0,"lag":0},{"partition":1,"committed":4,"high":4,"lag":0},{"partition":2,"committed":-1,"high":0,"lag":0}]}
```

(`committed: -1` means the group has not committed on that partition yet.)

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

### Docker

```bash
docker compose up --build                       # Kafka (apache/kafka:3.9.0, single-node KRaft), topic creation, app
docker compose --profile demo run --rm demo     # the demo against that broker

docker build -t order-saga-ai .                 # the image alone, SQLite transport
docker run -p 3000:3000 order-saga-ai
```

`docker-compose.yml` runs three services: `kafka` (KRaft broker and controller in one node, broker auto-creation off, listener `kafka:9092` inside Compose and `localhost:9094` from the host), `kafka-init` (a one-shot `kafka-topics.sh --create --if-not-exists` for the 11 topics with 3 partitions each) and `app` (`MESSAGE_TRANSPORT=kafka`, `KAFKA_BOOTSTRAP_SERVERS=kafka:9092`, `KAFKA_CREATE_TOPICS=false`, started after the topics exist). The image runs as the non-root `node` user, keeps the database in `/app/data` and has a health check on `/health`. Neither the image nor the Compose file was built or run in the environment this project was written in (no Docker daemon).

## API

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/orders` | `{customerId, lines[{sku, quantity}], paymentToken, shippingAddress, note?}` with an `Idempotency-Key` header. 201 new, 200 replay (`idempotent-replayed: true`), 409 key reused with another body, 400 invalid |
| GET | `/orders/:id` | status, lines, total, trace id, saga state and the full timeline including agent decisions and ignored replies |
| GET | `/reviews?status=open\|resolved\|all` | human review queue (default `open`), with the actions a reviewer may choose |
| POST | `/reviews/:id/resolve` | `{action, reviewer, note?, substituteSku?}`; 400 action not allowed, 404 unknown, 409 already resolved |
| GET | `/dead-letters` | dead-lettered deliveries with attempts and last error |
| POST | `/dead-letters/:id/replay` | put a dead letter back on its topic once; 409 if already replayed |
| GET | `/messaging/stats` | per consumer processed, duplicates, retried, dead-lettered and poison counts; relay counters; consumer lag per group (on Kafka per partition) |
| GET | `/health` | transport, agent provider, queue depth (on Kafka: total consumer lag, null if the broker is unreachable), unpublished outbox rows, dead letters, open reviews |

Every request accepts an incoming W3C `traceparent` header and continues that trace.

Payment tokens for the simulated processor: `tok_ok` (any unlisted token) authorizes, `tok_processor_flaky` declines once then authorizes, `tok_processor_down` always declines with `processor_unavailable`, `tok_insufficient_funds`, `tok_suspected_fraud`. Catalog SKUs and stock are in `src/catalog.ts`.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `PORT`, `HOST` | `3000`, `0.0.0.0` | HTTP listener |
| `DB_PATH` | `data/orders.db` | SQLite file (gitignored) |
| `POLL_INTERVAL_MS` | `50` | worker loop interval |
| `TRACE_CONSOLE` | unset | `true` prints finished spans with the console exporter |
| `LLM_PROVIDER` | anthropic if its key is set, else openai if its key is set, else `stub` | `stub`, `openai` or `anthropic` |
| `ANTHROPIC_API_KEY`, `ANTHROPIC_MODEL` | unset, `claude-sonnet-5-5` | Anthropic Messages API |
| `OPENAI_API_KEY`, `OPENAI_MODEL`, `OPENAI_BASE_URL` | unset, `gpt-4o-mini`, `https://api.openai.com/v1` | OpenAI Chat Completions |
| `LLM_TIMEOUT_MS` | `20000` | per-call timeout; a timeout escalates to a human |
| `AGENT_CONFIDENCE_THRESHOLD` | `0.7` | below this, decisions go to the review queue |
| `AGENT_REFUND_LIMIT_CENTS` | `25000` | largest refund or credit the agent may decide alone |
| `AGENT_SUBSTITUTION_LIMIT_CENTS` | `2000` | largest price difference the shop absorbs on a substitution |
| `AGENT_MAX_PAYMENT_RETRIES` | `1` | payment retries the agent may request |
| `MESSAGE_TRANSPORT` | `sqlite` | `sqlite` (offline queue in the database) or `kafka` |
| `BROKER_MAX_ATTEMPTS` | `5` | deliveries before a message is dead-lettered (both transports) |
| `BROKER_VISIBILITY_TIMEOUT_MS` | `30000` | lease on a received message (SQLite queue only) |
| `BROKER_BACKOFF_BASE_MS`, `BROKER_BACKOFF_MAX_MS` | `100`, `5000` | retry backoff (both transports; on Kafka it sets `x-retry-at`) |
| `KAFKA_BOOTSTRAP_SERVERS` | unset | comma-separated `host:port` list; required when `MESSAGE_TRANSPORT=kafka` |
| `KAFKA_CLIENT_ID` | `order-saga-ai` | client id sent to the broker |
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
npm test
```

79 tests in 10 files (vitest): 76 run offline and need nothing; the 3 in `kafka.integration.test.ts` need a Kafka broker and are skipped unless `KAFKA_BOOTSTRAP_SERVERS` is set. A local `npm test` run reports `Test Files 9 passed | 1 skipped (10)` and `Tests 76 passed | 3 skipped (79)`. Most tests use a manual clock instead of sleeps; the Kafka transport tests run on the system clock with backoff shortened to milliseconds.

* `broker.test.ts` (7): delivery and ack, redelivery after the visibility timeout, backoff bounds with jitter, retry scheduling, dead-lettering with the hook in the same transaction, replay, duplicate injection.
* `reliability.test.ts` (7): a handler that fails mid-transaction leaves neither the state change nor the event; events survive a crash before the relay runs; a crash between publish and mark republishes and the effect still happens once; every message delivered twice still reserves, charges and ships once; a consumer crash recovers after the lease; five orders reach the same final states under 30 percent duplicates and transient failures; a step that keeps failing is dead-lettered and compensated in reverse.
* `saga.test.ts` (11): happy path, payment retry, retry then cancel with inventory released, insufficient funds on hold, partial shipment, substitution, invalid address on hold, note then proceed, fraud cancelled by a reviewer, void before release on a reviewer's cancel, stale replies ignored.
* `guardrails.test.ts` (13): in-policy acceptance, action outside the allowlist, unknown action and category, wrong category for the trigger, refund limit, partial-shipment refund value, substitution checks, retry limit, low confidence, malformed and schema-invalid output and provider errors, fenced JSON, the agent's own escalation, and the stand-in's classifications.
* `agent.test.ts` (6): decision caching by issue id, stored model output reused after a crash, provider failure escalates, an out-of-policy decision is never executed, reviewer approval of an over-limit substitution, low-confidence note resumed by a reviewer.
* `tracing.test.ts` (2): traceparent round trip and rejection of malformed headers; one order's HTTP, relay, consumer, agent and LLM spans form one trace with the expected parent links (in-memory exporter).
* `api.test.ts` (6): idempotent create and replay, 409, 400s, order view with the agent decision, review queue endpoints, dead-letter endpoints, health (all through `fastify.inject`).
* `adapters.test.ts` (5): OpenAI and Anthropic request shape and response parsing with a stubbed `fetch`, HTTP errors and refusals, provider selection, settings from the environment.
* `kafka.test.ts` (19), all on the in-memory fake client or a fake kafkajs object:
  * fake client (3): same key goes to one partition in order; offsets are committed only on request and uncommitted records are redelivered to the next group member; partitions are split between members and handed over when one leaves.
  * codec and schemas (3): message to record (key, value, headers) and back; poison detection (missing headers, bad JSON, unknown type, unknown version, invalid payload); the committed `schemas/` files equal what the code generates.
  * relay (3): rows are marked only after the broker ack and orders are still accepted while the broker is down; a crash between ack and mark resends the same message id and the consumer applies it once; a payload that fails its schema is parked on the dead-letter topic on produce.
  * saga over Kafka (6): seven scenarios reach the same final states as on the SQLite queue, with each order on one partition; retry topic with `x-attempt` 2 and 3, then a dead letter with error and origin headers, compensation and replay over HTTP; a poison record goes straight to the dead-letter topic and the saga compensates; an offset is committed only after the handler's transaction, and a restart before the commit redelivers with the effect applied once; no commit when the retry record cannot be produced; `/messaging/stats` and `/health` on both transports.
  * kafkajs adapter (3): idempotent producer with `acks: -1`, key, value and headers; consumer with auto-commit off, Buffer header decoding, explicit offset commits and admin offset mapping; kafkajs is loaded only on demand.
  * settings (1): SQLite is the default and `kafka` requires bootstrap servers.
* `kafka.integration.test.ts` (3, skipped without a broker): several orders to their final states with keys, partitions and headers read back from `saga.replies`; a failing command and a poison record dead-lettered and both orders compensated; redelivery after a restart without commit, applied once. Each run uses its own topic and group prefix (`it-<run id>-...`), creates its topics with the admin client, and fails within about 20 seconds when no broker answers.

Run the integration tests against a broker on localhost:9092 (for example the CI service container `apache/kafka:3.9.0`, or `docker compose up kafka` with `localhost:9094`):

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:kafka
```

They were not run against a live broker here. Without the variable, `npm run test:kafka` reports 3 skipped; with `KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:1` (nothing listening) a local run failed in about 10 seconds with a kafkajs connection error instead of hanging.

`npm run build` type-checks and compiles `src` and `scripts`; `npm run typecheck` also covers the tests. `npm run schemas` regenerates `schemas/` from the zod schemas.

## Project structure

```
src/
  main.ts              server entry point: HTTP API plus the worker loop
  server.ts            Fastify routes and the request span hooks
  system.ts            wires the services, transport, relay and consumers; tick, drain, start, messaging stats
  config.ts            settings from environment variables, including the transport and Kafka settings
  db.ts                SQLite schema, transactions with savepoints, clocks
  tracing.ts           tracer provider, traceparent inject and extract, span helpers
  catalog.ts           synthetic product catalog
  contracts.ts         topics and message payload types
  messaging/
    broker.ts          SQLite queue: lease, ack, backoff with jitter, dead letters, fault injection
    outbox.ts          outbox writer and relay
    consumer.ts        idempotent consumer with one transaction per message, per-consumer counters
    schemas.ts         message types, topics and versioned zod schemas; validation on produce and consume
    kafka/
      client.ts        the small producer, consumer and admin interface the transport uses
      kafkajs.ts       that interface on kafkajs (idempotent producer, manual commits, admin offsets)
      memory.ts        in-memory fake: partitions by key, consumer groups, commits, redelivery
      codec.ts         message to record and back: key, JSON value, headers, poison detection
      transport.ts     outbox relay, consumer groups, retry and dead-letter topics, recorder, lag, drain
  services/
    orders.ts          order creation with Idempotency-Key, order view
    saga.ts            saga orchestrator: state machine, issues, compensations, timeline
    inventory.ts       reservations
    payments.ts        simulated card processor
    shipping.ts        address validation, simulated carrier
  agent/
    policy.ts          categories, allowlists, zod schema, guardrails
    providers.ts       prompt, rule-based stand-in, OpenAI and Anthropic adapters
    service.ts         issue agent consumer, call and decision cache, review queue
scripts/demo.ts        synthetic orders and their timelines (--chaos, --kafka-memory, or a real broker)
scripts/gen-schemas.ts writes schemas/ from the zod schemas
schemas/               JSON Schema per message type and version (17 files, v1)
docker-compose.yml     Kafka (KRaft), topic creation, app in Kafka mode, demo profile
examples/              request bodies used in this README
tests/                 vitest suite
```

## Built with AI assistance

This project was developed with Claude Code as an AI coding assistant. Every command output and every number in this README was produced by running the code in this repository locally on the sample data, except where it says otherwise. The Kafka paths were tested only with the in-memory fake client and a fake kafkajs object; the integration tests, the Docker image and `docker-compose.yml` were not run here.

## License

MIT, see [LICENSE](LICENSE).
