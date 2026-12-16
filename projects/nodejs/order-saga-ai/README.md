# Order Saga with a Guarded AI Issue Agent

A personal reference implementation of an event-driven order workflow in TypeScript with an LLM agent inside it. An orchestrated saga takes each order through inventory, payment and shipping, and compensates in reverse order when the order is cancelled. Every state change and its outgoing event are written in one SQLite transaction (transactional outbox), a relay publishes them to a SQLite-backed queue with at-least-once delivery, consumers are idempotent by message id, failed deliveries are retried with exponential backoff and jitter and then dead-lettered, and a W3C `traceparent` in every message header links one order's OpenTelemetry spans across all services. When a step fails or an order needs attention (payment declined, item out of stock, address rejected, a customer note), the saga hands the issue to an "order issue agent": an LLM that classifies the issue and proposes one action as JSON. Code, not the prompt, decides whether that action may run: a zod schema, per-category action allowlists, refund and substitution limits and a confidence threshold, with everything else routed to a human review queue. It runs offline with a deterministic rule-based stand-in for the model, and it is small enough to read in one sitting.

## Architecture

![Architecture: one order from POST /orders through the outbox, broker, services and the issue agent](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    CL["Client"] -->|"POST /orders + Idempotency-Key"| OS["Orders service<br/>order + saga state + first command<br/>in one SQLite transaction"]
    OS --> OB[("Outbox table")]
    OB --> RL["Outbox relay<br/>publish, then mark"]
    RL -->|"traceparent in headers"| Q[("SQLite queue<br/>visibility timeout,<br/>backoff with jitter")]
    Q -->|"5 failed deliveries"| DL[("Dead letters")]
    DL -->|"StepDeadLettered"| SG
    Q --> C["Idempotent consumers<br/>processed_messages"]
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
* **Two layers of idempotency.** Transport: each consumer records the message ids it has handled and skips repeats. Business: `POST /orders` maps an `Idempotency-Key` to the order it created and the request body hash, so a retry returns the same order (200 with `idempotent-replayed: true`) and a different body under the same key is a 409. On top of both, the saga ignores replies that do not match its current state and logs them as `ignored`.
* **Retries with a dead end.** `receive` leases a message for the visibility timeout; a crashed consumer's message reappears when the lease runs out. A failed handler is retried after `base * 2^(attempt-1)` milliseconds, half fixed and half random (equal jitter), capped. After the last attempt the message moves to `dead_letters`, and if it was a saga command the same transaction tells the saga (`StepDeadLettered`) so the order compensates instead of waiting forever.
* **Compensation in reverse.** The saga keeps a stack of completed steps. Cancelling pops it: void the payment authorization, then release the inventory reservation, each waiting for its reply before the next.
* **The agent proposes, code decides.** The model returns `{category, action, rationale, confidence, customer_message, substitute_sku?}`. The guardrails reject anything that fails the zod schema, a category that does not fit the trigger, an action outside the category's allowlist, a second payment retry, a refund above `AGENT_REFUND_LIMIT_CENTS`, a substitution that was not offered, is out of stock or costs the shop more than `AGENT_SUBSTITUTION_LIMIT_CENTS`, and any decision with confidence below `AGENT_CONFIDENCE_THRESHOLD`. Every rejection becomes `escalate_to_human` with a fixed, safe customer message and a review in the queue; the model's proposal is kept for the reviewer.
* **One model call per issue, auditable and replay-safe.** Issue ids are derived from saga state (`<order>-issue-<n>`). The raw model output is stored by issue id right after the call, and the guarded decision is stored by issue id and emitted through the outbox. A repeated `ResolveIssue` returns the stored decision; a crash between the call and the commit reuses the stored output. The decision, including what the model proposed and which guardrails fired, is part of the order's timeline.
* **Human decisions go through the same path.** A reviewer may pick only an action that the category allows (escalation excluded), and a substitution must name an offered SKU. The resolution is written with an outbox event in one transaction and reaches the saga like any other reply.
* **Explicit trace propagation.** There is no global context manager: each span gets its parent context passed in, and a consumer rebuilds its parent from the message's `traceparent`. The HTTP request, every relay publish, every consumer, the agent decision and the LLM call of one order form a single trace (asserted by a test with the in-memory exporter). A reviewer's `POST /reviews/:id/resolve` starts its own trace.
* **One process, separate tables.** All services run in one Node process and share one SQLite file, but each touches only its own tables (`orders`/`saga_*`, `inv_*`, `pay_*`, `ship_*`, `agent_*`) and they communicate only through messages. Moving a service out would mean giving it its own database and a real broker; the code paths would stay the same.
* **Deterministic simulators.** The card processor, address validator and carrier are rule-based so every path can be reproduced: payment tokens choose the outcome, postal code `00000` makes the carrier label service fail on every attempt.

## Quick start

Requires Node.js 22 or later (`node:sqlite` is built in; Node prints an experimental warning for it).

```bash
npm ci
npm test              # 57 tests, offline
npm run demo          # 8 synthetic orders, prints each order's timeline
npm run build && npm start     # HTTP API on http://localhost:3000, data in data/orders.db
```

`npm run dev` starts the server from source with tsx. No API key is needed: without one the issue agent uses the rule-based stand-in.

### The demo

`npm run demo` places eight orders through the HTTP API in process, runs the workers until the queue is empty, lets a reviewer approve the one held decision, and prints each timeline (`>` sent by the saga, `<` received). The demo uses 4 delivery attempts instead of 5 to keep it short. Excerpts from a local run on the synthetic catalog:

```
Agent: stub (rule-based stand-in (not a model))

== 2. Payment declined, processor down ==
order ord-fb5d3bed  status cancelled  saga CANCELLED  total $149.00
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
  customer message draft: "We could not process the payment for order ord-fb5d3bed, so we have cancelled it. You have not been charged."
  cancel reason: cancelled by agent: cancel_and_refund

== 7. Substitution over the value limit (human review) ==
order ord-af334ebb  status completed  saga COMPLETED  total $219.00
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
  < ShipmentCreated    tracking LTS722838F8F1

== 8. Carrier outage (dead letter) ==
order ord-9203c3aa  status cancelled  saga CANCELLED  total $189.00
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
time to drain (includes retry backoff waits): 561 ms
```

The other orders: the happy path completes; partial stock (3 stoves ordered, 2 in stock) is accepted as `ship_partial` and the total drops from $147.00 to $98.00; an out-of-stock headlamp is replaced with an approved substitute at the original price; an invalid postal code after payment puts the order on hold with `request_customer_info`; a delivery-instruction note is classified as `delivery_instruction` and the saga proceeds. Order 7's trace has fewer spans because the reviewer's request starts its own trace.

### Fault injection

`npx tsx scripts/demo.ts --chaos` enqueues 25 percent of messages twice and fails 25 percent of handler runs before they start (seeded). The final states are the same as without faults. From one local run (the counts vary between runs because retries wait on the real clock):

```
final states: COMPLETED 5, CANCELLED 2, AWAITING_CUSTOMER 1
agent model calls: 7, decisions: 7
dead letters: CreateShipment after 4 attempts, CreateShipment after 4 attempts
duplicate deliveries skipped: 21, failed deliveries retried or dead-lettered: 34
```

The second dead letter is the duplicated copy of the same failing command: dead letters are recorded per delivery, and the saga ignores the second `StepDeadLettered` because the order is no longer in a waiting state.

### Place an order over HTTP

With the server running (`npm start`), from the project directory. `examples/` holds the request bodies.

```bash
curl -s localhost:3000/health
# {"status":"ok","agent":{"provider":"stub","model":"rule-based stand-in (not a model)"},"queueDepth":0,"outboxPending":0,"deadLetters":0,"openReviews":0}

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
docker build -t order-saga-ai .
docker run -p 3000:3000 order-saga-ai
```

The image runs as the non-root `node` user, keeps the database in `/app/data` and has a health check on `/health`. The Dockerfile was not built in the environment this project was written in.

## API

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/orders` | `{customerId, lines[{sku, quantity}], paymentToken, shippingAddress, note?}` with an `Idempotency-Key` header. 201 new, 200 replay (`idempotent-replayed: true`), 409 key reused with another body, 400 invalid |
| GET | `/orders/:id` | status, lines, total, trace id, saga state and the full timeline including agent decisions and ignored replies |
| GET | `/reviews?status=open\|resolved\|all` | human review queue (default `open`), with the actions a reviewer may choose |
| POST | `/reviews/:id/resolve` | `{action, reviewer, note?, substituteSku?}`; 400 action not allowed, 404 unknown, 409 already resolved |
| GET | `/dead-letters` | dead-lettered deliveries with attempts and last error |
| POST | `/dead-letters/:id/replay` | put a dead letter back on its topic once; 409 if already replayed |
| GET | `/health` | agent provider, queue depth, unpublished outbox rows, dead letters, open reviews |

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
| `BROKER_MAX_ATTEMPTS` | `5` | deliveries before a message is dead-lettered |
| `BROKER_VISIBILITY_TIMEOUT_MS` | `30000` | lease on a received message |
| `BROKER_BACKOFF_BASE_MS`, `BROKER_BACKOFF_MAX_MS` | `100`, `5000` | retry backoff |

## Tests

```bash
npm test
```

57 tests (vitest, offline, a manual clock instead of sleeps) in 8 files:

* `broker.test.ts` (7): delivery and ack, redelivery after the visibility timeout, backoff bounds with jitter, retry scheduling, dead-lettering with the hook in the same transaction, replay, duplicate injection.
* `reliability.test.ts` (7): a handler that fails mid-transaction leaves neither the state change nor the event; events survive a crash before the relay runs; a crash between publish and mark republishes and the effect still happens once; every message delivered twice still reserves, charges and ships once; a consumer crash recovers after the lease; five orders reach the same final states under 30 percent duplicates and transient failures; a step that keeps failing is dead-lettered and compensated in reverse.
* `saga.test.ts` (11): happy path, payment retry, retry then cancel with inventory released, insufficient funds on hold, partial shipment, substitution, invalid address on hold, note then proceed, fraud cancelled by a reviewer, void before release on a reviewer's cancel, stale replies ignored.
* `guardrails.test.ts` (13): in-policy acceptance, action outside the allowlist, unknown action and category, wrong category for the trigger, refund limit, partial-shipment refund value, substitution checks, retry limit, low confidence, malformed and schema-invalid output and provider errors, fenced JSON, the agent's own escalation, and the stand-in's classifications.
* `agent.test.ts` (6): decision caching by issue id, stored model output reused after a crash, provider failure escalates, an out-of-policy decision is never executed, reviewer approval of an over-limit substitution, low-confidence note resumed by a reviewer.
* `tracing.test.ts` (2): traceparent round trip and rejection of malformed headers; one order's HTTP, relay, consumer, agent and LLM spans form one trace with the expected parent links (in-memory exporter).
* `api.test.ts` (6): idempotent create and replay, 409, 400s, order view with the agent decision, review queue endpoints, dead-letter endpoints, health (all through `fastify.inject`).
* `adapters.test.ts` (5): OpenAI and Anthropic request shape and response parsing with a stubbed `fetch`, HTTP errors and refusals, provider selection, settings from the environment.

`npm run build` type-checks and compiles `src` and `scripts`; `npm run typecheck` also covers the tests.

## Project structure

```
src/
  main.ts              server entry point: HTTP API plus the worker loop
  server.ts            Fastify routes and the request span hooks
  system.ts            wires the services, broker, relay and consumers; tick, drain, start
  config.ts            settings from environment variables
  db.ts                SQLite schema, transactions with savepoints, clocks
  tracing.ts           tracer provider, traceparent inject and extract, span helpers
  catalog.ts           synthetic product catalog
  contracts.ts         topics and message payload types
  messaging/
    broker.ts          SQLite queue: lease, ack, backoff with jitter, dead letters, fault injection
    outbox.ts          outbox writer and relay
    consumer.ts        idempotent consumer with one transaction per message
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
scripts/demo.ts        synthetic orders and their timelines
examples/              request bodies used in this README
tests/                 vitest suite
```

## Built with AI assistance

This project was developed with Claude Code as an AI coding assistant. Every command and every number in this README was produced by running the code in this repository locally on the sample data.

## License

MIT, see [LICENSE](LICENSE).
