// Author: Animesh Kumar Dubey

/**
 * Places synthetic orders through the HTTP API (in process, via fastify inject), runs the workers
 * until the system is idle, and prints each order's timeline. Uses the offline stand-in agent unless
 * an LLM provider is configured. Pass --chaos to inject duplicate deliveries and transient failures.
 *
 * Transport: the database queue by default. --kafka-memory runs the Kafka transport against the
 * in-process InMemoryKafka; MESSAGE_TRANSPORT=kafka with KAFKA_BOOTSTRAP_SERVERS runs it against a
 * real broker, on topics with a fresh per-run prefix unless KAFKA_TOPIC_PREFIX is set. The demo
 * deletes the topics and consumer groups of a generated prefix when it ends, so reruns leave
 * nothing behind on a shared broker.
 *
 * Store: an in-memory SQLite database by default. With DATABASE_URL the demo runs on Postgres and
 * needs --reset, which empties the application's tables first (stock levels decide the outcomes).
 * With REDIS_URL, idempotency keys, order views and agent decisions also go through Redis, and the
 * keys under REDIS_KEY_PREFIX are deleted first.
 */
import { InMemorySpanExporter } from "@opentelemetry/sdk-trace-base";
import type { GuardedDecision } from "../src/agent/policy.js";
import { RedisCache } from "../src/cache.js";
import { loadSettings } from "../src/config.js";
import { seededRandom } from "../src/messaging/broker.js";
import { createKafkaJsClient } from "../src/messaging/kafka/kafkajs.js";
import { InMemoryKafka } from "../src/messaging/kafka/memory.js";
import { buildServer } from "../src/server.js";
import type { OrderView } from "../src/services/orders.js";
import { PostgresStore } from "../src/store/postgres.js";
import { SqliteStore } from "../src/store/sqlite.js";
import { OrderSystem, openCache } from "../src/system.js";

const chaos = process.argv.includes("--chaos");
const kafkaMemory = process.argv.includes("--kafka-memory");
const settings = loadSettings();
settings.dbPath = process.env.DEMO_DB_PATH ?? ":memory:";
settings.broker.maxAttempts = 4;
const memoryKafka = kafkaMemory ? new InMemoryKafka(settings.kafka.partitions) : undefined;
if (kafkaMemory) settings.transport = "kafka";
let throwawayPrefix: string | null = null;
if (settings.transport === "kafka" && !kafkaMemory && !process.env.KAFKA_TOPIC_PREFIX) {
  // Start from empty topics and fresh consumer groups each run, and delete them at the end.
  const run = Date.now().toString(36);
  throwawayPrefix = `demo-${run}`;
  settings.kafka.topicPrefix = `demo-${run}.`;
  settings.kafka.groupPrefix = `demo-${run}`;
}
const exporter = new InMemorySpanExporter();
let store: SqliteStore | PostgresStore;
if (settings.database.url) {
  if (!process.argv.includes("--reset")) {
    console.error("DATABASE_URL is set: pass --reset to empty the application's tables in that database before the demo.");
    process.exit(2);
  }
  store = await PostgresStore.open({
    databaseUrl: settings.database.url,
    ...(settings.database.caCert ? { caCert: settings.database.caCert } : {}),
  });
  await store.truncateAll();
} else {
  store = SqliteStore.open(settings.dbPath);
}
const cache = await openCache(settings);
if (cache instanceof RedisCache) {
  // --reset was required above for Postgres; keys under the prefix from an earlier run would point at deleted orders.
  const deleted = await cache.clearPrefix();
  if (deleted > 0) console.log(`deleted ${deleted} Redis keys under "${settings.redis.keyPrefix}" left by an earlier run`);
}
const system = await OrderSystem.create({
  settings,
  store,
  cache,
  exporter,
  faults: chaos ? { duplicateRate: 0.25, transientFailureRate: 0.25, random: seededRandom(2026) } : undefined,
  kafkaClient: memoryKafka,
});
const app = buildServer(system);

const address = { name: "Robin Vale", street: "12 Alder Way", city: "Portland", postalCode: "97201", country: "US" };
const scenarios = [
  { label: "Happy path", body: { lines: [{ sku: "TENT-2P", quantity: 1 }, { sku: "BOTTLE-1L", quantity: 2 }] } },
  { label: "Payment declined, processor down", body: { lines: [{ sku: "BAG-20F", quantity: 1 }], paymentToken: "tok_processor_down" } },
  { label: "Partial stock", body: { lines: [{ sku: "STOVE-MINI", quantity: 3 }] } },
  { label: "Out of stock with an approved substitute", body: { lines: [{ sku: "LAMP-150", quantity: 2 }] } },
  { label: "Address problem", body: { lines: [{ sku: "JACKET-M", quantity: 1 }], shippingAddress: { ...address, postalCode: "9720" } } },
  { label: "Customer note", body: { lines: [{ sku: "BOTTLE-1L", quantity: 1 }], note: "Please leave the parcel at the side door" } },
  { label: "Substitution over the value limit (human review)", body: { lines: [{ sku: "PACK-45", quantity: 1 }] } },
  { label: "Carrier outage (dead letter)", body: { lines: [{ sku: "TENT-2P", quantity: 1 }], shippingAddress: { ...address, postalCode: "00000" } } },
];

const usd = (cents: number) => `$${(cents / 100).toFixed(2)}`;

function describe(type: string, detail: Record<string, unknown>): string {
  switch (type) {
    case "AuthorizePayment":
      return `attempt ${detail.attempt}, ${usd(Number(detail.amountCents))}`;
    case "PaymentDeclined":
      return String(detail.declineCode);
    case "ReserveInventory":
      return (detail.lines as { sku: string; quantity: number }[]).map((l) => `${l.quantity} x ${l.sku}`).join(", ");
    case "StockShortage":
      return (detail.shortages as { sku: string; requested: number; available: number }[])
        .map((s) => `${s.sku} requested ${s.requested}, available ${s.available}`)
        .join("; ");
    case "AddressRejected":
      return (detail.problems as string[]).join("; ");
    case "ResolveIssue":
      return String(detail.trigger);
    case "IssueDecided": {
      const d = detail as unknown as GuardedDecision & { proposedAction: string | null };
      const proposed = d.proposedAction && d.proposedAction !== d.action ? `, proposed ${d.proposedAction}` : "";
      const reasons = d.reasons.length ? `, ${d.reasons.join(", ")}` : "";
      return `${d.action} (${d.outcome}${proposed}${reasons}, confidence ${d.confidence ?? "n/a"})`;
    }
    case "ReviewResolved":
      return `${detail.action} by ${detail.reviewer}`;
    case "ShipmentCreated":
      return `tracking ${detail.trackingNumber}`;
    case "StepDeadLettered":
      return `${detail.commandType}: ${detail.error}`;
    default:
      return "";
  }
}

function printOrder(label: string, order: OrderView): void {
  console.log(`\n== ${label} ==`);
  console.log(`order ${order.id}  status ${order.status}  saga ${order.saga.state}  total ${usd(order.totalCents)}`);
  for (const t of order.timeline) {
    const arrow = t.direction === "out" ? ">" : t.direction === "in" ? "<" : "x";
    console.log(`  ${arrow} ${t.type.padEnd(18)} ${describe(t.type, t.detail as Record<string, unknown>)}`.trimEnd());
  }
  const decisions = order.timeline.filter((t) => t.type === "IssueDecided" && t.direction === "in");
  const last = decisions.at(-1)?.detail as { customerMessage?: string } | undefined;
  if (last?.customerMessage) console.log(`  customer message draft: "${last.customerMessage}"`);
  if (order.saga.cancelReason) console.log(`  cancel reason: ${order.saga.cancelReason}`);
}

const transportLabel =
  settings.transport === "queue"
    ? `database queue (${store.kind})`
    : kafkaMemory
      ? `Kafka transport on InMemoryKafka (${settings.kafka.partitions} partitions per topic, not a broker)`
      : `Kafka at ${settings.kafka.bootstrapServers.join(",")}, topic prefix "${settings.kafka.topicPrefix}"`;
console.log(`Agent: ${system.agent.provider.name} (${system.agent.provider.model})${chaos ? "  [chaos: 25% duplicates, 25% transient failures]" : ""}`);
console.log(`Transport: ${transportLabel}`);
console.log(`Store: ${store.kind === "postgres" ? "PostgreSQL (DATABASE_URL)" : "SQLite in memory"}, cache: ${cache.enabled ? "Redis (REDIS_URL)" : "none"}`);

const ids: string[] = [];
for (const [i, s] of scenarios.entries()) {
  const res = await app.inject({
    method: "POST",
    url: "/orders",
    headers: { "idempotency-key": `demo-${i + 1}` },
    payload: { customerId: `cust-${String(i + 1).padStart(3, "0")}`, paymentToken: "tok_ok", shippingAddress: address, ...s.body },
  });
  ids.push(res.json().orderId);
}
// Retrying the first request with the same key returns the same order instead of a new one.
const replay = await app.inject({
  method: "POST",
  url: "/orders",
  headers: { "idempotency-key": "demo-1" },
  payload: { customerId: "cust-001", paymentToken: "tok_ok", shippingAddress: address, ...scenarios[0]!.body },
});

const started = performance.now();
await system.drain();

// A reviewer approves the over-limit substitution that the guardrails held back.
const reviews = (await app.inject({ method: "GET", url: "/reviews" })).json().reviews as { id: string; orderId: string; reasons: string[] }[];
for (const review of reviews.filter((r) => r.reasons.includes("substitution_over_limit"))) {
  await app.inject({
    method: "POST",
    url: `/reviews/${review.id}/resolve`,
    payload: { action: "substitute_item", substituteSku: "PACK-55", reviewer: "ops-sam", note: "approved one-off upgrade" },
  });
}
await system.drain();
const elapsed = performance.now() - started;

const views: OrderView[] = [];
for (const id of ids) views.push((await system.orders.getOrder(id))!);
for (const [i, view] of views.entries()) printOrder(`${i + 1}. ${scenarios[i]!.label}`, view);

const spans = exporter.getFinishedSpans();
const tracesPerOrder = views.map((view) => spans.filter((s) => s.spanContext().traceId === view.traceId).length);
const deadLetters = await system.broker.deadLetters();
const duplicates = spans.filter((s) => s.attributes["messaging.duplicate"] === true).length;
const failedDeliveries = spans.filter((s) => s.attributes["messaging.outcome"] !== undefined).length;

console.log("\n== Summary ==");
console.log(`idempotent replay of demo-1: HTTP ${replay.statusCode}, same order: ${replay.json().orderId === ids[0]}`);
console.log(`final states: ${Object.entries(views.reduce<Record<string, number>>((acc, o) => ({ ...acc, [o.saga.state]: (acc[o.saga.state] ?? 0) + 1 }), {})).map(([k, v]) => `${k} ${v}`).join(", ")}`);
console.log(`reviews opened: ${reviews.length} (${reviews.map((r) => r.reasons.join("+")).join(", ")}), resolved by a reviewer: ${(await system.agent.listReviews("resolved")).length}`);
console.log(`agent model calls: ${system.agent.calls}, decisions: ${await system.store.agent.countDecisions()}`);
console.log(`dead letters: ${deadLetters.map((d) => `${d.type} after ${d.attempts} attempts`).join(", ") || "none"}`);
console.log(`duplicate deliveries skipped: ${duplicates}, failed deliveries retried or dead-lettered: ${failedDeliveries}`);
console.log(`spans recorded: ${spans.length}; spans in each order's trace: ${tracesPerOrder.join(", ")}`);
console.log(`time to drain (includes retry backoff waits): ${Math.round(elapsed)} ms`);

const stats = await system.messagingStats();
console.log("\n== Messaging ==");
for (const c of stats.consumers) {
  console.log(
    `${c.name.padEnd(12)} processed ${c.processed}, duplicates ${c.duplicates}, retried ${c.retried}, dead-lettered ${c.deadLettered}, poison ${c.poison}`,
  );
}
if (stats.transport === "kafka") {
  console.log(
    `relay: published ${stats.relay.published}, send errors ${stats.relay.sendErrors}; dead-letter recorder: recorded ${stats.deadLetterRecorder?.recorded}; consumer lag after drain: ${stats.lag?.reduce((s, g) => s + g.lag, 0) ?? stats.lagError}`,
  );
}
if (memoryKafka) {
  const prefix = settings.kafka.topicPrefix;
  const counts = memoryKafka.topicNames().map((t) => `${t.slice(prefix.length)} ${memoryKafka.records(t).length}`);
  console.log(`records per topic: ${counts.join(", ")}`);
  const sample = memoryKafka.records(`${prefix}inventory.commands`)[0];
  if (sample) {
    console.log("\n== First record on inventory.commands ==");
    console.log(JSON.stringify({ ...sample, value: JSON.parse(sample.value ?? "null") }, null, 2));
  }
  const letter = memoryKafka.records(`${prefix}${settings.kafka.deadLetterTopic}`)[0];
  if (letter) {
    console.log(`\n== First record on ${settings.kafka.deadLetterTopic} (headers) ==`);
    console.log(JSON.stringify(letter.headers, null, 2));
  }
}

if (cache.enabled) {
  const c = cache.stats;
  console.log(
    `redis: order views ${c.orderView.hits} hits / ${c.orderView.misses} misses, decisions ${c.decision.hits} hits / ${c.decision.misses} misses, idempotency keys ${c.idempotency.hits} hits / ${c.idempotency.misses} reserved`,
  );
}

await app.close();
await system.close();

if (throwawayPrefix) {
  const admin = (await createKafkaJsClient(settings.kafka)).admin();
  await admin.connect();
  const groups = (await admin.listGroups()).filter((g) => g.startsWith(throwawayPrefix));
  await admin.deleteGroups(groups).catch((err) => console.error(`could not delete consumer groups: ${(err as Error).message}`));
  const topics = (await admin.listTopics()).filter((t) => t.startsWith(`${throwawayPrefix}.`));
  await admin.deleteTopics(topics);
  await admin.disconnect();
  console.log(`deleted this run's ${topics.length} topics and ${groups.length} consumer groups (prefix ${throwawayPrefix})`);
}
