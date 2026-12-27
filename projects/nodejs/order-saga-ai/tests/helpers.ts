// Test helpers that build order systems on SQLite or Kafka, place orders and
// script agent output.
//
// Author: Animesh Kumar Dubey

import { ROOT_CONTEXT } from "@opentelemetry/api";
import { InMemorySpanExporter } from "@opentelemetry/sdk-trace-base";
import type { LlmProvider } from "../src/agent/providers.js";
import { loadSettings, type AgentPolicy, type BrokerSettings, type KafkaSettings } from "../src/config.js";
import type { Address, IssueContext } from "../src/contracts.js";
import type { Cache } from "../src/cache.js";
import { ManualClock, systemClock } from "../src/db.js";
import type { FaultInjection } from "../src/messaging/broker.js";
import type { IncomingRecord, KafkaPort } from "../src/messaging/kafka/client.js";
import { createKafkaJsClient } from "../src/messaging/kafka/kafkajs.js";
import { InMemoryKafka } from "../src/messaging/kafka/memory.js";
import type { CreateOrderInput } from "../src/services/orders.js";
import { SqliteStore } from "../src/store/sqlite.js";
import { StoreUnavailable, type Store } from "../src/store/types.js";
import { OrderSystem } from "../src/system.js";

/**
 * The Kafka security settings from the environment (KAFKA_SECURITY_PROTOCOL, KAFKA_SASL_*,
 * KAFKA_SSL_CA_LOCATION), so the broker tests also run against a SASL_SSL listener. Empty by default.
 */
export function kafkaSecurityEnv(): Record<string, string | undefined> {
  const keys = ["KAFKA_SECURITY_PROTOCOL", "KAFKA_SASL_MECHANISM", "KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD", "KAFKA_SSL_CA_LOCATION"];
  return Object.fromEntries(keys.filter((k) => process.env[k]).map((k) => [k, process.env[k]]));
}

export const ADDRESS: Address = { name: "Robin Vale", street: "12 Alder Way", city: "Portland", postalCode: "97201", country: "US" };

/** A system on the database queue with a manual clock; SQLite in memory unless a store is passed. */
export async function makeSystem(
  options: {
    policy?: Partial<AgentPolicy>;
    broker?: Partial<BrokerSettings>;
    provider?: LlmProvider;
    faults?: FaultInjection;
    stockOverrides?: Record<string, number>;
    store?: Store;
    cache?: Cache;
  } = {},
) {
  const settings = loadSettings({});
  settings.dbPath = ":memory:";
  settings.policy = { ...settings.policy, ...options.policy };
  settings.broker = { ...settings.broker, ...options.broker };
  const exporter = new InMemorySpanExporter();
  const clock = new ManualClock();
  const system = await OrderSystem.create({
    settings,
    store: options.store ?? SqliteStore.open(":memory:"),
    cache: options.cache,
    clock,
    exporter,
    provider: options.provider,
    faults: options.faults,
    stockOverrides: options.stockOverrides,
  });
  return { system, exporter, clock };
}

/**
 * A system on the Kafka transport. Uses the in-memory client unless one is passed, the real clock
 * (consumers run concurrently) and short backoffs so retries finish in milliseconds.
 */
export async function makeKafkaSystem(
  options: {
    client?: KafkaPort;
    store?: Store;
    cache?: Cache;
    broker?: Partial<BrokerSettings>;
    kafka?: Partial<ReturnType<typeof loadSettings>["kafka"]>;
    provider?: LlmProvider;
    faults?: FaultInjection;
    skipCommit?: (consumer: string, record: IncomingRecord) => boolean;
    log?: (message: string) => void;
  } = {},
) {
  const settings = loadSettings({});
  settings.dbPath = ":memory:";
  settings.transport = "kafka";
  settings.pollIntervalMs = 5;
  settings.broker = { ...settings.broker, backoffBaseMs: 2, backoffMaxMs: 10, ...options.broker };
  settings.kafka = { ...settings.kafka, bootstrapServers: ["in-memory"], ...options.kafka };
  const client = options.client ?? new InMemoryKafka();
  const exporter = new InMemorySpanExporter();
  const logs: string[] = [];
  const system = await OrderSystem.create({
    settings,
    store: options.store ?? SqliteStore.open(":memory:"),
    cache: options.cache,
    clock: systemClock,
    exporter,
    provider: options.provider,
    faults: options.faults,
    kafkaClient: client,
    kafkaSkipCommit: options.skipCommit,
    kafkaLog: options.log ?? ((m) => logs.push(m)),
  });
  return { system, exporter, client, logs, settings };
}

/** A store whose every call fails while it is down, as when the server refuses connections. */
export function breakable(inner: Store = SqliteStore.open(":memory:")) {
  const control = { down: false, refused: 0 };
  const check = () => {
    if (!control.down) return;
    control.refused++;
    throw new StoreUnavailable(new Error("connect ECONNREFUSED 127.0.0.1:5432"));
  };
  const guard = <T extends object>(target: T): T =>
    new Proxy(target, {
      get(t, name) {
        const value = Reflect.get(t, name, t) as unknown;
        if (typeof value === "function") {
          return async (...args: unknown[]) => {
            check();
            return (value as (...a: unknown[]) => unknown).apply(t, args);
          };
        }
        return typeof value === "object" && value !== null && name !== "db" ? guard(value) : value;
      },
    });
  return { control, store: guard(inner) };
}

let keySeq = 0;

export function orderInput(overrides: Partial<CreateOrderInput> = {}): CreateOrderInput {
  return {
    customerId: "cust-001",
    lines: [{ sku: "TENT-2P", quantity: 1 }],
    paymentToken: "tok_ok",
    shippingAddress: ADDRESS,
    ...overrides,
  };
}

/** Places an order straight through the orders service and returns its id. */
export async function place(system: OrderSystem, overrides: Partial<CreateOrderInput> = {}, key = `key-${++keySeq}`): Promise<string> {
  const result = await system.orders.createOrder(orderInput(overrides), key, ROOT_CONTEXT);
  if (result.kind === "conflict" || result.kind === "in_progress") throw new Error(`unexpected idempotency result ${result.kind}`);
  return result.orderId;
}

/** The order view; fails the test if the order does not exist. */
export async function view(system: OrderSystem, orderId: string) {
  const order = await system.orders.getOrder(orderId);
  if (!order) throw new Error(`order ${orderId} not found`);
  return order;
}

export async function sagaState(system: OrderSystem, orderId: string) {
  return (await view(system, orderId)).saga.state;
}

export async function timelineTypes(system: OrderSystem, orderId: string, direction?: "in" | "out" | "ignored"): Promise<string[]> {
  return (await view(system, orderId)).timeline.filter((t) => !direction || t.direction === direction).map((t) => t.type);
}

/** Provider that returns scripted output and counts calls. */
export class ScriptedProvider implements LlmProvider {
  readonly name = "scripted";
  readonly model = "scripted-test-provider";
  calls = 0;
  constructor(private readonly script: (ctx: IssueContext) => string) {}
  async complete(_s: string, _u: string, ctx: IssueContext): Promise<string> {
    this.calls++;
    return this.script(ctx);
  }
}

export function decisionJson(fields: Record<string, unknown>): string {
  return JSON.stringify({ rationale: "test rationale", confidence: 0.9, customer_message: "Hello from the shop.", ...fields });
}

/**
 * Deletes every topic and consumer group whose name starts with the run prefix, so integration
 * runs against a shared broker leave nothing behind. Groups are deleted first, after their members
 * have left; a group that still has a member is reported and skipped.
 */
export async function deleteKafkaRun(settings: KafkaSettings, runPrefix: string): Promise<{ topics: number; groups: number }> {
  const client = await createKafkaJsClient(settings);
  const admin = client.admin();
  await admin.connect();
  try {
    const groups = (await admin.listGroups()).filter((g) => g.startsWith(runPrefix));
    try {
      await admin.deleteGroups(groups);
    } catch (err) {
      console.warn(`could not delete consumer groups for ${runPrefix}: ${(err as Error).message}`);
    }
    const topics = (await admin.listTopics()).filter((t) => t.startsWith(runPrefix));
    await admin.deleteTopics(topics);
    return { topics: topics.length, groups: groups.length };
  } finally {
    await admin.disconnect();
  }
}
