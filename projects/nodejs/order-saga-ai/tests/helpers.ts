import { ROOT_CONTEXT } from "@opentelemetry/api";
import { InMemorySpanExporter } from "@opentelemetry/sdk-trace-base";
import type { LlmProvider } from "../src/agent/providers.js";
import { loadSettings, type AgentPolicy, type BrokerSettings } from "../src/config.js";
import type { Address, IssueContext } from "../src/contracts.js";
import { ManualClock, openDb } from "../src/db.js";
import type { FaultInjection } from "../src/messaging/broker.js";
import type { CreateOrderInput } from "../src/services/orders.js";
import { OrderSystem } from "../src/system.js";

export const ADDRESS: Address = { name: "Robin Vale", street: "12 Alder Way", city: "Portland", postalCode: "97201", country: "US" };

export function makeSystem(
  options: {
    policy?: Partial<AgentPolicy>;
    broker?: Partial<BrokerSettings>;
    provider?: LlmProvider;
    faults?: FaultInjection;
    stockOverrides?: Record<string, number>;
  } = {},
) {
  const settings = loadSettings({});
  settings.dbPath = ":memory:";
  settings.policy = { ...settings.policy, ...options.policy };
  settings.broker = { ...settings.broker, ...options.broker };
  const exporter = new InMemorySpanExporter();
  const clock = new ManualClock();
  const system = new OrderSystem({
    settings,
    db: openDb(":memory:"),
    clock,
    exporter,
    provider: options.provider,
    faults: options.faults,
    stockOverrides: options.stockOverrides,
  });
  return { system, exporter, clock };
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
export function place(system: OrderSystem, overrides: Partial<CreateOrderInput> = {}, key = `key-${++keySeq}`): string {
  const result = system.orders.createOrder(orderInput(overrides), key, ROOT_CONTEXT);
  if (result.kind === "conflict") throw new Error("unexpected idempotency conflict");
  return result.orderId;
}

export function timelineTypes(system: OrderSystem, orderId: string, direction?: "in" | "out" | "ignored"): string[] {
  return system.orders
    .getOrder(orderId)!
    .timeline.filter((t) => !direction || t.direction === direction)
    .map((t) => t.type);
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
