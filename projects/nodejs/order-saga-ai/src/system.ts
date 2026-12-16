import { randomUUID } from "node:crypto";
import type { SpanExporter } from "@opentelemetry/sdk-trace-base";
import { IssueAgent } from "./agent/service.js";
import { createProvider, type LlmProvider } from "./agent/providers.js";
import { loadSettings, type Settings } from "./config.js";
import { TOPICS } from "./contracts.js";
import { ManualClock, openDb, systemClock, type Clock, type Db } from "./db.js";
import { Broker, type FaultInjection } from "./messaging/broker.js";
import { Consumer } from "./messaging/consumer.js";
import { OutboxRelay } from "./messaging/outbox.js";
import { InventoryService } from "./services/inventory.js";
import { OrdersService } from "./services/orders.js";
import { PaymentsService } from "./services/payments.js";
import { SagaOrchestrator } from "./services/saga.js";
import { ShippingService } from "./services/shipping.js";
import { createTelemetry, type Telemetry } from "./tracing.js";

export interface SystemOptions {
  settings?: Settings;
  db?: Db;
  clock?: Clock;
  provider?: LlmProvider;
  faults?: FaultInjection;
  exporter?: SpanExporter;
  stockOverrides?: Record<string, number>;
}

/** Wires every service, the broker, the outbox relay and the consumers into one process. */
export class OrderSystem {
  readonly settings: Settings;
  readonly db: Db;
  readonly clock: Clock;
  readonly telemetry: Telemetry;
  readonly broker: Broker;
  readonly relay: OutboxRelay;
  readonly saga: SagaOrchestrator;
  readonly orders: OrdersService;
  readonly inventory: InventoryService;
  readonly payments: PaymentsService;
  readonly shipping: ShippingService;
  readonly agent: IssueAgent;
  readonly consumers: Consumer[];
  private timer: NodeJS.Timeout | null = null;
  private running = false;

  constructor(options: SystemOptions = {}) {
    this.settings = options.settings ?? loadSettings();
    this.db = options.db ?? openDb(this.settings.dbPath);
    this.clock = options.clock ?? systemClock;
    this.telemetry = createTelemetry({ exporter: options.exporter, console: this.settings.traceConsole });
    const tracer = this.telemetry.tracer;

    this.broker = new Broker(this.db, this.clock, this.settings.broker, options.faults);
    this.broker.onDeadLetter((delivery, error) => {
      // A dead-lettered command would leave its saga waiting forever; tell the saga so it can compensate.
      if (delivery.topic === TOPICS.saga || !delivery.headers.orderId) return null;
      return {
        messageId: randomUUID(),
        topic: TOPICS.saga,
        type: "StepDeadLettered",
        payload: { orderId: delivery.headers.orderId, commandType: delivery.type, error },
        headers: { orderId: delivery.headers.orderId, traceparent: delivery.headers.traceparent },
      };
    });
    this.relay = new OutboxRelay(this.db, this.broker, tracer, this.clock);

    this.saga = new SagaOrchestrator(this.db, this.clock);
    this.orders = new OrdersService(this.db, this.clock, this.saga);
    this.inventory = new InventoryService(this.db);
    this.inventory.seed(options.stockOverrides);
    this.payments = new PaymentsService(this.db, this.clock);
    this.shipping = new ShippingService(this.db, this.clock);
    this.agent = new IssueAgent(this.db, this.clock, tracer, options.provider ?? createProvider(this.settings), this.settings.policy);

    const deps = { db: this.db, broker: this.broker, tracer, clock: this.clock };
    this.consumers = [
      new Consumer("inventory", TOPICS.inventory, this.inventory.handler, deps),
      new Consumer("payments", TOPICS.payments, this.payments.handler, deps),
      new Consumer("shipping", TOPICS.shipping, this.shipping.handler, deps),
      new Consumer("issue-agent", TOPICS.agent, this.agent.handler, deps),
      new Consumer("saga", TOPICS.saga, this.saga.handler, deps),
    ];
  }

  /** One polling round: relay the outbox, then let each consumer drain what is visible. Returns units of work done. */
  async tick(maxPerConsumer = 100): Promise<number> {
    let work = this.relay.runOnce();
    for (const consumer of this.consumers) {
      for (let i = 0; i < maxPerConsumer && (await consumer.processOne()); i++) work++;
    }
    return work;
  }

  /**
   * Runs until the outbox and the queue are empty. Messages waiting on a retry backoff are reached
   * by moving a ManualClock forward, or by sleeping with the system clock.
   */
  async drain(maxRounds = 10_000): Promise<void> {
    for (let round = 0; round < maxRounds; round++) {
      const work = await this.tick();
      if (work > 0) continue;
      const next = this.broker.nextAvailableAt();
      if (next === null && this.relay.pending() === 0) return;
      if (next === null) continue;
      if (this.clock instanceof ManualClock) this.clock.set(next);
      else await new Promise((r) => setTimeout(r, Math.min(1000, Math.max(1, next - this.clock.now()))));
    }
    throw new Error(`system did not go idle within ${maxRounds} rounds`);
  }

  /** Background polling loop for the server. */
  start(intervalMs = this.settings.pollIntervalMs): void {
    const loop = async () => {
      if (this.running) return;
      this.running = true;
      try {
        while ((await this.tick()) > 0) {
          /* keep going while there is work */
        }
      } catch (err) {
        console.error("worker loop error", err);
      } finally {
        this.running = false;
      }
    };
    this.timer = setInterval(() => void loop(), intervalMs);
  }

  async stop(): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    while (this.running) await new Promise((r) => setTimeout(r, 5));
    await this.telemetry.provider.shutdown();
  }
}
