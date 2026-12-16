import { randomUUID } from "node:crypto";
import type { SpanExporter } from "@opentelemetry/sdk-trace-base";
import { IssueAgent } from "./agent/service.js";
import { createProvider, type LlmProvider } from "./agent/providers.js";
import { loadSettings, type Settings } from "./config.js";
import { TOPICS } from "./contracts.js";
import { ManualClock, openDb, systemClock, type Clock, type Db } from "./db.js";
import { Broker, type Delivery, type FaultInjection } from "./messaging/broker.js";
import { Consumer, type ConsumerStats } from "./messaging/consumer.js";
import type { IncomingRecord, KafkaPort } from "./messaging/kafka/client.js";
import { KafkaTransport, type GroupLag } from "./messaging/kafka/transport.js";
import { OutboxRelay, type OutgoingMessage } from "./messaging/outbox.js";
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
  /** Kafka client to use instead of kafkajs (the in-memory one in tests and the offline demo). */
  kafkaClient?: KafkaPort;
  /** Kafka test hook: skip the offset commit for matching records, as if the process died after the handler. */
  kafkaSkipCommit?: (consumer: string, record: IncomingRecord) => boolean;
  kafkaLog?: (message: string) => void;
}

/**
 * A dead-lettered command would leave its saga waiting forever, so the saga is told and compensates.
 * Replies to the saga itself, and messages without an order id, need no follow-up.
 */
export function deadLetterFollowUp(letter: Pick<Delivery, "topic" | "type" | "headers">, error: string): OutgoingMessage | null {
  if (letter.topic === TOPICS.saga || !letter.headers.orderId) return null;
  return {
    topic: TOPICS.saga,
    type: "StepDeadLettered",
    payload: { orderId: letter.headers.orderId, commandType: letter.type, error },
    headers: { orderId: letter.headers.orderId, traceparent: letter.headers.traceparent },
  };
}

export interface MessagingStats {
  transport: "sqlite" | "kafka";
  consumers: ({ name: string; topic: string } & ConsumerStats)[];
  relay: { pending: number; published?: number; sendErrors?: number; rejectedOnProduce?: number };
  deadLetterRecorder?: { recorded: number; duplicates: number };
  /** Unacknowledged messages per topic (SQLite) or committed offset versus log end per group (Kafka). */
  lag: GroupLag[] | null;
  lagError?: string;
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
  private kafkaTransport: Promise<KafkaTransport> | null = null;
  private readonly options: SystemOptions;

  constructor(options: SystemOptions = {}) {
    this.options = options;
    this.settings = options.settings ?? loadSettings();
    this.db = options.db ?? openDb(this.settings.dbPath);
    this.clock = options.clock ?? systemClock;
    this.telemetry = createTelemetry({ exporter: options.exporter, console: this.settings.traceConsole });
    const tracer = this.telemetry.tracer;

    this.broker = new Broker(this.db, this.clock, this.settings.broker, options.faults);
    this.broker.onDeadLetter((delivery, error) => {
      const follow = deadLetterFollowUp(delivery, error);
      return follow ? { messageId: randomUUID(), ...follow, headers: follow.headers ?? {} } : null;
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

  get transportName(): "sqlite" | "kafka" {
    return this.settings.transport;
  }

  /** The Kafka transport, created on first use (kafkajs is imported only then). */
  kafka(): Promise<KafkaTransport> {
    this.kafkaTransport ??= (async () => {
      let client: KafkaPort | undefined = this.options.kafkaClient;
      if (!client) {
        const { createKafkaJsClient } = await import("./messaging/kafka/kafkajs.js");
        client = await createKafkaJsClient(this.settings.kafka);
      }
      return new KafkaTransport({
        db: this.db,
        clock: this.clock,
        tracer: this.telemetry.tracer,
        client,
        kafka: this.settings.kafka,
        retry: this.settings.broker,
        consumers: this.consumers,
        followUp: deadLetterFollowUp,
        pollIntervalMs: this.settings.pollIntervalMs,
        faults: this.options.faults,
        random: this.broker.random,
        log: this.options.kafkaLog,
        skipCommit: this.options.kafkaSkipCommit,
      });
    })();
    return this.kafkaTransport;
  }

  /** One polling round of the SQLite transport: relay the outbox, then let each consumer drain what is visible. Returns units of work done. */
  async tick(maxPerConsumer = 100): Promise<number> {
    let work = this.relay.runOnce();
    for (const consumer of this.consumers) {
      for (let i = 0; i < maxPerConsumer && (await consumer.processOne()); i++) work++;
    }
    return work;
  }

  /**
   * Runs until the outbox and the queue are empty. With SQLite, messages waiting on a retry backoff
   * are reached by moving a ManualClock forward, or by sleeping with the system clock. With Kafka,
   * starts the transport if needed and waits until every consumer group has caught up.
   */
  async drain(maxRounds = 10_000): Promise<void> {
    if (this.settings.transport === "kafka") return (await this.kafka()).drain();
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

  /** Background delivery for the server: the SQLite polling loop, or the Kafka relay and consumer groups. */
  async start(intervalMs = this.settings.pollIntervalMs): Promise<void> {
    if (this.settings.transport === "kafka") {
      await (await this.kafka()).start();
      return;
    }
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
    if (this.kafkaTransport) await (await this.kafkaTransport).stop();
    await this.telemetry.provider.shutdown();
  }

  /** Puts a dead letter back on its topic once. False if it was already replayed. */
  async replayDeadLetter(id: number): Promise<boolean> {
    if (this.settings.transport === "kafka") return (await this.kafka()).replay(id);
    return this.broker.replayDeadLetter(id);
  }

  async messagingStats(): Promise<MessagingStats> {
    const consumers = this.consumers.map((c) => ({ name: c.name, topic: c.topic, ...c.stats }));
    if (this.settings.transport === "sqlite") {
      return {
        transport: "sqlite",
        consumers,
        relay: { pending: this.relay.pending() },
        lag: this.consumers.map((c) => {
          const depth = this.broker.depth(c.topic);
          return { group: c.name, topic: c.topic, lag: depth, partitions: [] };
        }),
      };
    }
    const kafka = await this.kafka();
    const stats: MessagingStats = {
      transport: "kafka",
      consumers,
      relay: { pending: kafka.pending(), ...kafka.relayStats },
      deadLetterRecorder: { ...kafka.recorderStats },
      lag: null,
    };
    try {
      stats.lag = await kafka.lag(2000);
    } catch (err) {
      stats.lagError = (err as Error).message;
    }
    return stats;
  }

  /** Messages not yet handled: SQLite queue depth, or total consumer lag (null if the broker cannot be asked). */
  async queueDepth(): Promise<number | null> {
    if (this.settings.transport === "sqlite") return this.broker.depth();
    try {
      return (await (await this.kafka()).lag(2000)).reduce((s, g) => s + g.lag, 0);
    } catch {
      return null;
    }
  }
}
