// OrderSystem that wires the store, cache, broker or Kafka, services, agent and
// messaging stats.
//
// Author: Animesh Kumar Dubey

import { randomUUID } from "node:crypto";
import type { SpanExporter } from "@opentelemetry/sdk-trace-base";
import { IssueAgent } from "./agent/service.js";
import { createProvider, type LlmProvider } from "./agent/providers.js";
import type { DatabaseSync } from "node:sqlite";
import { NoCache, RedisCache, type Cache } from "./cache.js";
import { loadSettings, type Settings } from "./config.js";
import { TOPICS } from "./contracts.js";
import { ManualClock, systemClock, type Clock } from "./db.js";
import { Broker, backoffDelay, type Delivery, type FaultInjection } from "./messaging/broker.js";
import { Consumer, type ConsumerStats } from "./messaging/consumer.js";
import type { IncomingRecord, KafkaPort } from "./messaging/kafka/client.js";
import { KafkaTransport, type GroupLag } from "./messaging/kafka/transport.js";
import { OutboxRelay, type OutgoingMessage } from "./messaging/outbox.js";
import { InventoryService } from "./services/inventory.js";
import { OrdersService } from "./services/orders.js";
import { PaymentsService } from "./services/payments.js";
import { SagaOrchestrator } from "./services/saga.js";
import { ShippingService } from "./services/shipping.js";
import type { SqliteStore } from "./store/sqlite.js";
import type { Store } from "./store/types.js";
import { createTelemetry, type Telemetry } from "./tracing.js";

export interface SystemOptions {
  settings?: Settings;
  /** The store to use; by default Postgres when DATABASE_URL is set, else SQLite at DB_PATH. */
  store?: Store;
  /** The cache to use; by default Redis when REDIS_URL is set, else none. */
  cache?: Cache;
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
export function deadLetterFollowUp(letter: Pick<Delivery, "messageId" | "topic" | "type" | "headers">, error: string): OutgoingMessage | null {
  if (letter.topic === TOPICS.saga || !letter.headers.orderId) return null;
  return {
    topic: TOPICS.saga,
    type: "StepDeadLettered",
    payload: { orderId: letter.headers.orderId, commandType: letter.type, messageId: letter.messageId, error },
    headers: { orderId: letter.headers.orderId, traceparent: letter.headers.traceparent },
  };
}

export type ReplayResult = { ok: true } | { ok: false; status: 404 | 409; error: string };

/** Opens the configured store: Postgres (migrated on start) when DATABASE_URL is set, else SQLite. */
export async function openStore(settings: Settings, log?: (message: string) => void): Promise<Store> {
  // Each store is imported only when used, so a Postgres deployment never loads node:sqlite.
  if (!settings.database.url) {
    const { SqliteStore } = await import("./store/sqlite.js");
    return SqliteStore.open(settings.dbPath);
  }
  const { PostgresStore } = await import("./store/postgres.js");
  return PostgresStore.open({
    databaseUrl: settings.database.url,
    ...(settings.database.caCert ? { caCert: settings.database.caCert } : {}),
    poolMax: settings.database.poolMax,
    migrate: settings.database.migrate,
    log,
  });
}

/** Opens the configured cache: Redis when REDIS_URL is set, else a no-op cache. */
export async function openCache(settings: Settings): Promise<Cache> {
  if (!settings.redis.url) return new NoCache();
  return RedisCache.connect({ ...settings.redis, url: settings.redis.url });
}

export interface MessagingStats {
  transport: "queue" | "kafka";
  /** The consumers of this process and their counters; empty in an API process, which runs none. */
  consumers: ({ name: string; topic: string } & ConsumerStats)[];
  relay: { pending: number; published?: number; sendErrors?: number; rejectedOnProduce?: number };
  deadLetterRecorder?: { recorded: number; duplicates: number };
  /** Unacknowledged messages per topic (database queue) or committed offset versus log end per group (Kafka). */
  lag: GroupLag[] | null;
  lagError?: string;
}

/** Wires every service, the broker, the outbox relay and the consumers into one process. */
export class OrderSystem {
  readonly settings: Settings;
  readonly store: Store;
  readonly cache: Cache;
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

  /** Opens the configured store and cache (unless given), seeds the catalog stock and wires everything. */
  static async create(options: SystemOptions = {}): Promise<OrderSystem> {
    const settings = options.settings ?? loadSettings();
    const store = options.store ?? (await openStore(settings));
    const cache = options.cache ?? (await openCache(settings));
    const system = new OrderSystem({ ...options, settings, store, cache });
    await system.inventory.seed(options.stockOverrides);
    return system;
  }

  constructor(options: SystemOptions & { store: Store; cache?: Cache }) {
    this.options = options;
    this.settings = options.settings ?? loadSettings();
    this.store = options.store;
    this.cache = options.cache ?? new NoCache();
    this.clock = options.clock ?? systemClock;
    this.telemetry = createTelemetry({ exporter: options.exporter, console: this.settings.traceConsole });
    const tracer = this.telemetry.tracer;

    this.broker = new Broker(this.store, this.clock, this.settings.broker, options.faults);
    this.broker.onDeadLetter((delivery, error) => {
      const follow = deadLetterFollowUp(delivery, error);
      return follow ? { messageId: randomUUID(), ...follow, headers: follow.headers ?? {} } : null;
    });
    this.relay = new OutboxRelay(this.store, this.broker, tracer, this.clock);

    this.saga = new SagaOrchestrator(this.store, this.clock);
    this.saga.onChange = (orderId) => this.cache.invalidateOrder(orderId);
    this.orders = new OrdersService(this.store, this.clock, this.saga, this.cache);
    this.inventory = new InventoryService(this.store);
    this.payments = new PaymentsService(this.store, this.clock);
    this.shipping = new ShippingService(this.store, this.clock);
    this.agent = new IssueAgent(
      this.store,
      this.clock,
      tracer,
      options.provider ?? createProvider(this.settings),
      this.settings.policy,
      this.cache,
    );

    const deps = { store: this.store, broker: this.broker, tracer, clock: this.clock };
    this.consumers = [
      new Consumer("inventory", TOPICS.inventory, this.inventory.handler, deps),
      new Consumer("payments", TOPICS.payments, this.payments.handler, deps),
      new Consumer("shipping", TOPICS.shipping, this.shipping.handler, deps),
      new Consumer("issue-agent", TOPICS.agent, this.agent.handler, deps),
      new Consumer("saga", TOPICS.saga, this.saga.handler, deps),
    ];
  }

  get transportName(): "queue" | "kafka" {
    return this.settings.transport;
  }

  /** The raw SQLite connection, for tests and inspection; throws on Postgres. */
  get db(): DatabaseSync {
    if (this.store.kind !== "sqlite") throw new Error("system.db is only available on the SQLite store");
    return (this.store as SqliteStore).db;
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
        store: this.store,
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

  /** One polling round of the database queue: relay the outbox, then let each consumer drain what is visible. Returns units of work done. */
  async tick(maxPerConsumer = 100): Promise<number> {
    let work = await this.relay.runOnce();
    for (const consumer of this.consumers) {
      for (let i = 0; i < maxPerConsumer && (await consumer.processOne()); i++) work++;
    }
    return work;
  }

  /**
   * Runs until the outbox and the queue are empty. On the queue, messages waiting on a retry backoff
   * are reached by moving a ManualClock forward, or by sleeping with the system clock. With Kafka,
   * starts the transport if needed and waits until every consumer group has caught up.
   */
  async drain(maxRounds = 10_000): Promise<void> {
    if (this.settings.transport === "kafka") return (await this.kafka()).drain();
    for (let round = 0; round < maxRounds; round++) {
      const work = await this.tick();
      if (work > 0) continue;
      const next = await this.broker.nextAvailableAt();
      if (next === null && (await this.relay.pending()) === 0) return;
      if (next === null) continue;
      if (this.clock instanceof ManualClock) this.clock.set(next);
      else await new Promise((r) => setTimeout(r, Math.min(1000, Math.max(1, next - this.clock.now()))));
    }
    throw new Error(`system did not go idle within ${maxRounds} rounds`);
  }

  /** Background delivery for the server: the database queue polling loop, or the Kafka relay and consumer groups. */
  async start(intervalMs = this.settings.pollIntervalMs): Promise<void> {
    if (this.settings.transport === "kafka") {
      await (await this.kafka()).start();
      return;
    }
    let failures = 0;
    let resumeAt = 0;
    const loop = async () => {
      if (this.running || Date.now() < resumeAt) return;
      this.running = true;
      try {
        while ((await this.tick()) > 0) {
          /* keep going while there is work */
        }
        failures = 0;
      } catch (err) {
        // The database is down, most likely: ask again with backoff instead of on every interval.
        failures++;
        resumeAt = Date.now() + backoffDelay(this.settings.broker, failures, this.broker.random);
        console.error(`worker loop error, retrying: ${(err as Error).message}`);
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

  /** stop(), then close the database pool or file and the Redis connection. */
  async close(): Promise<void> {
    await this.stop();
    await this.cache.close();
    await this.store.close();
  }

  /**
   * Puts a dead letter back on its topic once. A command goes back only while its order still waits
   * for it: run later, it would charge, reserve or ship for an order that has moved on. Should the
   * order move on between this check and the command, the saga undoes the late effect.
   */
  async replayDeadLetter(id: number, by?: string): Promise<ReplayResult> {
    const letter = await this.store.deadLetters.get(id);
    if (!letter) return { ok: false, status: 404, error: "dead letter not found" };
    if (letter.replayedAt === null && letter.topic !== TOPICS.saga) {
      const orderId = String((letter.payload as { orderId?: unknown } | null)?.orderId ?? letter.headers.orderId);
      const saga = await this.saga.load(orderId);
      if (!saga || !(await this.saga.waitsFor(saga, letter.type, letter.messageId))) {
        const why = saga ? `order ${orderId} no longer waits for ${letter.type} (its saga is ${saga.state})` : `there is no order for this ${letter.type}`;
        return { ok: false, status: 409, error: `not replayed: ${why}` };
      }
    }
    const replayed = this.settings.transport === "kafka" ? await (await this.kafka()).replay(id, by) : await this.broker.replayDeadLetter(id, by);
    return replayed ? { ok: true } : { ok: false, status: 409, error: "dead letter already replayed" };
  }

  async messagingStats(): Promise<MessagingStats> {
    // An API process runs neither consumers nor the relay: counters that stay at zero would mislead.
    const working = this.settings.role !== "api";
    const consumers = !working ? [] : this.consumers.map((c) => ({ name: c.name, topic: c.topic, ...c.stats }));
    if (this.settings.transport === "queue") {
      return {
        transport: "queue",
        consumers,
        relay: { pending: await this.relay.pending() },
        lag: await Promise.all(
          this.consumers.map(async (c) => ({ group: c.name, topic: c.topic, lag: await this.broker.depth(c.topic), partitions: [] })),
        ),
      };
    }
    const kafka = await this.kafka();
    const stats: MessagingStats = {
      transport: "kafka",
      consumers,
      relay: { pending: await kafka.pending(), ...(working ? kafka.relayStats : {}) },
      ...(working ? { deadLetterRecorder: { ...kafka.recorderStats } } : {}),
      lag: null,
    };
    try {
      stats.lag = await kafka.lag(2000);
    } catch (err) {
      stats.lagError = (err as Error).message;
    }
    return stats;
  }

  /** Messages not yet handled: database queue depth, or total consumer lag (null if the broker cannot be asked). */
  async queueDepth(): Promise<number | null> {
    if (this.settings.transport === "queue") return this.broker.depth();
    try {
      return (await (await this.kafka()).lag(2000)).reduce((s, g) => s + g.lag, 0);
    } catch {
      return null;
    }
  }
}
