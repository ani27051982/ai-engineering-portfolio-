import { SpanStatusCode, type Tracer } from "@opentelemetry/api";
import type { BrokerSettings, KafkaSettings } from "../../config.js";
import { json, transaction, type Clock, type Db } from "../../db.js";
import { SpanKind, extractTraceparent, injectTraceparent, startSpan } from "../../tracing.js";
import { backoffDelay, type Delivery, type FaultInjection, type MessageHeaders } from "../broker.js";
import type { Consumer } from "../consumer.js";
import { SimulatedCrash, writeOutbox, type OutgoingMessage } from "../outbox.js";
import { validatePayload, schemaVersion } from "../schemas.js";
import type { AdminPort, ConsumerPort, IncomingRecord, KafkaPort, OutgoingRecord, ProducerPort, TopicBatch, WireHeaders } from "./client.js";
import { H, decodeRecord, encodeMessage, originHeaders, truncate } from "./codec.js";

/** Builds the message that tells the saga a command was dead-lettered; null when nobody needs telling. */
export type DeadLetterFollowUp = (letter: Pick<Delivery, "topic" | "type" | "headers">, error: string) => OutgoingMessage | null;

export interface KafkaTransportDeps {
  db: Db;
  clock: Clock;
  tracer: Tracer;
  client: KafkaPort;
  kafka: KafkaSettings;
  /** Attempts and backoff, shared with the SQLite queue. */
  retry: BrokerSettings;
  consumers: Consumer[];
  followUp: DeadLetterFollowUp;
  pollIntervalMs: number;
  faults?: FaultInjection;
  random?: () => number;
  sleep?: (ms: number) => Promise<void>;
  log?: (message: string) => void;
  /** Test hook: return true to skip the offset commit for a record, as if the process died right after the handler. */
  skipCommit?: (consumer: string, record: IncomingRecord) => boolean;
}

export interface GroupLag {
  group: string;
  topic: string;
  lag: number;
  partitions: { partition: number; committed: number; high: number; lag: number }[];
}

export const RECORDER = "dead-letter-recorder";

const realSleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

async function withTimeout<T>(promise: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`${what} timed out after ${ms} ms`)), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

const nextOffset = (offset: string) => (BigInt(offset) + 1n).toString();

/**
 * Kafka as the saga's transport.
 *
 * Relay: polls the SQLite outbox, validates each payload against its schema, sends the rows with
 * an idempotent producer (acks=all), keyed by order id, and marks them published only after the
 * broker acknowledged them. Delivery is at least once: a crash between ack and mark sends the same
 * message id again.
 *
 * Consumers: one consumer group per service, auto-commit off. A record's offset is committed only
 * after the service's SQLite transaction (state change, processed_messages row, new outbox rows)
 * has committed, or after the record was handed on to the retry or dead-letter topic. A failed
 * record goes to <consumer>.retry with an attempt count and a not-before time; a separate retry
 * group waits for that time and runs the same handler. After the last attempt, or at once for a
 * poison record, it goes to the dead-letter topic. The dead-letter recorder group stores it in
 * dead_letters and, for a command, tells the saga in the same transaction.
 */
export class KafkaTransport {
  readonly relayStats = { published: 0, sendErrors: 0, rejectedOnProduce: 0 };
  readonly recorderStats = { recorded: 0, duplicates: 0 };
  private producer: ProducerPort | null = null;
  private producerConnected = false;
  private admin: Promise<AdminPort> | null = null;
  private runners: Runner[] = [];
  private running = false;
  private started: Promise<void> | null = null;
  private relayLoop: Promise<void> | null = null;
  private relayBusy: Promise<number> | null = null;
  readonly random: () => number;
  readonly sleep: (ms: number) => Promise<void>;

  constructor(readonly deps: KafkaTransportDeps) {
    this.random = deps.random ?? Math.random;
    this.sleep = deps.sleep ?? realSleep;
  }

  // ---------------------------------------------------------------- names

  topic(logical: string): string {
    return `${this.deps.kafka.topicPrefix}${logical}`;
  }

  logical(physical: string): string {
    const prefix = this.deps.kafka.topicPrefix;
    return prefix && physical.startsWith(prefix) ? physical.slice(prefix.length) : physical;
  }

  retryTopic(consumer: string): string {
    return this.topic(`${consumer}.retry`);
  }

  get deadLetterTopic(): string {
    return this.topic(this.deps.kafka.deadLetterTopic);
  }

  group(name: string): string {
    return `${this.deps.kafka.groupPrefix}.${name}`;
  }

  /** Every topic this process produces to or consumes from. */
  topics(): string[] {
    const names = new Set<string>();
    for (const c of this.deps.consumers) {
      names.add(this.topic(c.topic));
      names.add(this.retryTopic(c.name));
    }
    names.add(this.deadLetterTopic);
    return [...names];
  }

  // ---------------------------------------------------------------- lifecycle

  /**
   * Starts the relay and every consumer group and returns at once: connecting, creating missing
   * topics and joining the groups happen in the background and are retried with backoff while the
   * broker is unreachable, so an outage never blocks the HTTP API. Idempotent.
   */
  start(): Promise<void> {
    this.started ??= this.doStart();
    return this.started;
  }

  private async doStart(): Promise<void> {
    this.running = true;
    this.ensureTopics().catch((err) => this.log(`topic creation: ${(err as Error).message}; retrying when the consumers connect`));
    for (const consumer of this.deps.consumers) {
      this.runners.push(new Runner(this, consumer, "main"), new Runner(this, consumer, "retry"));
    }
    this.runners.push(new Runner(this, null, "dead-letters"));
    for (const runner of this.runners) runner.start();
    this.relayLoop = this.runRelayLoop();
  }

  /**
   * Graceful shutdown: stop the relay after its batch in progress is acknowledged, let every
   * consumer finish and commit the record in progress and leave its group, publish what the last
   * handlers wrote to the outbox, then disconnect the producer and the admin client.
   */
  async stop(): Promise<void> {
    if (!this.started) return;
    await this.started.catch(() => undefined);
    this.running = false;
    await this.relayLoop;
    await Promise.all(this.runners.map((r) => r.stop()));
    if (this.producerConnected) {
      await withTimeout(this.relayOnce(), 10_000, "final relay pass").catch((err) =>
        this.log(`${(err as Error).message}; the rows stay in the outbox for the next start`),
      );
      await this.producer?.disconnect();
    }
    await this.admin?.then((a) => a.disconnect()).catch(() => undefined);
    this.producer = null;
    this.producerConnected = false;
    this.admin = null;
    this.runners = [];
    this.started = null;
  }

  private topicsCreated: Promise<void> | null = null;

  /** Creates missing topics (when enabled), once; a failed attempt is retried by the next caller. */
  ensureTopics(): Promise<void> {
    const { kafka } = this.deps;
    if (!kafka.createTopics) return Promise.resolve();
    this.topicsCreated ??= (async () => {
      const admin = await this.adminClient();
      await admin.createTopics(
        this.topics().map((topic) => ({ topic, numPartitions: kafka.partitions, replicationFactor: kafka.replicationFactor })),
      );
    })().catch((err) => {
      this.topicsCreated = null;
      throw err;
    });
    return this.topicsCreated;
  }

  log(message: string): void {
    (this.deps.log ?? ((m: string) => console.error(`[kafka] ${m}`)))(message);
  }

  private adminClient(): Promise<AdminPort> {
    this.admin ??= (async () => {
      const admin = this.deps.client.admin();
      await admin.connect();
      return admin;
    })().catch((err) => {
      this.admin = null;
      throw err;
    });
    return this.admin;
  }

  private async producerClient(): Promise<ProducerPort> {
    if (!this.producer) this.producer = this.deps.client.producer();
    if (!this.producerConnected) {
      await this.producer.connect();
      this.producerConnected = true;
    }
    return this.producer;
  }

  /** Sends records and waits for the broker's acknowledgement of all of them. */
  async send(batches: TopicBatch[]): Promise<void> {
    const producer = await this.producerClient();
    await producer.send(batches);
  }

  // ---------------------------------------------------------------- relay

  private async runRelayLoop(): Promise<void> {
    let failures = 0;
    while (this.running) {
      try {
        const published = await this.relayOnce();
        failures = 0;
        if (published === 0) await this.sleep(this.deps.pollIntervalMs);
      } catch (err) {
        // Broker down or slow: rows stay in the outbox, orders keep being accepted, the relay backs off.
        failures++;
        this.relayStats.sendErrors++;
        this.log(`outbox relay: ${(err as Error).message}; retrying`);
        await this.sleep(backoffDelay(this.deps.retry, failures, this.random));
      }
    }
  }

  /** Publishes one batch of outbox rows. Never runs twice at the same time. */
  relayOnce(options: { limit?: number; crashAfterSend?: boolean } = {}): Promise<number> {
    const previous = this.relayBusy ?? Promise.resolve(0);
    const next = previous.catch(() => 0).then(() => this.publishBatch(options));
    this.relayBusy = next;
    return next;
  }

  private async publishBatch(options: { limit?: number; crashAfterSend?: boolean }): Promise<number> {
    const { db, clock, tracer } = this.deps;
    const rows = db
      .prepare(`SELECT * FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT ?`)
      .all(options.limit ?? 100);
    if (rows.length === 0) return 0;

    const batches = new Map<string, OutgoingRecord[]>();
    const add = (topic: string, record: OutgoingRecord) => {
      if (!batches.has(topic)) batches.set(topic, []);
      batches.get(topic)!.push(record);
    };
    const spans = [];
    for (const row of rows) {
      const type = String(row.type);
      const logicalTopic = String(row.topic);
      const headers = json<MessageHeaders>(row.headers);
      const payload = json<unknown>(row.payload);
      const { span, ctx } = startSpan(tracer, `publish ${type}`, extractTraceparent(headers.traceparent), SpanKind.PRODUCER, {
        "messaging.system": "kafka",
        "messaging.destination.name": this.topic(logicalTopic),
        "messaging.message.id": String(row.message_id),
      });
      spans.push(span);
      const record = encodeMessage({
        messageId: String(row.message_id),
        topic: logicalTopic,
        type,
        payload,
        headers: { ...headers, traceparent: injectTraceparent(ctx) },
      });
      span.setAttribute("messaging.kafka.message.key", record.key);
      const valid = validatePayload(type, schemaVersion(type), payload);
      if (!valid.ok) {
        // A bug in a producer: do not publish it as if it were valid, park it where people look.
        span.setStatus({ code: SpanStatusCode.ERROR, message: valid.error });
        this.relayStats.rejectedOnProduce++;
        add(this.deadLetterTopic, {
          ...record,
          headers: {
            ...record.headers,
            [H.error]: truncate(`rejected on produce: ${valid.error}`),
            [H.attempts]: "0",
            [H.originalTopic]: this.topic(logicalTopic),
            [H.consumerGroup]: "outbox-relay",
            [H.deadLetteredAt]: String(clock.now()),
            [H.poison]: "true",
          },
        });
        continue;
      }
      add(this.topic(logicalTopic), record);
      if (this.random() < (this.deps.faults?.duplicateRate ?? 0)) add(this.topic(logicalTopic), record);
    }

    try {
      await this.send([...batches.entries()].map(([topic, messages]) => ({ topic, messages })));
      if (options.crashAfterSend) throw new SimulatedCrash("relay sent but did not mark the outbox rows");
      transaction(db, () => {
        const mark = db.prepare(`UPDATE outbox SET published_at = ? WHERE id = ?`);
        for (const row of rows) mark.run(clock.now(), Number(row.id));
      });
      this.relayStats.published += rows.length;
      return rows.length;
    } catch (err) {
      for (const span of spans) span.setStatus({ code: SpanStatusCode.ERROR, message: (err as Error).message });
      throw err;
    } finally {
      for (const span of spans) span.end();
    }
  }

  pending(): number {
    const row = this.deps.db.prepare(`SELECT COUNT(*) AS n FROM outbox WHERE published_at IS NULL`).get();
    return Number(row?.n ?? 0);
  }

  // ---------------------------------------------------------------- retry and dead letters

  async sendToRetry(record: IncomingRecord, consumer: string, attempt: number, error: string): Promise<void> {
    const headers: WireHeaders = {
      ...record.headers,
      ...originHeaders(record),
      [H.attempt]: String(attempt),
      [H.retryAt]: String(this.deps.clock.now() + backoffDelay(this.deps.retry, attempt - 1, this.random)),
      [H.lastError]: truncate(error),
    };
    await this.send([{ topic: this.retryTopic(consumer), messages: [{ key: record.key ?? "", value: record.value ?? "", headers }] }]);
  }

  async sendToDeadLetter(record: IncomingRecord, group: string, error: string, attempts: number, poison: boolean): Promise<void> {
    const { [H.retryAt]: _retryAt, [H.lastError]: _lastError, [H.attempt]: _attempt, ...kept } = record.headers;
    const headers: WireHeaders = {
      ...kept,
      ...originHeaders(record),
      [H.error]: truncate(error),
      [H.attempts]: String(attempts),
      [H.consumerGroup]: group,
      [H.deadLetteredAt]: String(this.deps.clock.now()),
      [H.poison]: String(poison),
    };
    await this.send([{ topic: this.deadLetterTopic, messages: [{ key: record.key ?? "", value: record.value ?? "", headers }] }]);
  }

  /** Stores one dead-letter record and, for a command, queues StepDeadLettered for the saga, in one transaction. */
  recordDeadLetter(record: IncomingRecord): void {
    const { db, clock, tracer } = this.deps;
    const identity = `${record.topic}:${record.partition}:${record.offset}`;
    const h = record.headers;
    const { span, ctx } = startSpan(tracer, "record dead letter", extractTraceparent(h[H.traceparent]), SpanKind.CONSUMER, {
      "messaging.consumer.group.name": this.group(RECORDER),
      "messaging.destination.name": record.topic,
      ...(h[H.messageId] ? { "messaging.message.id": h[H.messageId] } : {}),
    });
    try {
      transaction(db, () => {
        const seen = db.prepare(`SELECT 1 FROM processed_messages WHERE consumer = ? AND message_id = ?`).get(RECORDER, identity);
        if (seen) {
          this.recorderStats.duplicates++;
          return;
        }
        const originalTopic = this.logical(h[H.originalTopic] ?? record.topic);
        const type = h[H.type] ?? "unknown";
        const error = h[H.error] ?? "unknown error";
        let payload: unknown;
        try {
          payload = JSON.parse(record.value ?? "null");
        } catch {
          payload = record.value;
        }
        const headers: MessageHeaders = {
          orderId: h[H.orderId] ?? record.key ?? undefined,
          traceparent: h[H.traceparent],
          causationId: h[H.causationId],
          consumerGroup: h[H.consumerGroup],
          originalPartition: h[H.originalPartition],
          originalOffset: h[H.originalOffset],
          poison: h[H.poison],
        };
        db.prepare(
          `INSERT INTO dead_letters (message_id, topic, type, payload, headers, attempts, last_error, dead_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        ).run(
          h[H.messageId] ?? `unknown:${identity}`,
          originalTopic,
          type,
          JSON.stringify(payload),
          JSON.stringify(headers),
          Number(h[H.attempts] ?? 0),
          error,
          Number(h[H.deadLetteredAt] ?? clock.now()),
        );
        const follow = this.deps.followUp({ topic: originalTopic, type, headers }, error);
        if (follow) {
          writeOutbox(db, clock, { ...follow, headers: { ...follow.headers, traceparent: injectTraceparent(ctx) } });
        }
        db.prepare(`INSERT INTO processed_messages (consumer, message_id, processed_at) VALUES (?, ?, ?)`).run(RECORDER, identity, clock.now());
        this.recorderStats.recorded++;
      });
    } finally {
      span.end();
    }
  }

  /** Puts a dead letter back on its original topic once; consumers validate it again. */
  async replay(id: number): Promise<boolean> {
    const row = this.deps.db.prepare(`SELECT * FROM dead_letters WHERE id = ?`).get(id);
    if (!row || row.replayed_at != null) return false;
    const headers = json<MessageHeaders>(row.headers);
    const record = encodeMessage({
      messageId: String(row.message_id),
      topic: String(row.topic),
      type: String(row.type),
      payload: json(row.payload),
      headers: { orderId: headers.orderId, traceparent: headers.traceparent, causationId: headers.causationId },
    });
    await this.send([{ topic: this.topic(String(row.topic)), messages: [record] }]);
    this.deps.db.prepare(`UPDATE dead_letters SET replayed_at = ? WHERE id = ?`).run(this.deps.clock.now(), id);
    return true;
  }

  // ---------------------------------------------------------------- observability

  /** Committed offset versus log end, per group and partition. Unconsumed and in-retry records both count. */
  async lag(timeoutMs = 5000): Promise<GroupLag[]> {
    const admin = await withTimeout(this.adminClient(), timeoutMs, "admin connect");
    const result: GroupLag[] = [];
    for (const runner of this.runners) {
      const [ends, committed] = await withTimeout(
        Promise.all([admin.topicOffsets(runner.topicName), admin.groupOffsets(runner.groupId, [runner.topicName])]),
        timeoutMs,
        "offset fetch",
      );
      const partitions = ends.map((end) => {
        const c = Number(committed.find((o) => o.partition === end.partition)?.offset ?? -1);
        const from = c >= 0 ? c : Number(end.low);
        const high = Number(end.high);
        return { partition: end.partition, committed: c, high, lag: Math.max(0, high - from) };
      });
      result.push({ group: runner.groupId, topic: runner.topicName, lag: partitions.reduce((s, p) => s + p.lag, 0), partitions });
    }
    return result;
  }

  inFlight(): number {
    return this.runners.reduce((n, r) => n + r.inFlight, 0);
  }

  /**
   * Waits until the outbox is published, no handler is running and every group has caught up
   * (lag 0, retries included), seen twice in a row. For the demo and the tests.
   */
  async drain(timeoutMs = 60_000): Promise<void> {
    await this.start();
    const deadline = Date.now() + timeoutMs;
    let quiet = 0;
    while (Date.now() < deadline) {
      if (this.pending() === 0 && this.inFlight() === 0) {
        // An unreachable broker is not idle: keep waiting until the deadline.
        const lag = await this.lag().then((groups) => groups.reduce((s, g) => s + g.lag, 0), () => -1);
        quiet = lag === 0 && this.pending() === 0 && this.inFlight() === 0 ? quiet + 1 : 0;
        if (quiet >= 2) return;
      } else {
        quiet = 0;
      }
      await realSleep(Math.max(5, Math.min(50, this.deps.pollIntervalMs)));
    }
    throw new Error(`kafka transport did not go idle within ${timeoutMs} ms`);
  }

  get isRunning(): boolean {
    return this.running;
  }
}

type Role = "main" | "retry" | "dead-letters";

/** One consumer group: the service's main topic, its retry topic, or the dead-letter recorder. */
class Runner {
  readonly groupId: string;
  readonly topicName: string;
  inFlight = 0;
  private port: ConsumerPort | null = null;
  private supervisor: Promise<void> | null = null;
  private stopped = false;

  constructor(
    private readonly t: KafkaTransport,
    private readonly consumer: Consumer | null,
    private readonly role: Role,
  ) {
    if (role === "dead-letters") {
      this.groupId = t.group(RECORDER);
      this.topicName = t.deadLetterTopic;
    } else {
      const c = consumer!;
      this.groupId = role === "main" ? t.group(c.name) : t.group(`${c.name}.retry`);
      this.topicName = role === "main" ? t.topic(c.topic) : t.retryTopic(c.name);
    }
  }

  /** Joins the group in the background; while the broker is unreachable, keeps trying with backoff. */
  start(): void {
    this.supervisor = this.supervise();
  }

  private async supervise(): Promise<void> {
    for (let attempt = 1; !this.stopped; attempt++) {
      try {
        await this.connect();
        return;
      } catch (err) {
        this.t.log(`${this.groupId}: ${(err as Error).message}; retrying`);
        await this.t.sleep(backoffDelay(this.t.deps.retry, attempt, this.t.random));
      }
    }
  }

  private async connect(): Promise<void> {
    await this.t.ensureTopics();
    const port = this.t.deps.client.consumer(this.groupId);
    await port.connect();
    await port.subscribe([this.topicName], true);
    if (this.stopped) {
      await port.disconnect();
      return;
    }
    // Set before run(): the first record can arrive, and be committed, before run() resolves.
    this.port = port;
    try {
      await port.run((record, heartbeat) => this.onRecord(record, heartbeat));
    } catch (err) {
      this.port = null;
      await port.disconnect().catch(() => undefined);
      throw err;
    }
  }

  async stop(): Promise<void> {
    this.stopped = true;
    await this.supervisor;
    await this.port?.disconnect();
    this.port = null;
  }

  private async commit(record: IncomingRecord): Promise<void> {
    if (this.t.deps.skipCommit?.(this.consumer?.name ?? RECORDER, record)) return;
    await this.port!.commit(record.topic, record.partition, nextOffset(record.offset));
  }

  private async onRecord(record: IncomingRecord, heartbeat: () => Promise<void>): Promise<void> {
    this.inFlight++;
    try {
      if (this.role === "dead-letters") {
        this.t.recordDeadLetter(record);
        await this.commit(record);
        return;
      }
      const consumer = this.consumer!;
      if (this.role === "retry") await this.waitUntil(Number(record.headers[H.retryAt] ?? 0), heartbeat);

      const attempts = Math.max(1, Number(record.headers[H.attempt] ?? "1") || 1);
      const decoded = decodeRecord(record, consumer.topic);
      if (!decoded.ok) {
        consumer.stats.poison++;
        await this.t.sendToDeadLetter(record, this.groupId, `poison message: ${decoded.error}`, attempts, true);
        await this.commit(record);
        return;
      }
      await consumer.handle(decoded.delivery, {
        ack: () => this.commit(record),
        nack: async (error) => {
          if (attempts < this.t.deps.retry.maxAttempts) {
            await this.t.sendToRetry(record, consumer.name, attempts + 1, error);
            await this.commit(record);
            return "retry";
          }
          await this.t.sendToDeadLetter(record, this.groupId, error, attempts, false);
          await this.commit(record);
          return "dead";
        },
      });
    } finally {
      this.inFlight--;
    }
  }

  /** Retry records carry a not-before time; wait for it, heartbeating so the group keeps the member. */
  private async waitUntil(due: number, heartbeat: () => Promise<void>): Promise<void> {
    const clock = this.t.deps.clock;
    while (clock.now() < due) {
      // Shutting down: leave the record uncommitted; the next start redelivers it.
      if (this.stopped) throw new Error("consumer stopping before the retry was due");
      await this.t.sleep(Math.min(1000, due - clock.now()));
      await heartbeat();
    }
  }
}
