// Author: Animesh Kumar Dubey

/**
 * The Kafka worker: consumes support.message.received (keyed by conversation id, so one conversation's
 * messages stay in order on one partition), runs the turn, and commits the offset only after the turn
 * is written to Postgres. A record that is not valid JSON or does not match the schema goes straight to
 * the dead-letter topic; a record whose turn keeps failing goes there after KAFKA_MAX_ATTEMPTS tries
 * with exponential backoff. While Postgres or Redis cannot be reached, or another process has the
 * conversation, the record waits without using up its tries. Re-delivery after a crash is safe: a
 * finished turn is not run again, an interrupted one resumes from its checkpoint, and actions carry
 * idempotency keys.
 */
import { writeFile } from "node:fs/promises";
import type { Consumer, Producer } from "kafkajs";
import type { App } from "../app.js";
import type { KafkaSettings } from "../config.js";
import { nullSink } from "../agents/events.js";
import { BusyError, MAX_TURN_MS, type SupportService } from "../service.js";
import { sleep } from "../util/clock.js";
import { isStoreOutage } from "../util/outage.js";
import { kafkaConfig, ensureTopics } from "./kafka.js";
import { DLT_SUFFIX, MessageReceivedV1, topicName, type MessageReceived } from "./schemas.js";

export type RecordOutcome =
  | { kind: "processed"; attempts: number }
  | { kind: "dead_letter"; attempts: number; reason: string; poison: boolean }
  /** The worker is stopping: the record is not committed and is delivered again. */
  | { kind: "abandoned" };

export interface DeadLetter {
  value: string;
  key: string | null;
  headers: Record<string, string>;
}

/** Parses and validates a record; a failure here is permanent (poison), so it is not retried. */
export function decodeRecord(
  raw: Buffer | string | null,
): { ok: true; event: MessageReceived } | { ok: false; reason: string } {
  if (raw === null) return { ok: false, reason: "empty record" };
  let json: unknown;
  try {
    json = JSON.parse(raw.toString());
  } catch {
    return { ok: false, reason: "not JSON" };
  }
  const r = MessageReceivedV1.safeParse(json);
  if (!r.success)
    return {
      ok: false,
      reason: `schema: ${r.error.issues.map((i) => `${i.path.join(".")}: ${i.message}`).join("; ")}`,
    };
  return { ok: true, event: r.data };
}

export function backoffMs(
  attempt: number,
  settings: Pick<KafkaSettings, "retryBackoffMs" | "retryBackoffMaxMs">,
): number {
  return Math.min(settings.retryBackoffMs * 2 ** (attempt - 1), settings.retryBackoffMaxMs);
}

/**
 * One record: decode, run the turn with retries, or dead-letter it. Waits for as long as the stores are
 * away, unless `stopping` says that the worker shuts down.
 */
export async function processRecord(
  service: SupportService,
  raw: Buffer | string | null,
  settings: Pick<KafkaSettings, "maxAttempts" | "retryBackoffMs" | "retryBackoffMaxMs">,
  deadLetter: (reason: string, attempts: number, poison: boolean) => Promise<void>,
  wait: (ms: number) => Promise<void> = sleep,
  stopping: () => boolean = () => false,
): Promise<RecordOutcome> {
  const decoded = decodeRecord(raw);
  if (!decoded.ok) {
    await deadLetter(decoded.reason, 0, true);
    return { kind: "dead_letter", attempts: 0, reason: decoded.reason, poison: true };
  }
  const e = decoded.event;
  let lastError = "";
  let waits = 0;
  for (let attempt = 1; attempt <= settings.maxAttempts;) {
    if (stopping()) return { kind: "abandoned" };
    try {
      const message = await service.d.store.getMessage(e.message_id);
      if (!message || message.conversationId !== e.conversation_id) {
        // The API writes the message before it publishes, so a missing message is permanent.
        await deadLetter(`message ${e.message_id} not found in conversation ${e.conversation_id}`, attempt, true);
        return { kind: "dead_letter", attempts: attempt, reason: "message not found", poison: true };
      }
      await service.handleMessage(e.conversation_id, e.message_id, nullSink);
      return { kind: "processed", attempts: attempt };
    } catch (err) {
      lastError = (err as Error).message;
      if (err instanceof BusyError || isStoreOutage(err)) {
        waits += 1;
        service.d.log.warn("waiting to run a turn", { conversation: e.conversation_id, waits, error: lastError });
        await wait(backoffMs(waits, settings));
        continue;
      }
      service.d.log.warn("turn failed in worker", { conversation: e.conversation_id, attempt, error: lastError });
      if (attempt < settings.maxAttempts) await wait(backoffMs(attempt, settings));
      attempt += 1;
    }
  }
  await deadLetter(lastError, settings.maxAttempts, false);
  return { kind: "dead_letter", attempts: settings.maxAttempts, reason: lastError, poison: false };
}

export interface RunningWorker {
  stop(): Promise<void>;
  readonly stats: { processed: number; deadLettered: number };
}

/**
 * kafkajs sends a heartbeat only when one is due (every 3 s), so asking often is cheap. Asking exactly
 * every 3 s would find it a few milliseconds early each second time and send only every 6 s.
 */
const HEARTBEAT_MS = 1_000;

export async function startWorker(
  app: App,
  opts: {
    group?: string;
    heartbeatFile?: string;
    fromBeginning?: boolean;
    sessionTimeoutMs?: number;
    /** The consumer stopped for good (kafkajs does not restart it). The CLI ends the process then. */
    onFatal?: (err: Error) => void;
  } = {},
): Promise<RunningWorker> {
  const { settings, service } = app;
  const k = settings.kafka;
  if (!k.bootstrapServers.length) throw new Error("the worker needs KAFKA_BOOTSTRAP_SERVERS");
  if (k.createTopics) await ensureTopics(k);
  const { Kafka, logLevel, Partitioners } = await import("kafkajs");
  const kafka = new Kafka({ ...kafkaConfig(k), logLevel: logLevel.ERROR });
  const source = topicName(k.topicPrefix, "message.received");
  const dlt = `${source}${DLT_SUFFIX}`;
  const consumer: Consumer = kafka.consumer({
    groupId: opts.group ?? k.group,
    sessionTimeout: opts.sessionTimeoutMs ?? 30_000,
    heartbeatInterval: 3_000,
    allowAutoTopicCreation: false,
  });
  const producer: Producer = kafka.producer({
    idempotent: true,
    maxInFlightRequests: 1,
    allowAutoTopicCreation: false,
    createPartitioner: Partitioners.DefaultPartitioner,
  });
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: source, fromBeginning: opts.fromBeginning ?? true });
  const stats = { processed: 0, deadLettered: 0 };
  const heartbeatFile = opts.heartbeatFile ?? settings.workerHeartbeatFile;
  /** The records in progress and when each last moved (started, or waited for a retry). */
  const running = new Set<{ since: number }>();
  const stuck = (job: { since: number }) => Date.now() - job.since > MAX_TURN_MS + 60_000;
  let stopping = false;
  let dead = false;
  consumer.on(consumer.events.CRASH, ({ payload }) => {
    if (payload.restart || stopping) return;
    dead = true;
    service.d.log.error("the Kafka consumer stopped", { error: payload.error.message });
    opts.onFatal?.(payload.error);
  });
  const beat = async () => {
    // No sign of life from a worker that no longer consumes: the liveness probe restarts it.
    if (dead || [...running].some(stuck)) return;
    if (heartbeatFile) await writeFile(heartbeatFile, new Date().toISOString()).catch(() => undefined);
  };
  await beat();
  const timer = setInterval(() => void beat(), 10_000);

  await consumer.run({
    autoCommit: false,
    partitionsConsumedConcurrently: Math.max(1, k.partitions),
    eachMessage: async (payload) => {
      // Nothing is committed after a record that was left behind when the worker began to stop.
      if (stopping) return;
      const { topic, partition, message } = payload;
      const headers: Record<string, string> = {};
      for (const [name, v] of Object.entries(message.headers ?? {}))
        if (v !== undefined) headers[name] = Array.isArray(v) ? String(v[0]) : String(v);
      // A turn with a real model can take minutes. Without these heartbeats the group would hand the
      // partition to another worker in the middle of it. They end when a turn takes longer than any may.
      const job = { since: Date.now() };
      running.add(job);
      const alive = setInterval(() => {
        if (!stuck(job)) void payload.heartbeat().catch(() => undefined);
      }, HEARTBEAT_MS);
      const wait = async (ms: number) => {
        job.since = Date.now();
        await sleep(ms);
      };
      const deadLetter = async (reason: string, attempts: number, poison: boolean) => {
        await producer.send({
          topic: dlt,
          acks: -1,
          messages: [
            {
              key: message.key,
              value: message.value,
              headers: {
                ...headers,
                "dlt-reason": reason.slice(0, 500),
                "dlt-attempts": String(attempts),
                "dlt-poison": String(poison),
                "dlt-source-topic": topic,
                "dlt-source-partition": String(partition),
                "dlt-source-offset": message.offset,
                "dlt-at": new Date().toISOString(),
              },
            },
          ],
        });
      };
      let outcome: RecordOutcome;
      try {
        outcome = await processRecord(service, message.value, k, deadLetter, wait, () => stopping);
      } finally {
        clearInterval(alive);
        running.delete(job);
      }
      if (outcome.kind === "abandoned") return;
      if (outcome.kind === "processed") stats.processed += 1;
      else stats.deadLettered += 1;
      // Commit after the turn (or the dead letter) is durable: offset + 1 is the next record to read.
      await consumer.commitOffsets([{ topic, partition, offset: (BigInt(message.offset) + 1n).toString() }]);
      await payload.heartbeat();
      await beat();
    },
  });
  service.d.log.info("worker started", { topic: source, group: opts.group ?? k.group });

  return {
    stats,
    stop: async () => {
      stopping = true;
      clearInterval(timer);
      await consumer.disconnect().catch(() => undefined);
      await producer.disconnect().catch(() => undefined);
    },
  };
}
