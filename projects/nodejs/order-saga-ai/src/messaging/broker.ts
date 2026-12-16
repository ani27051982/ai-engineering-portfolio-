import type { BrokerSettings } from "../config.js";
import { json, transaction, type Clock, type Db } from "../db.js";

export interface MessageHeaders {
  traceparent?: string;
  orderId?: string;
  causationId?: string;
  [key: string]: string | undefined;
}

export interface Message<P = unknown> {
  messageId: string;
  topic: string;
  type: string;
  payload: P;
  headers: MessageHeaders;
}

export interface Delivery<P = unknown> extends Message<P> {
  deliveryId: number;
  /** Delivery count including this one. */
  attempts: number;
}

export interface DeadLetter extends Message {
  id: number;
  attempts: number;
  lastError: string | null;
  deadAt: number;
  replayedAt: number | null;
}

/** Test and demo knobs. Off by default. */
export interface FaultInjection {
  /** Probability that a published message is enqueued twice with the same message id. */
  duplicateRate?: number;
  /** Probability that a consumer fails before running its handler. */
  transientFailureRate?: number;
  /** Source of randomness for faults and jitter; seed it for reproducible runs. */
  random?: () => number;
}

/** Called inside the dead-letter transaction; may return a message to publish in the same transaction. */
export type DeadLetterHook = (message: Delivery, error: string) => Message | null;

type Row = Record<string, unknown>;

function toDelivery(row: Row): Delivery {
  return {
    deliveryId: Number(row.delivery_id),
    messageId: String(row.message_id),
    topic: String(row.topic),
    type: String(row.type),
    payload: json(row.payload),
    headers: json<MessageHeaders>(row.headers),
    attempts: Number(row.attempts),
  };
}

/** Seeded PRNG (mulberry32) so fault injection and jitter are reproducible. */
export function seededRandom(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** Exponential backoff with equal jitter: half the delay is fixed, half is random. Shared by both transports. */
export function backoffDelay(settings: BrokerSettings, attempts: number, random: () => number): number {
  const { backoffBaseMs, backoffMaxMs } = settings;
  const delay = Math.min(backoffMaxMs, backoffBaseMs * 2 ** Math.max(0, attempts - 1));
  return Math.round(delay / 2 + random() * (delay / 2));
}

/**
 * SQLite-backed queue with at-least-once delivery. receive() leases a message for the visibility
 * timeout; ack() deletes it; nack() schedules a retry with exponential backoff and jitter, or moves
 * the message to dead_letters once maxAttempts deliveries have failed. A message that is neither
 * acked nor nacked (consumer crash) becomes visible again when its lease runs out.
 */
export class Broker {
  readonly random: () => number;
  private deadLetterHook: DeadLetterHook | null = null;

  constructor(
    private readonly db: Db,
    private readonly clock: Clock,
    readonly settings: BrokerSettings,
    readonly faults: FaultInjection = {},
  ) {
    this.random = faults.random ?? Math.random;
  }

  onDeadLetter(hook: DeadLetterHook): void {
    this.deadLetterHook = hook;
  }

  publish(message: Message): void {
    const copies = this.random() < (this.faults.duplicateRate ?? 0) ? 2 : 1;
    const insert = this.db.prepare(
      `INSERT INTO messages (message_id, topic, type, payload, headers, available_at, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?)`,
    );
    const now = this.clock.now();
    for (let i = 0; i < copies; i++) {
      insert.run(
        message.messageId,
        message.topic,
        message.type,
        JSON.stringify(message.payload),
        JSON.stringify(message.headers),
        now,
        now,
      );
    }
  }

  receive(topic: string): Delivery | null {
    return transaction(this.db, () => {
      const now = this.clock.now();
      const row = this.db
        .prepare(
          `SELECT * FROM messages WHERE topic = ? AND available_at <= ?
           ORDER BY available_at, delivery_id LIMIT 1`,
        )
        .get(topic, now);
      if (!row) return null;
      this.db
        .prepare(`UPDATE messages SET attempts = attempts + 1, available_at = ? WHERE delivery_id = ?`)
        .run(now + this.settings.visibilityTimeoutMs, Number(row.delivery_id));
      return { ...toDelivery(row), attempts: Number(row.attempts) + 1 };
    });
  }

  ack(delivery: Delivery): void {
    this.db.prepare(`DELETE FROM messages WHERE delivery_id = ?`).run(delivery.deliveryId);
  }

  /** Exponential backoff with equal jitter: half the delay is fixed, half is random. */
  backoffMs(attempts: number): number {
    return backoffDelay(this.settings, attempts, this.random);
  }

  nack(delivery: Delivery, error: string): "retry" | "dead" {
    if (delivery.attempts >= this.settings.maxAttempts) {
      transaction(this.db, () => {
        this.db
          .prepare(
            `INSERT INTO dead_letters (message_id, topic, type, payload, headers, attempts, last_error, dead_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
          )
          .run(
            delivery.messageId,
            delivery.topic,
            delivery.type,
            JSON.stringify(delivery.payload),
            JSON.stringify(delivery.headers),
            delivery.attempts,
            error,
            this.clock.now(),
          );
        this.db.prepare(`DELETE FROM messages WHERE delivery_id = ?`).run(delivery.deliveryId);
        const follow = this.deadLetterHook?.(delivery, error);
        if (follow) this.publish(follow);
      });
      return "dead";
    }
    this.db
      .prepare(`UPDATE messages SET available_at = ?, last_error = ? WHERE delivery_id = ?`)
      .run(this.clock.now() + this.backoffMs(delivery.attempts), error, delivery.deliveryId);
    return "retry";
  }

  /** Earliest time any queued message becomes visible, or null when the queue is empty. */
  nextAvailableAt(): number | null {
    const row = this.db.prepare(`SELECT MIN(available_at) AS t FROM messages`).get();
    return row?.t == null ? null : Number(row.t);
  }

  depth(topic?: string): number {
    const row = topic
      ? this.db.prepare(`SELECT COUNT(*) AS n FROM messages WHERE topic = ?`).get(topic)
      : this.db.prepare(`SELECT COUNT(*) AS n FROM messages`).get();
    return Number(row?.n ?? 0);
  }

  deadLetters(): DeadLetter[] {
    return this.db
      .prepare(`SELECT * FROM dead_letters ORDER BY id`)
      .all()
      .map((row) => ({
        id: Number(row.id),
        messageId: String(row.message_id),
        topic: String(row.topic),
        type: String(row.type),
        payload: json(row.payload),
        headers: json<MessageHeaders>(row.headers),
        attempts: Number(row.attempts),
        lastError: row.last_error == null ? null : String(row.last_error),
        deadAt: Number(row.dead_at),
        replayedAt: row.replayed_at == null ? null : Number(row.replayed_at),
      }));
  }

  /** Puts a dead letter back on its topic with a fresh attempt count. Returns false if unknown or already replayed. */
  replayDeadLetter(id: number): boolean {
    return transaction(this.db, () => {
      const letter = this.deadLetters().find((d) => d.id === id);
      if (!letter || letter.replayedAt !== null) return false;
      this.publish(letter);
      this.db.prepare(`UPDATE dead_letters SET replayed_at = ? WHERE id = ?`).run(this.clock.now(), id);
      return true;
    });
  }
}
