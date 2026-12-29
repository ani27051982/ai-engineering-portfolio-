// Database-backed message broker with retries, exponential backoff, dead
// letters and fault injection.
//
// Author: Animesh Kumar Dubey

import type { BrokerSettings } from "../config.js";
import type { Clock } from "../db.js";
import type { Store } from "../store/types.js";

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
  /** The user name of whoever replayed it. */
  replayedBy: string | null;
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
 * Database-backed queue with at-least-once delivery (MESSAGE_TRANSPORT=queue): a table in SQLite
 * offline, messaging.queue_messages in Postgres. receive() leases a message for the visibility
 * timeout; ack() deletes it; nack() schedules a retry with exponential backoff and jitter, or moves
 * the message to dead_letters once maxAttempts deliveries have failed. A message that is neither
 * acked nor nacked (consumer crash) becomes visible again when its lease runs out. On Postgres,
 * receive() uses FOR UPDATE SKIP LOCKED, so several consumer processes can share one topic.
 */
export class Broker {
  readonly random: () => number;
  private deadLetterHook: DeadLetterHook | null = null;

  constructor(
    private readonly store: Store,
    private readonly clock: Clock,
    readonly settings: BrokerSettings,
    readonly faults: FaultInjection = {},
  ) {
    this.random = faults.random ?? Math.random;
  }

  onDeadLetter(hook: DeadLetterHook): void {
    this.deadLetterHook = hook;
  }

  async publish(message: Message): Promise<void> {
    const copies = this.random() < (this.faults.duplicateRate ?? 0) ? 2 : 1;
    await this.store.queue.enqueue(message, copies, this.clock.now());
  }

  receive(topic: string): Promise<Delivery | null> {
    return this.store.queue.receive(topic, this.clock.now(), this.settings.visibilityTimeoutMs);
  }

  async ack(delivery: Delivery): Promise<void> {
    await this.store.queue.remove(delivery.deliveryId);
  }

  /** Exponential backoff with equal jitter: half the delay is fixed, half is random. */
  backoffMs(attempts: number): number {
    return backoffDelay(this.settings, attempts, this.random);
  }

  /** Hands a message back untried, for example because the database could not be reached: it keeps all its attempts. */
  async release(delivery: Delivery): Promise<void> {
    await this.store.queue.release(delivery.deliveryId, delivery.attempts, this.clock.now());
  }

  async nack(delivery: Delivery, error: string): Promise<"retry" | "dead"> {
    if (delivery.attempts >= this.settings.maxAttempts) {
      await this.store.transaction(async (tx) => {
        await tx.deadLetters.insert({
          messageId: delivery.messageId,
          topic: delivery.topic,
          type: delivery.type,
          payload: delivery.payload,
          headers: delivery.headers,
          attempts: delivery.attempts,
          lastError: error,
          deadAt: this.clock.now(),
        });
        await tx.queue.remove(delivery.deliveryId);
        const follow = this.deadLetterHook?.(delivery, error);
        if (follow) await this.publish(follow);
      });
      return "dead";
    }
    await this.store.queue.reschedule(delivery.deliveryId, this.clock.now() + this.backoffMs(delivery.attempts), error);
    return "retry";
  }

  /** Earliest time any queued message becomes visible, or null when the queue is empty. */
  nextAvailableAt(): Promise<number | null> {
    return this.store.queue.nextAvailableAt();
  }

  depth(topic?: string): Promise<number> {
    return this.store.queue.depth(topic);
  }

  /** The newest dead letters. */
  deadLetters(limit = 200): Promise<DeadLetter[]> {
    return this.store.deadLetters.list(limit);
  }

  /** Puts a dead letter back on its topic with a fresh attempt count. Returns false if unknown or already replayed. */
  replayDeadLetter(id: number, by?: string): Promise<boolean> {
    return this.store.transaction(async (tx) => {
      const letter = await tx.deadLetters.get(id);
      if (!letter || !(await tx.deadLetters.markReplayed(id, this.clock.now(), by))) return false;
      await this.publish(letter);
      return true;
    });
  }
}
