import { SpanStatusCode, type Context, type Span, type Tracer } from "@opentelemetry/api";
import { transaction, type Clock, type Db } from "../db.js";
import { SpanKind, extractTraceparent, injectTraceparent, startSpan } from "../tracing.js";
import type { Broker, Delivery } from "./broker.js";
import { writeOutbox, type OutgoingMessage } from "./outbox.js";

/** Handle for writes made while processing one message. */
export interface Tx {
  /** Queues a message in the outbox, carrying the current trace context and order id. */
  emit(message: OutgoingMessage): string;
}

export interface HandlerContext {
  ctx: Context;
  span: Span;
  /**
   * Runs fn in one SQLite transaction that also records the message as processed. A handler does
   * its async work (an LLM call) first, then all its writes and outgoing messages in here.
   */
  transact<T>(fn: (tx: Tx) => T): T;
}

export type Handler = (delivery: Delivery, hc: HandlerContext) => Promise<void> | void;

export class TransientFault extends Error {
  constructor() {
    super("injected transient failure");
    this.name = "TransientFault";
  }
}

export interface ConsumerDeps {
  db: Db;
  broker: Broker;
  tracer: Tracer;
  clock: Clock;
}

/** Idempotent consumer: a message id is handled at most once per consumer, however often it is delivered. */
export class Consumer {
  constructor(
    readonly name: string,
    readonly topic: string,
    private readonly handler: Handler,
    private readonly deps: ConsumerDeps,
  ) {}

  private isProcessed(messageId: string): boolean {
    return !!this.deps.db
      .prepare(`SELECT 1 FROM processed_messages WHERE consumer = ? AND message_id = ?`)
      .get(this.name, messageId);
  }

  private markProcessed(messageId: string): void {
    this.deps.db
      .prepare(`INSERT INTO processed_messages (consumer, message_id, processed_at) VALUES (?, ?, ?)`)
      .run(this.name, messageId, this.deps.clock.now());
  }

  /** Processes at most one message. Returns false when the topic had nothing visible. */
  async processOne(): Promise<boolean> {
    const { db, broker, tracer, clock } = this.deps;
    const delivery = broker.receive(this.topic);
    if (!delivery) return false;

    const { span, ctx } = startSpan(
      tracer,
      `consume ${delivery.type}`,
      extractTraceparent(delivery.headers.traceparent),
      SpanKind.CONSUMER,
      {
        "messaging.consumer.group.name": this.name,
        "messaging.destination.name": this.topic,
        "messaging.message.id": delivery.messageId,
        "messaging.delivery.attempt": delivery.attempts,
        ...(delivery.headers.orderId ? { "order.id": delivery.headers.orderId } : {}),
      },
    );
    try {
      if (this.isProcessed(delivery.messageId)) {
        span.setAttribute("messaging.duplicate", true);
        broker.ack(delivery);
        return true;
      }
      if (broker.random() < (broker.faults.transientFailureRate ?? 0)) throw new TransientFault();

      let committed = false;
      const transact = <T>(fn: (tx: Tx) => T): T => {
        if (committed) throw new Error("transact may only be called once per message");
        const result = transaction(db, () => {
          const tx: Tx = {
            emit: (message) =>
              writeOutbox(db, clock, {
                ...message,
                headers: {
                  orderId: delivery.headers.orderId,
                  ...message.headers,
                  causationId: delivery.messageId,
                  traceparent: injectTraceparent(ctx),
                },
              }),
          };
          const value = fn(tx);
          this.markProcessed(delivery.messageId);
          return value;
        });
        committed = true;
        return result;
      };

      await this.handler(delivery, { ctx, span, transact });
      if (!committed) transaction(db, () => this.markProcessed(delivery.messageId));
      broker.ack(delivery);
    } catch (err) {
      const message = (err as Error).message;
      const outcome = broker.nack(delivery, message);
      span.setStatus({ code: SpanStatusCode.ERROR, message });
      span.setAttribute("messaging.outcome", outcome);
    } finally {
      span.end();
    }
    return true;
  }
}
