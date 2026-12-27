// Message consumer that runs handlers in a transaction, records processed
// messages and traces them.
//
// Author: Animesh Kumar Dubey

import { SpanStatusCode, type Context, type Span, type Tracer } from "@opentelemetry/api";
import type { Clock } from "../db.js";
import { StoreUnavailable, type Repositories, type Store } from "../store/types.js";
import { SpanKind, extractTraceparent, injectTraceparent, startSpan } from "../tracing.js";
import type { Broker, Delivery } from "./broker.js";
import { writeOutbox, type OutgoingMessage } from "./outbox.js";

/** Handle for writes made while processing one message. */
export interface Tx {
  /** The repositories, bound to this message's transaction. */
  repos: Repositories;
  /** Queues a message in the outbox, carrying the current trace context and order id. */
  emit(message: OutgoingMessage): Promise<string>;
}

export interface HandlerContext {
  ctx: Context;
  span: Span;
  /**
   * Runs fn in one database transaction that also records the message as processed. A handler does
   * its slow external work (an LLM call) first, then all its writes and outgoing messages in here.
   */
  transact<T>(fn: (tx: Tx) => Promise<T>): Promise<T>;
}

export type Handler = (delivery: Delivery, hc: HandlerContext) => Promise<void> | void;

export class TransientFault extends Error {
  constructor() {
    super("injected transient failure");
    this.name = "TransientFault";
  }
}

export interface ConsumerDeps {
  store: Store;
  broker: Broker;
  tracer: Tracer;
  clock: Clock;
}

export interface ConsumerStats {
  /** Messages whose handler committed (including handlers that wrote nothing). */
  processed: number;
  /** Redeliveries skipped because the message id was already processed by this consumer. */
  duplicates: number;
  /** Failed deliveries scheduled for another attempt. */
  retried: number;
  /** Failed deliveries that used up their attempts and were dead-lettered. */
  deadLettered: number;
  /** Messages that could not be decoded or failed schema validation (Kafka transport only). */
  poison: number;
}

/** How a transport settles one delivery: ack on success, nack (retry or dead-letter) on failure. */
export interface Settle {
  ack(): void | Promise<void>;
  nack(error: string): "retry" | "dead" | Promise<"retry" | "dead">;
}

/**
 * Idempotent consumer: a message id is handled at most once per consumer, however often it is
 * delivered. The same class serves both transports: processOne() pulls from the database queue, and
 * the Kafka transport calls handle() for each record it receives.
 */
export class Consumer {
  readonly stats: ConsumerStats = { processed: 0, duplicates: 0, retried: 0, deadLettered: 0, poison: 0 };
  /** Queue messages received just before the database went away; handed back untried once it answers again. */
  private readonly stranded: Delivery[] = [];

  constructor(
    readonly name: string,
    readonly topic: string,
    private readonly handler: Handler,
    private readonly deps: ConsumerDeps,
  ) {}

  /** Processes at most one message from the database queue. Returns false when the topic had nothing visible. */
  async processOne(): Promise<boolean> {
    const { broker } = this.deps;
    while (this.stranded.length > 0) {
      await broker.release(this.stranded[0]!);
      this.stranded.shift();
    }
    const delivery = await broker.receive(this.topic);
    if (!delivery) return false;
    try {
      await this.handle(delivery, { ack: () => broker.ack(delivery), nack: (error) => broker.nack(delivery, error) });
    } catch (err) {
      if (err instanceof StoreUnavailable) this.stranded.push(delivery);
      throw err;
    }
    return true;
  }

  /**
   * Runs the handler for one delivery. ack() is called only after the handler's transaction (state
   * change, processed_messages row and outgoing outbox rows) has committed, or for a duplicate. If
   * the handler throws, nack() decides between retry and dead letter. An error thrown by ack() or
   * nack() themselves (for example the broker is down) propagates, so the transport redelivers.
   * So does StoreUnavailable from the handler: a database that cannot be reached is no failed
   * attempt of this message.
   */
  async handle(delivery: Delivery, settle: Settle): Promise<void> {
    const { store, broker, tracer, clock } = this.deps;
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
      let failure: string | null = null;
      try {
        if (await store.processed.has(this.name, delivery.messageId)) {
          span.setAttribute("messaging.duplicate", true);
          this.stats.duplicates++;
        } else {
          if (broker.random() < (broker.faults.transientFailureRate ?? 0)) throw new TransientFault();

          let committed = false;
          const transact = async <T>(fn: (tx: Tx) => Promise<T>): Promise<T> => {
            if (committed) throw new Error("transact may only be called once per message");
            const result = await store.transaction(async (repos) => {
              const tx: Tx = {
                repos,
                emit: (message) =>
                  writeOutbox(repos, clock, {
                    ...message,
                    headers: {
                      orderId: delivery.headers.orderId,
                      ...message.headers,
                      causationId: delivery.messageId,
                      traceparent: injectTraceparent(ctx),
                    },
                  }),
              };
              const value = await fn(tx);
              await repos.processed.mark(this.name, delivery.messageId, clock.now());
              return value;
            });
            committed = true;
            return result;
          };

          await this.handler(delivery, { ctx, span, transact });
          if (!committed) await store.processed.mark(this.name, delivery.messageId, clock.now());
          this.stats.processed++;
        }
      } catch (err) {
        if (err instanceof StoreUnavailable) throw err;
        failure = (err as Error).message;
      }

      if (failure === null) {
        await settle.ack();
        return;
      }
      span.setStatus({ code: SpanStatusCode.ERROR, message: failure });
      const outcome = await settle.nack(failure);
      span.setAttribute("messaging.outcome", outcome);
      if (outcome === "retry") this.stats.retried++;
      else this.stats.deadLettered++;
    } catch (err) {
      span.recordException(err as Error);
      throw err;
    } finally {
      span.end();
    }
  }
}
