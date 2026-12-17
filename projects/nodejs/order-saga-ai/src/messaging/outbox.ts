// Transactional outbox: writes messages with the state change and relays them
// to the broker.
//
// Author: Animesh Kumar Dubey

import { randomUUID } from "node:crypto";
import type { Tracer } from "@opentelemetry/api";
import type { Clock } from "../db.js";
import type { Repositories, Store } from "../store/types.js";
import { SpanKind, extractTraceparent, injectTraceparent, startSpan } from "../tracing.js";
import type { Broker, MessageHeaders } from "./broker.js";

export interface OutgoingMessage {
  topic: string;
  type: string;
  payload: unknown;
  headers?: MessageHeaders;
}

/**
 * Appends a message to the outbox. Called with the repositories of the transaction that makes the
 * state change it describes, so both are committed together or not at all.
 */
export async function writeOutbox(tx: Repositories, clock: Clock, message: OutgoingMessage): Promise<string> {
  const messageId = randomUUID();
  await tx.outbox.append(
    { messageId, topic: message.topic, type: message.type, payload: message.payload, headers: message.headers ?? {} },
    clock.now(),
  );
  return messageId;
}

export class SimulatedCrash extends Error {
  constructor(where: string) {
    super(`simulated crash: ${where}`);
    this.name = "SimulatedCrash";
  }
}

/**
 * Relay for the database queue transport: hands unpublished outbox rows to the queue broker. The
 * broker is treated as an external system: rows are published first and marked second, so a crash
 * in between publishes the same message id again on the next run. Consumers deduplicate by
 * message id. (The Kafka transport has its own relay, see kafka/transport.ts.)
 */
export class OutboxRelay {
  constructor(
    private readonly store: Store,
    private readonly broker: Broker,
    private readonly tracer: Tracer,
    private readonly clock: Clock,
  ) {}

  pending(): Promise<number> {
    return this.store.outbox.pending();
  }

  runOnce(options: { limit?: number; crashAfterPublish?: boolean } = {}): Promise<number> {
    return this.store.relayOutbox(options.limit ?? 100, this.clock, async (rows) => {
      for (const row of rows) {
        const { span, ctx } = startSpan(this.tracer, `publish ${row.type}`, extractTraceparent(row.headers.traceparent), SpanKind.PRODUCER, {
          "messaging.destination.name": row.topic,
          "messaging.message.id": row.messageId,
        });
        try {
          await this.broker.publish({
            messageId: row.messageId,
            topic: row.topic,
            type: row.type,
            payload: row.payload,
            headers: { ...row.headers, traceparent: injectTraceparent(ctx) },
          });
          if (options.crashAfterPublish) throw new SimulatedCrash("relay published but did not mark the outbox row");
        } finally {
          span.end();
        }
      }
    });
  }
}
