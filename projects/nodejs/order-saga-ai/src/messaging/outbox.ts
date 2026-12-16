import { randomUUID } from "node:crypto";
import type { Tracer } from "@opentelemetry/api";
import { json, type Clock, type Db } from "../db.js";
import { SpanKind, extractTraceparent, injectTraceparent, startSpan } from "../tracing.js";
import type { Broker, MessageHeaders } from "./broker.js";

export interface OutgoingMessage {
  topic: string;
  type: string;
  payload: unknown;
  headers?: MessageHeaders;
}

/**
 * Appends a message to the outbox. Must run inside the same transaction as the state change it
 * describes, so both are committed together or not at all.
 */
export function writeOutbox(db: Db, clock: Clock, message: OutgoingMessage): string {
  if (!db.isTransaction) throw new Error("writeOutbox must be called inside a transaction");
  const messageId = randomUUID();
  db.prepare(
    `INSERT INTO outbox (message_id, topic, type, payload, headers, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
  ).run(
    messageId,
    message.topic,
    message.type,
    JSON.stringify(message.payload),
    JSON.stringify(message.headers ?? {}),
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
 * Polls unpublished outbox rows and hands them to the broker. The broker is treated as an external
 * system: the relay publishes first and marks the row second, so a crash in between publishes the
 * same message id again on the next run. Consumers deduplicate by message id.
 */
export class OutboxRelay {
  constructor(
    private readonly db: Db,
    private readonly broker: Broker,
    private readonly tracer: Tracer,
    private readonly clock: Clock,
  ) {}

  pending(): number {
    const row = this.db.prepare(`SELECT COUNT(*) AS n FROM outbox WHERE published_at IS NULL`).get();
    return Number(row?.n ?? 0);
  }

  runOnce(options: { limit?: number; crashAfterPublish?: boolean } = {}): number {
    const rows = this.db
      .prepare(`SELECT * FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT ?`)
      .all(options.limit ?? 100);
    let published = 0;
    for (const row of rows) {
      const headers = json<MessageHeaders>(row.headers);
      const type = String(row.type);
      const { span, ctx } = startSpan(
        this.tracer,
        `publish ${type}`,
        extractTraceparent(headers.traceparent),
        SpanKind.PRODUCER,
        { "messaging.destination.name": String(row.topic), "messaging.message.id": String(row.message_id) },
      );
      try {
        this.broker.publish({
          messageId: String(row.message_id),
          topic: String(row.topic),
          type,
          payload: json(row.payload),
          headers: { ...headers, traceparent: injectTraceparent(ctx) },
        });
        if (options.crashAfterPublish) throw new SimulatedCrash("relay published but did not mark the outbox row");
        this.db.prepare(`UPDATE outbox SET published_at = ? WHERE id = ?`).run(this.clock.now(), Number(row.id));
        published++;
      } finally {
        span.end();
      }
    }
    return published;
  }
}
