import { createHash, randomUUID } from "node:crypto";
import { trace, type Context } from "@opentelemetry/api";
import { z } from "zod";
import { findProduct } from "../catalog.js";
import type { Line } from "../contracts.js";
import { json, transaction, type Clock, type Db } from "../db.js";
import { writeOutbox } from "../messaging/outbox.js";
import { injectTraceparent } from "../tracing.js";
import { orderStatus, type SagaOrchestrator, type SagaState } from "./saga.js";

export const CreateOrderSchema = z.object({
  customerId: z.string().min(1).max(64),
  lines: z
    .array(
      z.object({
        sku: z.string().refine((sku) => findProduct(sku) !== undefined, { message: "unknown sku" }),
        quantity: z.number().int().min(1).max(20),
      }),
    )
    .min(1)
    .max(20),
  paymentToken: z.string().min(1).max(64),
  shippingAddress: z.object({
    name: z.string().max(100),
    street: z.string().max(200),
    city: z.string().max(100),
    postalCode: z.string().max(20),
    country: z.string().length(2),
  }),
  note: z.string().max(500).optional(),
});
export type CreateOrderInput = z.infer<typeof CreateOrderSchema>;

export type CreateOrderResult =
  | { kind: "created" | "replayed"; orderId: string; status: string; traceId: string | null }
  | { kind: "conflict"; orderId: string };

export interface TimelineEntry {
  at: string;
  direction: "in" | "out" | "ignored";
  type: string;
  state: SagaState;
  messageId: string;
  detail: unknown;
}

export interface OrderView {
  id: string;
  customerId: string;
  status: string;
  totalCents: number;
  lines: Line[];
  note: string | null;
  traceId: string | null;
  saga: {
    state: SagaState;
    completedSteps: string[];
    pendingIssueId: string | null;
    paymentAttempts: number;
    paymentRetries: number;
    trackingNumber: string | null;
    cancelReason: string | null;
  };
  timeline: TimelineEntry[];
}

function requestHash(input: CreateOrderInput): string {
  return createHash("sha256").update(JSON.stringify(input)).digest("hex");
}

/** Orders service: owns orders, order_lines and idempotency_keys, and hosts the saga orchestrator. */
export class OrdersService {
  constructor(
    private readonly db: Db,
    private readonly clock: Clock,
    private readonly saga: SagaOrchestrator,
  ) {}

  /**
   * Creates the order, its saga and the saga's first command in one transaction. The Idempotency-Key
   * maps to the order it created: the same key with the same body returns that order, the same key
   * with a different body is a conflict.
   */
  createOrder(input: CreateOrderInput, idempotencyKey: string, parent: Context): CreateOrderResult {
    const hash = requestHash(input);
    return transaction(this.db, () => {
      const existing = this.db.prepare(`SELECT request_hash, order_id FROM idempotency_keys WHERE key = ?`).get(idempotencyKey);
      if (existing) {
        const orderId = String(existing.order_id);
        if (String(existing.request_hash) !== hash) return { kind: "conflict", orderId };
        const order = this.db.prepare(`SELECT status, trace_id FROM orders WHERE id = ?`).get(orderId);
        return {
          kind: "replayed",
          orderId,
          status: String(order?.status),
          traceId: order?.trace_id == null ? null : String(order.trace_id),
        };
      }

      const orderId = `ord-${randomUUID().slice(0, 8)}`;
      const now = this.clock.now();
      const traceId = trace.getSpan(parent)?.spanContext().traceId ?? null;
      const lines: Line[] = input.lines.map((l) => ({ ...l, unitPriceCents: findProduct(l.sku)!.priceCents }));
      const totalCents = lines.reduce((sum, l) => sum + l.quantity * l.unitPriceCents, 0);
      const note = input.note?.trim() ? input.note.trim() : null;

      this.db
        .prepare(
          `INSERT INTO orders (id, customer_id, status, total_cents, payment_token, address, note, trace_id, created_at, updated_at)
           VALUES (?, ?, 'processing', ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(orderId, input.customerId, totalCents, input.paymentToken, JSON.stringify(input.shippingAddress), note, traceId, now, now);
      const insertLine = this.db.prepare(
        `INSERT INTO order_lines (order_id, line_no, sku, quantity, unit_price_cents) VALUES (?, ?, ?, ?, ?)`,
      );
      lines.forEach((l, i) => insertLine.run(orderId, i + 1, l.sku, l.quantity, l.unitPriceCents));
      this.db
        .prepare(`INSERT INTO idempotency_keys (key, request_hash, order_id, created_at) VALUES (?, ?, ?, ?)`)
        .run(idempotencyKey, hash, orderId, now);

      const traceparent = injectTraceparent(parent);
      const saga = this.saga.start(
        orderId,
        {
          customerId: input.customerId,
          lines,
          totalCents,
          paymentToken: input.paymentToken,
          address: input.shippingAddress,
          note,
          completedSteps: [],
          paymentAttempts: 0,
          paymentRetries: 0,
          issueSeq: 0,
        },
        (message) =>
          writeOutbox(this.db, this.clock, { ...message, headers: { ...message.headers, orderId, traceparent } }),
      );
      return { kind: "created", orderId, status: orderStatus(saga.state), traceId };
    });
  }

  getOrder(orderId: string): OrderView | null {
    const row = this.db.prepare(`SELECT * FROM orders WHERE id = ?`).get(orderId);
    const saga = this.saga.load(orderId);
    if (!row || !saga) return null;
    const lines = this.db
      .prepare(`SELECT sku, quantity, unit_price_cents FROM order_lines WHERE order_id = ? ORDER BY line_no`)
      .all(orderId)
      .map((l) => ({ sku: String(l.sku), quantity: Number(l.quantity), unitPriceCents: Number(l.unit_price_cents) }));
    const timeline = this.db
      .prepare(`SELECT * FROM saga_log WHERE order_id = ? ORDER BY id`)
      .all(orderId)
      .map((e) => ({
        at: new Date(Number(e.at)).toISOString(),
        direction: String(e.direction) as TimelineEntry["direction"],
        type: String(e.type),
        state: String(e.state) as SagaState,
        messageId: String(e.message_id),
        detail: json(e.detail),
      }));
    return {
      id: orderId,
      customerId: String(row.customer_id),
      status: String(row.status),
      totalCents: Number(row.total_cents),
      lines,
      note: row.note == null ? null : String(row.note),
      traceId: row.trace_id == null ? null : String(row.trace_id),
      saga: {
        state: saga.state,
        completedSteps: saga.data.completedSteps,
        pendingIssueId: saga.data.pendingIssue?.issueId ?? null,
        paymentAttempts: saga.data.paymentAttempts,
        paymentRetries: saga.data.paymentRetries,
        trackingNumber: saga.data.trackingNumber ?? null,
        cancelReason: saga.data.cancelReason ?? null,
      },
      timeline,
    };
  }
}
