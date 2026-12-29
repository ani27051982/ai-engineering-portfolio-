// Orders service: order input schema, idempotent creation and the order view
// with its timeline.
//
// Author: Animesh Kumar Dubey

import { createHash, randomUUID } from "node:crypto";
import { trace, type Context } from "@opentelemetry/api";
import { z } from "zod";
import { findProduct } from "../catalog.js";
import type { Line } from "../contracts.js";
import type { Cache } from "../cache.js";
import type { Clock } from "../db.js";
import { writeOutbox } from "../messaging/outbox.js";
import type { Placer, Store } from "../store/types.js";
import { storableString } from "../text.js";
import { injectTraceparent } from "../tracing.js";
import { orderStatus, withoutPaymentToken, type SagaOrchestrator, type SagaState } from "./saga.js";

export const CreateOrderSchema = z.object({
  customerId: storableString().min(1).max(64),
  lines: z
    .array(
      z.object({
        sku: z.string().refine((sku) => findProduct(sku) !== undefined, { message: "unknown sku" }),
        quantity: z.number().int().min(1).max(20),
      }),
    )
    .min(1)
    .max(20),
  paymentToken: storableString().min(1).max(64),
  shippingAddress: z.object({
    name: storableString().max(100),
    street: storableString().max(200),
    city: storableString().max(100),
    postalCode: storableString().max(20),
    country: storableString().length(2),
  }),
  note: storableString().max(500).optional(),
});
export type CreateOrderInput = z.infer<typeof CreateOrderSchema>;

export type CreateOrderResult =
  | { kind: "created" | "replayed"; orderId: string; status: string; traceId: string | null }
  | { kind: "conflict"; orderId: string }
  /** Another request with the same key is being processed right now (seen through the Redis reservation). */
  | { kind: "in_progress" };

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
  placedBy: Placer | null;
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

export function requestHash(input: CreateOrderInput): string {
  return createHash("sha256").update(JSON.stringify(input)).digest("hex");
}

/** Two requests with one key raced past each other; the loser's transaction rolls back and it replays. */
class IdempotencyRace extends Error {}

/**
 * Orders service: owns orders, order_items and idempotency_keys, and hosts the saga orchestrator.
 * The database is the system of record for idempotency keys; Redis, when configured, sits in front
 * of it so concurrent retries on different replicas see a reservation before either commits.
 */
export class OrdersService {
  constructor(
    private readonly store: Store,
    private readonly clock: Clock,
    private readonly saga: SagaOrchestrator,
    private readonly cache: Cache,
  ) {}

  /**
   * Creates the order, its saga and the saga's first command in one transaction. The Idempotency-Key
   * maps to the order it created: the same key with the same body returns that order, the same key
   * with a different body is a conflict. Each account has its own keys, so nobody gets an answer
   * about somebody else's order by guessing a key.
   */
  async createOrder(input: CreateOrderInput, key: string, parent: Context, placedBy: Placer | null = null): Promise<CreateOrderResult> {
    const idempotencyKey = placedBy ? `${placedBy.id}/${key}` : key;
    const hash = requestHash(input);
    const reservation = await this.cache.reserveIdempotencyKey(idempotencyKey, hash);
    if (reservation.kind === "done") {
      if (reservation.requestHash !== hash) return { kind: "conflict", orderId: reservation.orderId };
      const order = await this.store.orders.get(reservation.orderId);
      if (order) return { kind: "replayed", orderId: order.id, status: order.status, traceId: reservation.traceId };
      // The cache knows an order the database does not (restored database): fall through to the database.
    }
    if (reservation.kind === "in_progress") return { kind: "in_progress" };

    try {
      const result = await this.createInDatabase(input, idempotencyKey, hash, parent, placedBy).catch(async (err) => {
        if (!(err instanceof IdempotencyRace)) throw err;
        return this.createInDatabase(input, idempotencyKey, hash, parent, placedBy);
      });
      if (result.kind !== "conflict" && result.kind !== "in_progress") {
        await this.cache.completeIdempotencyKey(idempotencyKey, { requestHash: hash, orderId: result.orderId, traceId: result.traceId });
      } else if (reservation.kind === "reserved") {
        await this.cache.releaseIdempotencyKey(idempotencyKey);
      }
      return result;
    } catch (err) {
      // Nothing was committed: free the key so the client's retry is not told "in progress".
      if (reservation.kind === "reserved") await this.cache.releaseIdempotencyKey(idempotencyKey);
      throw err;
    }
  }

  private createInDatabase(
    input: CreateOrderInput,
    idempotencyKey: string,
    hash: string,
    parent: Context,
    placedBy: Placer | null,
  ): Promise<CreateOrderResult> {
    return this.store.transaction(async (tx) => {
      const existing = await tx.orders.findIdempotencyKey(idempotencyKey);
      if (existing) {
        if (existing.requestHash !== hash) return { kind: "conflict", orderId: existing.orderId };
        const order = await tx.orders.get(existing.orderId);
        return { kind: "replayed", orderId: existing.orderId, status: String(order?.status), traceId: order?.traceId ?? null };
      }

      const orderId = `ord-${randomUUID().slice(0, 8)}`;
      const now = this.clock.now();
      const traceId = trace.getSpan(parent)?.spanContext().traceId ?? null;
      const lines: Line[] = input.lines.map((l) => ({ ...l, unitPriceCents: findProduct(l.sku)!.priceCents }));
      const totalCents = lines.reduce((sum, l) => sum + l.quantity * l.unitPriceCents, 0);
      const note = input.note?.trim() ? input.note.trim() : null;

      await tx.orders.insert(
        {
          id: orderId,
          customerId: input.customerId,
          status: "processing",
          totalCents,
          paymentToken: input.paymentToken,
          address: input.shippingAddress,
          note,
          traceId,
          placedBy,
          createdAt: now,
          updatedAt: now,
        },
        lines,
      );
      // On Postgres a concurrent transaction with the same key makes this insert wait, then do nothing.
      if (!(await tx.orders.insertIdempotencyKey({ key: idempotencyKey, requestHash: hash, orderId }, now))) {
        throw new IdempotencyRace(idempotencyKey);
      }

      const traceparent = injectTraceparent(parent);
      const saga = await this.saga.start(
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
        {
          tx,
          emit: (message) => writeOutbox(tx, this.clock, { ...message, headers: { ...message.headers, orderId, traceparent } }),
        },
      );
      return { kind: "created", orderId, status: orderStatus(saga), traceId };
    });
  }

  /** The order view, through the Redis cache when configured (invalidated by the saga after each change). */
  async getOrder(orderId: string): Promise<OrderView | null> {
    const view = await this.cache.orderView(orderId, () => this.loadOrder(orderId));
    // While a new version rolls out, a replica from before sign-in still caches views without placedBy.
    return view && view.placedBy === undefined ? this.loadOrder(orderId) : view;
  }

  async loadOrder(orderId: string): Promise<OrderView | null> {
    const [row, saga, lines, log] = await Promise.all([
      this.store.orders.get(orderId),
      this.saga.load(orderId),
      this.store.orders.lines(orderId),
      this.store.saga.timeline(orderId),
    ]);
    if (!row || !saga) return null;
    return {
      id: orderId,
      customerId: row.customerId,
      status: row.status,
      totalCents: row.totalCents,
      lines,
      note: row.note,
      traceId: row.traceId,
      placedBy: row.placedBy,
      saga: {
        state: saga.state,
        completedSteps: saga.data.completedSteps,
        pendingIssueId: saga.data.pendingIssue?.issueId ?? null,
        paymentAttempts: saga.data.paymentAttempts,
        paymentRetries: saga.data.paymentRetries,
        trackingNumber: saga.data.trackingNumber ?? null,
        cancelReason: saga.data.cancelReason ?? null,
      },
      timeline: log.map((e) => ({
        at: new Date(e.at).toISOString(),
        direction: e.direction,
        type: e.type,
        state: e.state,
        messageId: e.messageId,
        // Entries written by earlier versions still hold the token.
        detail: withoutPaymentToken(e.detail),
      })),
    };
  }
}
