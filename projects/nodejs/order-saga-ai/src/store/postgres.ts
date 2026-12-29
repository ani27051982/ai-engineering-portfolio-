// Postgres store: repositories for every service, migrations and row locking
// for concurrent workers.
//
// Author: Animesh Kumar Dubey

import { AsyncLocalStorage } from "node:async_hooks";
import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { postgresConfig } from "../config.js";
import type { Line } from "../contracts.js";
import type { Clock } from "../db.js";
import type { DeadLetter, Delivery, Message, MessageHeaders } from "../messaging/broker.js";
import type { SagaData, SagaState } from "../services/saga.js";
import { StoreUnavailable } from "./types.js";
import type {
  AgentRepository,
  DeadLetterRepository,
  IdempotencyRecord,
  InventoryRepository,
  ModelCallRecord,
  OrderRecord,
  OrderSummaryRecord,
  OrdersRepository,
  OutboxRepository,
  OutboxRow,
  PaymentsRepository,
  ProcessedRepository,
  QueueRepository,
  Repositories,
  ReviewRecord,
  SagaLogEntry,
  SagaRecord,
  SagaRepository,
  ShippingRepository,
  Store,
} from "./types.js";

type Row = Record<string, unknown>;
type Query = (text: string, values?: unknown[]) => Promise<pg.QueryResult<Row>>;

/** Epoch milliseconds (the app's clock) to a timestamptz parameter, and back. */
const ts = (ms: number) => new Date(ms);
const ms = (value: unknown): number => (value instanceof Date ? value.getTime() : Number(value));
const msOrNull = (value: unknown): number | null => (value == null ? null : ms(value));
const str = (v: unknown): string | null => (v == null ? null : String(v));
const jsonParam = (value: unknown) => JSON.stringify(value ?? null);

/** Socket and DNS errors, and the SQLSTATEs of a server that is stopping, starting, full, refusing the login or now read-only (a failed-over primary). */
const UNREACHABLE = /^(ECONNREFUSED|ECONNRESET|ETIMEDOUT|EPIPE|EHOSTUNREACH|ENETUNREACH|ENOTFOUND|EAI_AGAIN|08...|28...|57P0[1235]|53300|25006)$/;
/** node-postgres reports a connection that broke, could not be opened in time or gave no answer in time without a code. */
const CONNECTION_LOST = /^Connection terminated|^timeout exceeded when trying to connect|^Query read timeout$|connection error and is not queryable/;

/** Turns an error of the connection (not of the statement) into StoreUnavailable; returns every other error as it is. */
export function connectionError(err: unknown): unknown {
  if (!(err instanceof Error) || err instanceof StoreUnavailable) return err;
  const code = (err as { code?: unknown }).code;
  return (typeof code === "string" && UNREACHABLE.test(code)) || CONNECTION_LOST.test(err.message) ? new StoreUnavailable(err) : err;
}

class PgOrders implements OrdersRepository {
  constructor(private readonly q: Query) {}

  async insert(o: OrderRecord, lines: Line[]): Promise<void> {
    await this.q(
      `INSERT INTO orders.orders (id, customer_id, status, total_cents, payment_token, address, note, trace_id, created_at, updated_at, placed_by, placed_by_name)
       VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10, $11, $12)`,
      [
        o.id,
        o.customerId,
        o.status,
        o.totalCents,
        o.paymentToken,
        jsonParam(o.address),
        o.note,
        o.traceId,
        ts(o.createdAt),
        ts(o.updatedAt),
        o.placedBy?.id ?? null,
        o.placedBy?.name ?? null,
      ],
    );
    await this.insertLines(o.id, lines);
  }

  private async insertLines(orderId: string, lines: Line[]): Promise<void> {
    if (lines.length === 0) return;
    // One statement for all lines: unnest the parallel arrays into rows.
    await this.q(
      `INSERT INTO orders.order_items (order_id, line_no, sku, quantity, unit_price_cents)
       SELECT $1, t.line_no, t.sku, t.quantity, t.unit_price_cents
       FROM unnest($2::smallint[], $3::text[], $4::int[], $5::int[]) AS t(line_no, sku, quantity, unit_price_cents)`,
      [orderId, lines.map((_, i) => i + 1), lines.map((l) => l.sku), lines.map((l) => l.quantity), lines.map((l) => l.unitPriceCents)],
    );
  }

  async get(orderId: string): Promise<OrderRecord | null> {
    const { rows } = await this.q(`SELECT * FROM orders.orders WHERE id = $1`, [orderId]);
    const r = rows[0];
    if (!r) return null;
    return {
      id: String(r.id),
      customerId: String(r.customer_id),
      status: String(r.status),
      totalCents: Number(r.total_cents),
      paymentToken: String(r.payment_token),
      address: r.address as OrderRecord["address"],
      note: str(r.note),
      traceId: str(r.trace_id),
      placedBy: r.placed_by == null ? null : { id: String(r.placed_by), name: String(r.placed_by_name) },
      createdAt: ms(r.created_at),
      updatedAt: ms(r.updated_at),
    };
  }

  async lines(orderId: string): Promise<Line[]> {
    const { rows } = await this.q(
      `SELECT sku, quantity, unit_price_cents FROM orders.order_items WHERE order_id = $1 ORDER BY line_no`,
      [orderId],
    );
    return rows.map((l) => ({ sku: String(l.sku), quantity: Number(l.quantity), unitPriceCents: Number(l.unit_price_cents) }));
  }

  async replaceLines(orderId: string, lines: Line[]): Promise<void> {
    await this.q(`DELETE FROM orders.order_items WHERE order_id = $1`, [orderId]);
    await this.insertLines(orderId, lines);
  }

  async updateStatus(orderId: string, status: string, totalCents: number, now: number): Promise<void> {
    await this.q(`UPDATE orders.orders SET status = $1, total_cents = $2, updated_at = $3 WHERE id = $4`, [status, totalCents, ts(now), orderId]);
  }

  async count(): Promise<number> {
    const { rows } = await this.q(`SELECT count(*)::int AS n FROM orders.orders`);
    return Number(rows[0]?.n ?? 0);
  }

  async placedBy(accountId: string, orderIds: string[]): Promise<Set<string>> {
    const { rows } = await this.q(`SELECT id FROM orders.orders WHERE placed_by = $1 AND id = ANY($2::text[])`, [accountId, orderIds]);
    return new Set(rows.map((r) => String(r.id)));
  }

  async list(options: { status?: string; placedBy?: string; limit: number }): Promise<OrderSummaryRecord[]> {
    const { rows } = await this.q(
      `SELECT o.id, o.customer_id, o.status, s.state AS saga_state, o.total_cents, o.created_at, o.updated_at
       FROM orders.orders o LEFT JOIN orders.saga_instances s ON s.order_id = o.id
       WHERE ($1::text IS NULL OR o.status = $1) AND ($2::text IS NULL OR o.placed_by = $2)
       ORDER BY o.created_at DESC, o.id DESC LIMIT $3`,
      [options.status ?? null, options.placedBy ?? null, options.limit],
    );
    return rows.map((r) => ({
      id: String(r.id),
      customerId: String(r.customer_id),
      status: String(r.status),
      sagaState: str(r.saga_state),
      totalCents: Number(r.total_cents),
      createdAt: ms(r.created_at),
      updatedAt: ms(r.updated_at),
    }));
  }

  async findIdempotencyKey(key: string): Promise<IdempotencyRecord | null> {
    const { rows } = await this.q(`SELECT key, request_hash, order_id FROM orders.idempotency_keys WHERE key = $1`, [key]);
    const r = rows[0];
    return r ? { key: String(r.key), requestHash: String(r.request_hash), orderId: String(r.order_id) } : null;
  }

  async insertIdempotencyKey(record: IdempotencyRecord, now: number): Promise<boolean> {
    // A concurrent insert of the same key waits here until the other transaction ends, then does nothing.
    const result = await this.q(
      `INSERT INTO orders.idempotency_keys (key, request_hash, order_id, created_at) VALUES ($1, $2, $3, $4)
       ON CONFLICT (key) DO NOTHING`,
      [record.key, record.requestHash, record.orderId, ts(now)],
    );
    return result.rowCount === 1;
  }
}

class PgSaga implements SagaRepository {
  constructor(private readonly q: Query) {}

  async load(orderId: string, options: { forUpdate?: boolean } = {}): Promise<SagaRecord | null> {
    const { rows } = await this.q(
      `SELECT state, data FROM orders.saga_instances WHERE order_id = $1${options.forUpdate ? " FOR UPDATE" : ""}`,
      [orderId],
    );
    const r = rows[0];
    return r ? { orderId, state: String(r.state) as SagaState, data: r.data as SagaData } : null;
  }

  async save(saga: SagaRecord, now: number): Promise<void> {
    await this.q(
      `INSERT INTO orders.saga_instances (order_id, state, data, updated_at) VALUES ($1, $2, $3::jsonb, $4)
       ON CONFLICT (order_id) DO UPDATE SET state = excluded.state, data = excluded.data, updated_at = excluded.updated_at`,
      [saga.orderId, saga.state, jsonParam(saga.data), ts(now)],
    );
  }

  async appendLog(e: SagaLogEntry): Promise<void> {
    await this.q(
      `INSERT INTO orders.saga_log (order_id, at, direction, type, message_id, state, detail) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)`,
      [e.orderId, ts(e.at), e.direction, e.type, e.messageId, e.state, jsonParam(e.detail)],
    );
  }

  async timeline(orderId: string): Promise<SagaLogEntry[]> {
    const { rows } = await this.q(`SELECT * FROM orders.saga_log WHERE order_id = $1 ORDER BY id`, [orderId]);
    return rows.map((e) => ({
      orderId,
      at: ms(e.at),
      direction: String(e.direction) as SagaLogEntry["direction"],
      type: String(e.type),
      messageId: String(e.message_id),
      state: String(e.state) as SagaState,
      detail: e.detail,
    }));
  }
}

class PgInventory implements InventoryRepository {
  constructor(private readonly q: Query) {}

  async seed(stock: { sku: string; onHand: number }[]): Promise<void> {
    await this.q(
      `INSERT INTO inventory.stock (sku, on_hand, reserved)
       SELECT sku, on_hand, 0 FROM unnest($1::text[], $2::int[]) AS t(sku, on_hand)
       ON CONFLICT (sku) DO NOTHING`,
      [stock.map((s) => s.sku), stock.map((s) => s.onHand)],
    );
  }

  async available(sku: string): Promise<number> {
    const { rows } = await this.q(`SELECT on_hand - reserved AS free FROM inventory.stock WHERE sku = $1`, [sku]);
    return Number(rows[0]?.free ?? 0);
  }

  async lockStock(skus: string[]): Promise<Map<string, number>> {
    // Row locks taken in SKU order, so two reservations touching the same SKUs cannot deadlock,
    // and the free quantity read here cannot change before this transaction commits.
    const { rows } = await this.q(
      `SELECT sku, on_hand - reserved AS free FROM inventory.stock WHERE sku = ANY($1::text[]) ORDER BY sku FOR UPDATE`,
      [[...new Set(skus)]],
    );
    const free = new Map<string, number>(skus.map((s) => [s, 0]));
    for (const r of rows) free.set(String(r.sku), Number(r.free));
    return free;
  }

  async reservationsFor(orderId: string): Promise<{ sku: string; quantity: number }[]> {
    const { rows } = await this.q(`SELECT sku, quantity FROM inventory.reservations WHERE order_id = $1 ORDER BY sku`, [orderId]);
    return rows.map((r) => ({ sku: String(r.sku), quantity: Number(r.quantity) }));
  }

  async reserve(orderId: string, sku: string, quantity: number): Promise<void> {
    // The CHECK (reserved <= on_hand) constraint is the last line of defence against overselling.
    await this.q(`UPDATE inventory.stock SET reserved = reserved + $1 WHERE sku = $2`, [quantity, sku]);
    await this.q(`INSERT INTO inventory.reservations (order_id, sku, quantity) VALUES ($1, $2, $3)`, [orderId, sku, quantity]);
  }

  async releaseAll(orderId: string): Promise<void> {
    // Same lock order as lockStock, so a release and a reservation over the same SKUs cannot deadlock.
    await this.q(
      `SELECT 1 FROM inventory.stock WHERE sku IN (SELECT sku FROM inventory.reservations WHERE order_id = $1) ORDER BY sku FOR UPDATE`,
      [orderId],
    );
    // Delete the reservations and give their quantities back in one statement.
    await this.q(
      `WITH released AS (DELETE FROM inventory.reservations WHERE order_id = $1 RETURNING sku, quantity)
       UPDATE inventory.stock s SET reserved = s.reserved - r.quantity FROM released r WHERE s.sku = r.sku`,
      [orderId],
    );
  }
}

class PgPayments implements PaymentsRepository {
  constructor(private readonly q: Query) {}

  async recordAttempt(orderId: string, attempt: number, outcome: string, declineCode: string | null): Promise<void> {
    await this.q(`INSERT INTO payments.attempts (order_id, attempt, outcome, decline_code) VALUES ($1, $2, $3, $4)`, [
      orderId,
      attempt,
      outcome,
      declineCode,
    ]);
  }

  async insertAuthorization(id: string, orderId: string, amountCents: number, now: number): Promise<void> {
    await this.q(
      `INSERT INTO payments.authorizations (id, order_id, amount_cents, status, created_at) VALUES ($1, $2, $3, 'authorized', $4)`,
      [id, orderId, amountCents, ts(now)],
    );
  }

  async voidAuthorization(id: string): Promise<void> {
    await this.q(`UPDATE payments.authorizations SET status = 'voided' WHERE id = $1`, [id]);
  }

  async authorizations(orderId: string) {
    const { rows } = await this.q(
      `SELECT id, amount_cents, status FROM payments.authorizations WHERE order_id = $1 ORDER BY created_at, id`,
      [orderId],
    );
    return rows.map((r) => ({ id: String(r.id), amountCents: Number(r.amount_cents), status: String(r.status) }));
  }
}

class PgShipping implements ShippingRepository {
  constructor(private readonly q: Query) {}

  async insertShipment(id: string, orderId: string, trackingNumber: string, now: number): Promise<void> {
    await this.q(`INSERT INTO shipping.shipments (id, order_id, tracking_number, created_at) VALUES ($1, $2, $3, $4)`, [
      id,
      orderId,
      trackingNumber,
      ts(now),
    ]);
  }

  async shipment(orderId: string) {
    const { rows } = await this.q(`SELECT id, tracking_number FROM shipping.shipments WHERE order_id = $1`, [orderId]);
    const r = rows[0];
    return r ? { id: String(r.id), trackingNumber: String(r.tracking_number) } : null;
  }

  async cancelShipment(orderId: string): Promise<void> {
    await this.q(`DELETE FROM shipping.shipments WHERE order_id = $1`, [orderId]);
  }
}

function toReview(row: Row): ReviewRecord {
  return {
    id: String(row.id),
    issueId: String(row.issue_id),
    orderId: String(row.order_id),
    trigger: String(row.trigger) as ReviewRecord["trigger"],
    category: str(row.category),
    proposedAction: str(row.proposed_action),
    reasons: row.reasons as string[],
    context: row.context as ReviewRecord["context"],
    status: String(row.status) as ReviewRecord["status"],
    resolutionAction: str(row.resolution_action),
    reviewer: str(row.reviewer),
    note: str(row.note),
    createdAt: ms(row.created_at),
    resolvedAt: msOrNull(row.resolved_at),
  };
}

class PgAgent implements AgentRepository {
  constructor(private readonly q: Query) {}

  async decision<T>(issueId: string): Promise<T | null> {
    const { rows } = await this.q(`SELECT decision FROM agent.decisions WHERE issue_id = $1`, [issueId]);
    return (rows[0]?.decision as T | undefined) ?? null;
  }

  async insertDecision(issueId: string, orderId: string, decision: unknown, now: number): Promise<void> {
    await this.q(`INSERT INTO agent.decisions (issue_id, order_id, decision, created_at) VALUES ($1, $2, $3::jsonb, $4)`, [
      issueId,
      orderId,
      jsonParam(decision),
      ts(now),
    ]);
  }

  async countDecisions(): Promise<number> {
    const { rows } = await this.q(`SELECT count(*)::int AS n FROM agent.decisions`);
    return Number(rows[0]?.n ?? 0);
  }

  async decisions<T>(options: { outcome?: string; orderId?: string; limit: number }) {
    const { rows } = await this.q(
      `SELECT issue_id, order_id, decision, created_at FROM agent.decisions
       WHERE ($1::text IS NULL OR decision ->> 'outcome' = $1) AND ($2::text IS NULL OR order_id = $2)
       ORDER BY created_at DESC, issue_id DESC LIMIT $3`,
      [options.outcome ?? null, options.orderId ?? null, options.limit],
    );
    return rows.map((r) => ({ issueId: String(r.issue_id), orderId: String(r.order_id), decision: r.decision as T, createdAt: ms(r.created_at) }));
  }

  async call(issueId: string): Promise<ModelCallRecord | null> {
    const { rows } = await this.q(`SELECT raw_output, error FROM agent.model_calls WHERE issue_id = $1`, [issueId]);
    const r = rows[0];
    return r ? { raw: str(r.raw_output), error: str(r.error) } : null;
  }

  async insertCall(issueId: string, provider: string, call: ModelCallRecord, latencyMs: number, now: number): Promise<void> {
    // A second process that called the model for the same issue keeps the first stored output.
    await this.q(
      `INSERT INTO agent.model_calls (issue_id, provider, raw_output, error, latency_ms, created_at) VALUES ($1, $2, $3, $4, $5, $6)
       ON CONFLICT (issue_id) DO NOTHING`,
      [issueId, provider, call.raw, call.error, latencyMs, ts(now)],
    );
  }

  async insertReview(r: Parameters<AgentRepository["insertReview"]>[0]): Promise<void> {
    await this.q(
      `INSERT INTO agent.reviews (id, issue_id, order_id, trigger, category, proposed_action, reasons, context, status, created_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, 'open', $9)`,
      [r.id, r.issueId, r.orderId, r.trigger, r.category, r.proposedAction, jsonParam(r.reasons), jsonParam(r.context), ts(r.createdAt)],
    );
  }

  async review(id: string, options: { forUpdate?: boolean } = {}): Promise<ReviewRecord | null> {
    const { rows } = await this.q(`SELECT * FROM agent.reviews WHERE id = $1${options.forUpdate ? " FOR UPDATE" : ""}`, [id]);
    return rows[0] ? toReview(rows[0]) : null;
  }

  async reviews(options: { status?: "open" | "resolved"; limit: number }): Promise<ReviewRecord[]> {
    // The literal 'open' lets the query use the partial index reviews_open.
    const { rows } =
      options.status === "open"
        ? await this.q(`SELECT * FROM agent.reviews WHERE status = 'open' ORDER BY created_at, id LIMIT $1`, [options.limit])
        : await this.q(`SELECT * FROM agent.reviews WHERE $1::text IS NULL OR status = $1 ORDER BY created_at DESC, id DESC LIMIT $2`, [
            options.status ?? null,
            options.limit,
          ]);
    return rows.map(toReview);
  }

  async countOpenReviews(): Promise<number> {
    const { rows } = await this.q(`SELECT count(*)::int AS n FROM agent.reviews WHERE status = 'open'`);
    return Number(rows[0]?.n ?? 0);
  }

  async resolveReview(id: string, res: { action: string; reviewer: string; reviewerId?: string; note: string | null }, now: number): Promise<void> {
    await this.q(
      `UPDATE agent.reviews SET status = 'resolved', resolution_action = $1, reviewer = $2, reviewer_id = $3, note = $4, resolved_at = $5
       WHERE id = $6`,
      [res.action, res.reviewer, res.reviewerId ?? null, res.note, ts(now), id],
    );
  }
}

function toOutboxRow(row: Row): OutboxRow {
  return {
    id: Number(row.id),
    messageId: String(row.message_id),
    topic: String(row.topic),
    type: String(row.type),
    payload: row.payload,
    headers: row.headers as MessageHeaders,
    createdAt: ms(row.created_at),
  };
}

class PgOutbox implements OutboxRepository {
  constructor(private readonly q: Query) {}

  async append(m: Message, now: number): Promise<void> {
    await this.q(
      `INSERT INTO messaging.outbox (message_id, topic, type, payload, headers, created_at) VALUES ($1, $2, $3, $4::jsonb, $5::jsonb, $6)`,
      [m.messageId, m.topic, m.type, jsonParam(m.payload), jsonParam(m.headers ?? {}), ts(now)],
    );
  }

  async pending(): Promise<number> {
    const { rows } = await this.q(`SELECT count(*)::int AS n FROM messaging.outbox WHERE published_at IS NULL`);
    return Number(rows[0]?.n ?? 0);
  }

  async unpublished(limit: number): Promise<OutboxRow[]> {
    const { rows } = await this.q(`SELECT * FROM messaging.outbox WHERE published_at IS NULL ORDER BY id LIMIT $1`, [limit]);
    return rows.map(toOutboxRow);
  }

  async markPublished(ids: number[], now: number): Promise<void> {
    await this.q(`UPDATE messaging.outbox SET published_at = $1 WHERE id = ANY($2::bigint[])`, [ts(now), ids]);
  }

  async byType(type: string): Promise<OutboxRow[]> {
    const { rows } = await this.q(`SELECT * FROM messaging.outbox WHERE type = $1 ORDER BY id`, [type]);
    return rows.map(toOutboxRow);
  }
}

class PgProcessed implements ProcessedRepository {
  constructor(private readonly q: Query) {}

  async has(consumer: string, messageId: string): Promise<boolean> {
    const { rowCount } = await this.q(`SELECT 1 FROM messaging.processed_messages WHERE consumer = $1 AND message_id = $2`, [
      consumer,
      messageId,
    ]);
    return (rowCount ?? 0) > 0;
  }

  async mark(consumer: string, messageId: string, now: number): Promise<void> {
    await this.q(`INSERT INTO messaging.processed_messages (consumer, message_id, processed_at) VALUES ($1, $2, $3)`, [
      consumer,
      messageId,
      ts(now),
    ]);
  }

  async count(): Promise<number> {
    const { rows } = await this.q(`SELECT count(*)::int AS n FROM messaging.processed_messages`);
    return Number(rows[0]?.n ?? 0);
  }
}

function toDeadLetter(row: Row): DeadLetter {
  return {
    id: Number(row.id),
    messageId: String(row.message_id),
    topic: String(row.topic),
    type: String(row.type),
    payload: row.payload,
    headers: row.headers as MessageHeaders,
    attempts: Number(row.attempts),
    lastError: str(row.last_error),
    deadAt: ms(row.dead_at),
    replayedAt: msOrNull(row.replayed_at),
    replayedBy: str(row.replayed_by),
  };
}

class PgDeadLetters implements DeadLetterRepository {
  constructor(private readonly q: Query) {}

  async insert(d: Omit<DeadLetter, "id" | "replayedAt" | "replayedBy">): Promise<number> {
    const { rows } = await this.q(
      `INSERT INTO messaging.dead_letters (message_id, topic, type, payload, headers, attempts, last_error, dead_at)
       VALUES ($1, $2, $3, $4::jsonb, $5::jsonb, $6, $7, $8) RETURNING id`,
      [d.messageId, d.topic, d.type, jsonParam(d.payload), jsonParam(d.headers), d.attempts, d.lastError, ts(d.deadAt)],
    );
    return Number(rows[0]!.id);
  }

  async list(limit: number): Promise<DeadLetter[]> {
    const { rows } = await this.q(`SELECT * FROM messaging.dead_letters ORDER BY id DESC LIMIT $1`, [limit]);
    return rows.map(toDeadLetter);
  }

  async countNotReplayed(): Promise<number> {
    const { rows } = await this.q(`SELECT count(*)::int AS n FROM messaging.dead_letters WHERE replayed_at IS NULL`);
    return Number(rows[0]?.n ?? 0);
  }

  async get(id: number): Promise<DeadLetter | null> {
    const { rows } = await this.q(`SELECT * FROM messaging.dead_letters WHERE id = $1`, [id]);
    return rows[0] ? toDeadLetter(rows[0]) : null;
  }

  async markReplayed(id: number, now: number, by?: string): Promise<boolean> {
    const { rowCount } = await this.q(
      `UPDATE messaging.dead_letters SET replayed_at = $1, replayed_by = $2 WHERE id = $3 AND replayed_at IS NULL`,
      [ts(now), by ?? null, id],
    );
    return rowCount === 1;
  }
}

class PgQueue implements QueueRepository {
  constructor(private readonly q: Query) {}

  async enqueue(m: Message, copies: number, now: number): Promise<void> {
    await this.q(
      `INSERT INTO messaging.queue_messages (message_id, topic, type, payload, headers, available_at, created_at)
       SELECT $1, $2, $3, $4::jsonb, $5::jsonb, $6, $6 FROM generate_series(1, $7::int)`,
      [m.messageId, m.topic, m.type, jsonParam(m.payload), jsonParam(m.headers), ts(now), copies],
    );
  }

  async receive(topic: string, now: number, leaseMs: number): Promise<Delivery | null> {
    // SKIP LOCKED: competing consumers each lease a different message instead of waiting on one row.
    const { rows } = await this.q(
      `UPDATE messaging.queue_messages SET attempts = attempts + 1, available_at = $3
       WHERE delivery_id = (
         SELECT delivery_id FROM messaging.queue_messages
         WHERE topic = $1 AND available_at <= $2
         ORDER BY available_at, delivery_id
         LIMIT 1
         FOR UPDATE SKIP LOCKED)
       RETURNING *`,
      [topic, ts(now), ts(now + leaseMs)],
    );
    const r = rows[0];
    if (!r) return null;
    return {
      deliveryId: Number(r.delivery_id),
      messageId: String(r.message_id),
      topic: String(r.topic),
      type: String(r.type),
      payload: r.payload,
      headers: r.headers as MessageHeaders,
      attempts: Number(r.attempts),
    };
  }

  async remove(deliveryId: number): Promise<void> {
    await this.q(`DELETE FROM messaging.queue_messages WHERE delivery_id = $1`, [deliveryId]);
  }

  async reschedule(deliveryId: number, availableAt: number, error: string): Promise<void> {
    await this.q(`UPDATE messaging.queue_messages SET available_at = $1, last_error = $2 WHERE delivery_id = $3`, [
      ts(availableAt),
      error,
      deliveryId,
    ]);
  }

  async release(deliveryId: number, attempts: number, now: number): Promise<void> {
    await this.q(
      `UPDATE messaging.queue_messages
       SET attempts = greatest(attempts - 1, 0), available_at = CASE WHEN attempts = $2 THEN $3 ELSE available_at END
       WHERE delivery_id = $1`,
      [deliveryId, attempts, ts(now)],
    );
  }

  async nextAvailableAt(): Promise<number | null> {
    const { rows } = await this.q(`SELECT min(available_at) AS t FROM messaging.queue_messages`);
    return msOrNull(rows[0]?.t);
  }

  async depth(topic?: string): Promise<number> {
    const { rows } = topic
      ? await this.q(`SELECT count(*)::int AS n FROM messaging.queue_messages WHERE topic = $1`, [topic])
      : await this.q(`SELECT count(*)::int AS n FROM messaging.queue_messages`);
    return Number(rows[0]?.n ?? 0);
  }
}

/** The migrations folder: next to src/ when run with tsx, next to dist/ in the built image. */
export function migrationsDir(): string {
  for (const relative of ["../../migrations", "../../../migrations"]) {
    const dir = fileURLToPath(new URL(relative, import.meta.url));
    if (existsSync(dir)) return dir;
  }
  throw new Error("migrations directory not found");
}

/**
 * Applies pending migrations with node-pg-migrate (plain SQL files in migrations/). Its advisory
 * lock makes concurrent starts of several replicas safe: the others wait, then find nothing to do.
 */
export async function runMigrations(
  databaseUrl: string,
  log: (message: string) => void = () => {},
  caCert?: string,
): Promise<string[]> {
  const { runner } = await import("node-pg-migrate");
  // A client config rather than the URL, so the migrations use the same TLS settings as the pool.
  const { connectionString, ssl } = postgresConfig(databaseUrl, caCert);
  const applied = await runner({
    databaseUrl: { connectionString, ...(ssl !== undefined ? { ssl } : {}) },
    dir: migrationsDir(),
    direction: "up",
    migrationsTable: "pgmigrations",
    migrationsSchema: "public",
    checkOrder: true,
    advisoryLockMode: "wait",
    logger: { info: log, warn: log, error: log, debug: () => {} },
  });
  return applied.map((m) => m.name);
}

export interface PostgresOptions {
  /** DATABASE_URL; its sslmode decides TLS (see postgresConfig in config.ts). */
  databaseUrl: string;
  /** DATABASE_CA_CERT (PEM): verifies the server certificate. */
  caCert?: string;
  poolMax?: number;
  /**
   * How long to wait for the answer to one statement (10 s). A host that is lost closes nothing, and
   * without this limit a statement would wait until the operating system gives its connection up.
   */
  queryTimeoutMs?: number;
  applicationName?: string;
}

let savepointSeq = 0;

/**
 * Repositories on a pg connection pool. transaction() checks out one client and runs fn with it
 * as the ambient connection (AsyncLocalStorage): every repository call inside fn, on the tx
 * argument or on the store itself, uses that client. A transaction() inside another becomes a
 * savepoint on the same client. Outside a transaction each call borrows any pooled connection.
 */
export class PostgresStore implements Store {
  readonly kind = "postgres" as const;
  readonly pool: pg.Pool;
  readonly orders: OrdersRepository;
  readonly saga: SagaRepository;
  readonly inventory: InventoryRepository;
  readonly payments: PaymentsRepository;
  readonly shipping: ShippingRepository;
  readonly agent: AgentRepository;
  readonly outbox: OutboxRepository;
  readonly processed: ProcessedRepository;
  readonly deadLetters: DeadLetterRepository;
  readonly queue: QueueRepository;
  private readonly ambient = new AsyncLocalStorage<pg.PoolClient>();
  private readonly repos: Repositories;

  constructor(options: PostgresOptions) {
    const { connectionString, ssl } = postgresConfig(options.databaseUrl, options.caCert);
    this.pool = new pg.Pool({
      connectionString,
      ...(ssl !== undefined ? { ssl } : {}),
      max: options.poolMax ?? 10,
      idleTimeoutMillis: 30_000,
      connectionTimeoutMillis: 5_000,
      query_timeout: options.queryTimeoutMs ?? 10_000,
      application_name: options.applicationName ?? "order-saga-ai",
    });
    // An idle client that loses its connection must not crash the process; the pool replaces it.
    this.pool.on("error", (err) => console.error(`[postgres] idle client error: ${err.message}`));
    const q: Query = async (text, values) => {
      try {
        return await (this.ambient.getStore() ?? this.pool).query<Row>(text, values);
      } catch (err) {
        throw connectionError(err);
      }
    };
    this.repos = {
      orders: new PgOrders(q),
      saga: new PgSaga(q),
      inventory: new PgInventory(q),
      payments: new PgPayments(q),
      shipping: new PgShipping(q),
      agent: new PgAgent(q),
      outbox: new PgOutbox(q),
      processed: new PgProcessed(q),
      deadLetters: new PgDeadLetters(q),
      queue: new PgQueue(q),
    };
    ({
      orders: this.orders,
      saga: this.saga,
      inventory: this.inventory,
      payments: this.payments,
      shipping: this.shipping,
      agent: this.agent,
      outbox: this.outbox,
      processed: this.processed,
      deadLetters: this.deadLetters,
      queue: this.queue,
    } = this.repos);
  }

  /** Runs pending migrations, then returns a store on a fresh pool. */
  static async open(options: PostgresOptions & { migrate?: boolean; log?: (message: string) => void }): Promise<PostgresStore> {
    if (options.migrate !== false) await runMigrations(options.databaseUrl, options.log, options.caCert);
    const store = new PostgresStore(options);
    await store.pool.query("SELECT 1");
    return store;
  }

  async transaction<T>(fn: (tx: Repositories) => Promise<T>): Promise<T> {
    const current = this.ambient.getStore();
    if (current) {
      const name = `sp_${++savepointSeq}`;
      await current.query(`SAVEPOINT ${name}`);
      try {
        const result = await fn(this.repos);
        await current.query(`RELEASE SAVEPOINT ${name}`);
        return result;
      } catch (err) {
        await current.query(`ROLLBACK TO SAVEPOINT ${name}`);
        throw err;
      }
    }
    const failed = (err: unknown) => {
      throw connectionError(err);
    };
    const client = await this.pool.connect().catch(failed);
    let broken = false;
    // The pool listens for errors only on idle clients. Without this listener a connection that breaks
    // between two statements (the relay waits for Kafka's ack here) would end the process.
    const onError = () => {
      broken = true;
    };
    client.on("error", onError);
    try {
      await client.query("BEGIN").catch(failed);
      const result = await this.ambient.run(client, () => fn(this.repos));
      await client.query("COMMIT").catch(failed);
      return result;
    } catch (err) {
      // A lost connection is closed, which ends its transaction: a ROLLBACK would wait for one more timeout.
      if (err instanceof StoreUnavailable) broken = true;
      else {
        await client.query("ROLLBACK").catch(() => {
          broken = true;
        });
      }
      throw err;
    } finally {
      client.removeListener("error", onError);
      client.release(broken);
    }
  }

  /**
   * Claims rows with FOR UPDATE SKIP LOCKED and keeps them locked while publish runs, so another
   * relay replica skips them instead of sending them too; marks them in the same transaction.
   * A crash before COMMIT releases the locks and the rows are sent again later (at least once).
   */
  async relayOutbox(limit: number, clock: Clock, publish: (rows: OutboxRow[]) => Promise<void>): Promise<number> {
    return this.transaction(async (tx) => {
      const { rows } = await this.ambient
        .getStore()!
        .query<Row>(`SELECT * FROM messaging.outbox WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, [limit])
        .catch((err: unknown) => {
          throw connectionError(err);
        });
      if (rows.length === 0) return 0;
      const claimed = rows.map(toOutboxRow);
      await publish(claimed);
      await tx.outbox.markPublished(
        claimed.map((r) => r.id),
        clock.now(),
      );
      return claimed.length;
    });
  }

  /** Empties every table of the application (tests and `npm run demo -- --reset`); keeps the schema. */
  async truncateAll(): Promise<void> {
    await this.pool.query(
      `TRUNCATE orders.orders, orders.order_items, orders.idempotency_keys, orders.saga_instances, orders.saga_log,
                inventory.stock, inventory.reservations, payments.authorizations, payments.attempts, shipping.shipments,
                agent.model_calls, agent.decisions, agent.reviews,
                messaging.outbox, messaging.processed_messages, messaging.dead_letters, messaging.queue_messages
       RESTART IDENTITY CASCADE`,
    );
  }

  async close(): Promise<void> {
    await this.pool.end();
  }
}
