// SQLite store: schema and repositories for orders, sagas, services, messages
// and the outbox.
//
// Author: Animesh Kumar Dubey

import { AsyncLocalStorage } from "node:async_hooks";
import { mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { DatabaseSync } from "node:sqlite";
import type { Line } from "../contracts.js";
import { json, type Clock } from "../db.js";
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

/**
 * One SQLite file holds every table, but each service only touches its own prefix:
 * orders and saga_* (orders service), inv_* (inventory), pay_* (payments), ship_* (shipping),
 * agent_* (issue agent). messages, dead_letters, outbox and processed_messages are infrastructure.
 */
const SCHEMA = `
CREATE TABLE IF NOT EXISTS messages (
  delivery_id  INTEGER PRIMARY KEY AUTOINCREMENT,
  message_id   TEXT NOT NULL,
  topic        TEXT NOT NULL,
  type         TEXT NOT NULL,
  payload      TEXT NOT NULL,
  headers      TEXT NOT NULL,
  attempts     INTEGER NOT NULL DEFAULT 0,
  available_at INTEGER NOT NULL,
  created_at   INTEGER NOT NULL,
  last_error   TEXT
);
CREATE INDEX IF NOT EXISTS messages_topic_available ON messages (topic, available_at);

CREATE TABLE IF NOT EXISTS dead_letters (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  message_id  TEXT NOT NULL,
  topic       TEXT NOT NULL,
  type        TEXT NOT NULL,
  payload     TEXT NOT NULL,
  headers     TEXT NOT NULL,
  attempts    INTEGER NOT NULL,
  last_error  TEXT,
  dead_at     INTEGER NOT NULL,
  replayed_at INTEGER,
  replayed_by TEXT
);

CREATE TABLE IF NOT EXISTS outbox (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  message_id   TEXT NOT NULL UNIQUE,
  topic        TEXT NOT NULL,
  type         TEXT NOT NULL,
  payload      TEXT NOT NULL,
  headers      TEXT NOT NULL,
  created_at   INTEGER NOT NULL,
  published_at INTEGER
);
CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (published_at, id);

CREATE TABLE IF NOT EXISTS processed_messages (
  consumer     TEXT NOT NULL,
  message_id   TEXT NOT NULL,
  processed_at INTEGER NOT NULL,
  PRIMARY KEY (consumer, message_id)
);

CREATE TABLE IF NOT EXISTS orders (
  id            TEXT PRIMARY KEY,
  customer_id   TEXT NOT NULL,
  status        TEXT NOT NULL,
  total_cents   INTEGER NOT NULL,
  payment_token TEXT NOT NULL,
  address       TEXT NOT NULL,
  note          TEXT,
  trace_id      TEXT,
  created_at    INTEGER NOT NULL,
  updated_at    INTEGER NOT NULL,
  placed_by      TEXT,
  placed_by_name TEXT
);
CREATE TABLE IF NOT EXISTS order_lines (
  order_id         TEXT NOT NULL,
  line_no          INTEGER NOT NULL,
  sku              TEXT NOT NULL,
  quantity         INTEGER NOT NULL,
  unit_price_cents INTEGER NOT NULL,
  PRIMARY KEY (order_id, line_no)
);
CREATE TABLE IF NOT EXISTS idempotency_keys (
  key          TEXT PRIMARY KEY,
  request_hash TEXT NOT NULL,
  order_id     TEXT NOT NULL,
  created_at   INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS saga_instances (
  order_id   TEXT PRIMARY KEY,
  state      TEXT NOT NULL,
  data       TEXT NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS saga_log (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  order_id   TEXT NOT NULL,
  at         INTEGER NOT NULL,
  direction  TEXT NOT NULL,
  type       TEXT NOT NULL,
  message_id TEXT NOT NULL,
  state      TEXT NOT NULL,
  detail     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS saga_log_order ON saga_log (order_id, id);

CREATE TABLE IF NOT EXISTS inv_stock (
  sku      TEXT PRIMARY KEY,
  on_hand  INTEGER NOT NULL,
  reserved INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS inv_reservations (
  order_id TEXT NOT NULL,
  sku      TEXT NOT NULL,
  quantity INTEGER NOT NULL,
  PRIMARY KEY (order_id, sku)
);

CREATE TABLE IF NOT EXISTS pay_authorizations (
  id           TEXT PRIMARY KEY,
  order_id     TEXT NOT NULL,
  amount_cents INTEGER NOT NULL,
  status       TEXT NOT NULL,
  created_at   INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS pay_attempts (
  order_id     TEXT NOT NULL,
  attempt      INTEGER NOT NULL,
  outcome      TEXT NOT NULL,
  decline_code TEXT,
  PRIMARY KEY (order_id, attempt)
);

CREATE TABLE IF NOT EXISTS ship_shipments (
  id              TEXT PRIMARY KEY,
  order_id        TEXT NOT NULL UNIQUE,
  tracking_number TEXT NOT NULL,
  created_at      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS agent_calls (
  issue_id   TEXT PRIMARY KEY,
  provider   TEXT NOT NULL,
  raw_output TEXT,
  error      TEXT,
  latency_ms INTEGER NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS agent_decisions (
  issue_id   TEXT PRIMARY KEY,
  order_id   TEXT NOT NULL,
  decision   TEXT NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS agent_reviews (
  id                TEXT PRIMARY KEY,
  issue_id          TEXT NOT NULL UNIQUE,
  order_id          TEXT NOT NULL,
  trigger           TEXT NOT NULL,
  category          TEXT,
  proposed_action   TEXT,
  reasons           TEXT NOT NULL,
  context           TEXT NOT NULL,
  status            TEXT NOT NULL,
  resolution_action TEXT,
  reviewer          TEXT,
  note              TEXT,
  created_at        INTEGER NOT NULL,
  resolved_at       INTEGER,
  reviewer_id       TEXT
);
`;

/** Columns that a file from before sign-in does not have. */
const ADDED = [
  ["orders", "placed_by"],
  ["orders", "placed_by_name"],
  ["dead_letters", "replayed_by"],
  ["agent_reviews", "reviewer_id"],
] as const;

/** Opens (and creates) the SQLite database with the schema above. */
export function openDb(path = ":memory:"): DatabaseSync {
  if (path !== ":memory:") mkdirSync(dirname(path), { recursive: true });
  const db = new DatabaseSync(path);
  db.exec("PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;");
  db.exec(SCHEMA);
  for (const [table, column] of ADDED) {
    const there = db.prepare(`SELECT 1 FROM pragma_table_info(?) WHERE name = ?`).get(table, column);
    if (!there) db.exec(`ALTER TABLE ${table} ADD COLUMN ${column} TEXT`);
  }
  return db;
}

type Row = Record<string, unknown>;
const str = (v: unknown): string | null => (v == null ? null : String(v));

class SqliteOrders implements OrdersRepository {
  constructor(private readonly db: DatabaseSync) {}

  async insert(o: OrderRecord, lines: Line[]): Promise<void> {
    this.db
      .prepare(
        `INSERT INTO orders (id, customer_id, status, total_cents, payment_token, address, note, trace_id, created_at, updated_at, placed_by, placed_by_name)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        o.id,
        o.customerId,
        o.status,
        o.totalCents,
        o.paymentToken,
        JSON.stringify(o.address),
        o.note,
        o.traceId,
        o.createdAt,
        o.updatedAt,
        o.placedBy?.id ?? null,
        o.placedBy?.name ?? null,
      );
    await this.replaceLines(o.id, lines);
  }

  async get(orderId: string): Promise<OrderRecord | null> {
    const r = this.db.prepare(`SELECT * FROM orders WHERE id = ?`).get(orderId);
    if (!r) return null;
    return {
      id: String(r.id),
      customerId: String(r.customer_id),
      status: String(r.status),
      totalCents: Number(r.total_cents),
      paymentToken: String(r.payment_token),
      address: json(r.address),
      note: str(r.note),
      traceId: str(r.trace_id),
      placedBy: r.placed_by == null ? null : { id: String(r.placed_by), name: String(r.placed_by_name) },
      createdAt: Number(r.created_at),
      updatedAt: Number(r.updated_at),
    };
  }

  async lines(orderId: string): Promise<Line[]> {
    return this.db
      .prepare(`SELECT sku, quantity, unit_price_cents FROM order_lines WHERE order_id = ? ORDER BY line_no`)
      .all(orderId)
      .map((l) => ({ sku: String(l.sku), quantity: Number(l.quantity), unitPriceCents: Number(l.unit_price_cents) }));
  }

  async replaceLines(orderId: string, lines: Line[]): Promise<void> {
    this.db.prepare(`DELETE FROM order_lines WHERE order_id = ?`).run(orderId);
    const insert = this.db.prepare(
      `INSERT INTO order_lines (order_id, line_no, sku, quantity, unit_price_cents) VALUES (?, ?, ?, ?, ?)`,
    );
    lines.forEach((l, i) => insert.run(orderId, i + 1, l.sku, l.quantity, l.unitPriceCents));
  }

  async updateStatus(orderId: string, status: string, totalCents: number, now: number): Promise<void> {
    this.db.prepare(`UPDATE orders SET status = ?, total_cents = ?, updated_at = ? WHERE id = ?`).run(status, totalCents, now, orderId);
  }

  async count(): Promise<number> {
    return Number(this.db.prepare(`SELECT COUNT(*) AS n FROM orders`).get()?.n ?? 0);
  }

  async placedBy(accountId: string, orderIds: string[]): Promise<Set<string>> {
    const rows = this.db
      .prepare(`SELECT id FROM orders WHERE placed_by = ? AND id IN (SELECT value FROM json_each(?))`)
      .all(accountId, JSON.stringify(orderIds));
    return new Set(rows.map((r) => String(r.id)));
  }

  async list(options: { status?: string; placedBy?: string; limit: number }): Promise<OrderSummaryRecord[]> {
    const rows = this.db
      .prepare(
        `SELECT o.id, o.customer_id, o.status, s.state AS saga_state, o.total_cents, o.created_at, o.updated_at
         FROM orders o LEFT JOIN saga_instances s ON s.order_id = o.id
         WHERE (?1 IS NULL OR o.status = ?1) AND (?2 IS NULL OR o.placed_by = ?2)
         ORDER BY o.created_at DESC, o.id DESC LIMIT ?3`,
      )
      .all(options.status ?? null, options.placedBy ?? null, options.limit);
    return rows.map((r) => ({
      id: String(r.id),
      customerId: String(r.customer_id),
      status: String(r.status),
      sagaState: str(r.saga_state),
      totalCents: Number(r.total_cents),
      createdAt: Number(r.created_at),
      updatedAt: Number(r.updated_at),
    }));
  }

  async findIdempotencyKey(key: string): Promise<IdempotencyRecord | null> {
    const r = this.db.prepare(`SELECT key, request_hash, order_id FROM idempotency_keys WHERE key = ?`).get(key);
    return r ? { key: String(r.key), requestHash: String(r.request_hash), orderId: String(r.order_id) } : null;
  }

  async insertIdempotencyKey(record: IdempotencyRecord, now: number): Promise<boolean> {
    const result = this.db
      .prepare(`INSERT INTO idempotency_keys (key, request_hash, order_id, created_at) VALUES (?, ?, ?, ?) ON CONFLICT(key) DO NOTHING`)
      .run(record.key, record.requestHash, record.orderId, now);
    return Number(result.changes) === 1;
  }
}

class SqliteSaga implements SagaRepository {
  constructor(private readonly db: DatabaseSync) {}

  async load(orderId: string): Promise<SagaRecord | null> {
    const row = this.db.prepare(`SELECT * FROM saga_instances WHERE order_id = ?`).get(orderId);
    if (!row) return null;
    return { orderId, state: String(row.state) as SagaState, data: json<SagaData>(row.data) };
  }

  async save(saga: SagaRecord, now: number): Promise<void> {
    this.db
      .prepare(
        `INSERT INTO saga_instances (order_id, state, data, updated_at) VALUES (?, ?, ?, ?)
         ON CONFLICT(order_id) DO UPDATE SET state = excluded.state, data = excluded.data, updated_at = excluded.updated_at`,
      )
      .run(saga.orderId, saga.state, JSON.stringify(saga.data), now);
  }

  async appendLog(e: SagaLogEntry): Promise<void> {
    this.db
      .prepare(`INSERT INTO saga_log (order_id, at, direction, type, message_id, state, detail) VALUES (?, ?, ?, ?, ?, ?, ?)`)
      .run(e.orderId, e.at, e.direction, e.type, e.messageId, e.state, JSON.stringify(e.detail));
  }

  async timeline(orderId: string): Promise<SagaLogEntry[]> {
    return this.db
      .prepare(`SELECT * FROM saga_log WHERE order_id = ? ORDER BY id`)
      .all(orderId)
      .map((e) => ({
        orderId,
        at: Number(e.at),
        direction: String(e.direction) as SagaLogEntry["direction"],
        type: String(e.type),
        messageId: String(e.message_id),
        state: String(e.state) as SagaState,
        detail: json(e.detail),
      }));
  }
}

class SqliteInventory implements InventoryRepository {
  constructor(private readonly db: DatabaseSync) {}

  async seed(stock: { sku: string; onHand: number }[]): Promise<void> {
    const upsert = this.db.prepare(`INSERT INTO inv_stock (sku, on_hand, reserved) VALUES (?, ?, 0) ON CONFLICT(sku) DO NOTHING`);
    for (const s of stock) upsert.run(s.sku, s.onHand);
  }

  async available(sku: string): Promise<number> {
    const row = this.db.prepare(`SELECT on_hand - reserved AS free FROM inv_stock WHERE sku = ?`).get(sku);
    return Number(row?.free ?? 0);
  }

  async lockStock(skus: string[]): Promise<Map<string, number>> {
    // BEGIN IMMEDIATE already holds the database write lock for the whole transaction.
    const free = new Map<string, number>();
    for (const sku of [...new Set(skus)].sort()) free.set(sku, await this.available(sku));
    return free;
  }

  async reservationsFor(orderId: string): Promise<{ sku: string; quantity: number }[]> {
    return this.db
      .prepare(`SELECT sku, quantity FROM inv_reservations WHERE order_id = ? ORDER BY sku`)
      .all(orderId)
      .map((r) => ({ sku: String(r.sku), quantity: Number(r.quantity) }));
  }

  async reserve(orderId: string, sku: string, quantity: number): Promise<void> {
    this.db.prepare(`UPDATE inv_stock SET reserved = reserved + ? WHERE sku = ?`).run(quantity, sku);
    this.db.prepare(`INSERT INTO inv_reservations (order_id, sku, quantity) VALUES (?, ?, ?)`).run(orderId, sku, quantity);
  }

  async releaseAll(orderId: string): Promise<void> {
    for (const r of await this.reservationsFor(orderId)) {
      this.db.prepare(`UPDATE inv_stock SET reserved = reserved - ? WHERE sku = ?`).run(r.quantity, r.sku);
    }
    this.db.prepare(`DELETE FROM inv_reservations WHERE order_id = ?`).run(orderId);
  }
}

class SqlitePayments implements PaymentsRepository {
  constructor(private readonly db: DatabaseSync) {}

  async recordAttempt(orderId: string, attempt: number, outcome: string, declineCode: string | null): Promise<void> {
    this.db
      .prepare(`INSERT INTO pay_attempts (order_id, attempt, outcome, decline_code) VALUES (?, ?, ?, ?)`)
      .run(orderId, attempt, outcome, declineCode);
  }

  async insertAuthorization(id: string, orderId: string, amountCents: number, now: number): Promise<void> {
    this.db
      .prepare(`INSERT INTO pay_authorizations (id, order_id, amount_cents, status, created_at) VALUES (?, ?, ?, 'authorized', ?)`)
      .run(id, orderId, amountCents, now);
  }

  async voidAuthorization(id: string): Promise<void> {
    this.db.prepare(`UPDATE pay_authorizations SET status = 'voided' WHERE id = ?`).run(id);
  }

  async authorizations(orderId: string) {
    return this.db
      .prepare(`SELECT id, amount_cents, status FROM pay_authorizations WHERE order_id = ? ORDER BY created_at, id`)
      .all(orderId)
      .map((r) => ({ id: String(r.id), amountCents: Number(r.amount_cents), status: String(r.status) }));
  }
}

class SqliteShipping implements ShippingRepository {
  constructor(private readonly db: DatabaseSync) {}

  async insertShipment(id: string, orderId: string, trackingNumber: string, now: number): Promise<void> {
    this.db
      .prepare(`INSERT INTO ship_shipments (id, order_id, tracking_number, created_at) VALUES (?, ?, ?, ?)`)
      .run(id, orderId, trackingNumber, now);
  }

  async shipment(orderId: string) {
    const row = this.db.prepare(`SELECT id, tracking_number FROM ship_shipments WHERE order_id = ?`).get(orderId);
    return row ? { id: String(row.id), trackingNumber: String(row.tracking_number) } : null;
  }

  async cancelShipment(orderId: string): Promise<void> {
    this.db.prepare(`DELETE FROM ship_shipments WHERE order_id = ?`).run(orderId);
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
    reasons: json<string[]>(row.reasons),
    context: json(row.context),
    status: String(row.status) as ReviewRecord["status"],
    resolutionAction: str(row.resolution_action),
    reviewer: str(row.reviewer),
    note: str(row.note),
    createdAt: Number(row.created_at),
    resolvedAt: row.resolved_at == null ? null : Number(row.resolved_at),
  };
}

class SqliteAgent implements AgentRepository {
  constructor(private readonly db: DatabaseSync) {}

  async decision<T>(issueId: string): Promise<T | null> {
    const row = this.db.prepare(`SELECT decision FROM agent_decisions WHERE issue_id = ?`).get(issueId);
    return row ? json<T>(row.decision) : null;
  }

  async insertDecision(issueId: string, orderId: string, decision: unknown, now: number): Promise<void> {
    this.db
      .prepare(`INSERT INTO agent_decisions (issue_id, order_id, decision, created_at) VALUES (?, ?, ?, ?)`)
      .run(issueId, orderId, JSON.stringify(decision), now);
  }

  async countDecisions(): Promise<number> {
    return Number(this.db.prepare(`SELECT COUNT(*) AS n FROM agent_decisions`).get()?.n ?? 0);
  }

  async decisions<T>(options: { outcome?: string; orderId?: string; limit: number }) {
    const rows = this.db
      .prepare(
        `SELECT issue_id, order_id, decision, created_at FROM agent_decisions
         WHERE json_extract(decision, '$.outcome') = coalesce(?, json_extract(decision, '$.outcome')) AND order_id = coalesce(?, order_id)
         ORDER BY created_at DESC, issue_id DESC LIMIT ?`,
      )
      .all(options.outcome ?? null, options.orderId ?? null, options.limit);
    return rows.map((r) => ({ issueId: String(r.issue_id), orderId: String(r.order_id), decision: json<T>(r.decision), createdAt: Number(r.created_at) }));
  }

  async call(issueId: string): Promise<ModelCallRecord | null> {
    const row = this.db.prepare(`SELECT raw_output, error FROM agent_calls WHERE issue_id = ?`).get(issueId);
    return row ? { raw: str(row.raw_output), error: str(row.error) } : null;
  }

  async insertCall(issueId: string, provider: string, call: ModelCallRecord, latencyMs: number, now: number): Promise<void> {
    this.db
      .prepare(`INSERT INTO agent_calls (issue_id, provider, raw_output, error, latency_ms, created_at) VALUES (?, ?, ?, ?, ?, ?)`)
      .run(issueId, provider, call.raw, call.error, latencyMs, now);
  }

  async insertReview(r: Parameters<AgentRepository["insertReview"]>[0]): Promise<void> {
    this.db
      .prepare(
        `INSERT INTO agent_reviews (id, issue_id, order_id, trigger, category, proposed_action, reasons, context, status, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'open', ?)`,
      )
      .run(r.id, r.issueId, r.orderId, r.trigger, r.category, r.proposedAction, JSON.stringify(r.reasons), JSON.stringify(r.context), r.createdAt);
  }

  async review(id: string): Promise<ReviewRecord | null> {
    const row = this.db.prepare(`SELECT * FROM agent_reviews WHERE id = ?`).get(id);
    return row ? toReview(row) : null;
  }

  async reviews(options: { status?: "open" | "resolved"; limit: number }): Promise<ReviewRecord[]> {
    const rows =
      options.status === "open"
        ? this.db.prepare(`SELECT * FROM agent_reviews WHERE status = 'open' ORDER BY created_at, id LIMIT ?`).all(options.limit)
        : this.db
            .prepare(`SELECT * FROM agent_reviews WHERE status = coalesce(?, status) ORDER BY created_at DESC, id DESC LIMIT ?`)
            .all(options.status ?? null, options.limit);
    return rows.map(toReview);
  }

  async countOpenReviews(): Promise<number> {
    return Number(this.db.prepare(`SELECT COUNT(*) AS n FROM agent_reviews WHERE status = 'open'`).get()?.n ?? 0);
  }

  async resolveReview(id: string, res: { action: string; reviewer: string; reviewerId?: string; note: string | null }, now: number): Promise<void> {
    this.db
      .prepare(`UPDATE agent_reviews SET status = 'resolved', resolution_action = ?, reviewer = ?, reviewer_id = ?, note = ?, resolved_at = ? WHERE id = ?`)
      .run(res.action, res.reviewer, res.reviewerId ?? null, res.note, now, id);
  }
}

function toOutboxRow(row: Row): OutboxRow {
  return {
    id: Number(row.id),
    messageId: String(row.message_id),
    topic: String(row.topic),
    type: String(row.type),
    payload: json(row.payload),
    headers: json<MessageHeaders>(row.headers),
    createdAt: Number(row.created_at),
  };
}

class SqliteOutbox implements OutboxRepository {
  constructor(private readonly db: DatabaseSync) {}

  async append(m: Message, now: number): Promise<void> {
    this.db
      .prepare(`INSERT INTO outbox (message_id, topic, type, payload, headers, created_at) VALUES (?, ?, ?, ?, ?, ?)`)
      .run(m.messageId, m.topic, m.type, JSON.stringify(m.payload), JSON.stringify(m.headers ?? {}), now);
  }

  async pending(): Promise<number> {
    return Number(this.db.prepare(`SELECT COUNT(*) AS n FROM outbox WHERE published_at IS NULL`).get()?.n ?? 0);
  }

  async unpublished(limit: number): Promise<OutboxRow[]> {
    return this.db.prepare(`SELECT * FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT ?`).all(limit).map(toOutboxRow);
  }

  async markPublished(ids: number[], now: number): Promise<void> {
    const mark = this.db.prepare(`UPDATE outbox SET published_at = ? WHERE id = ?`);
    for (const id of ids) mark.run(now, id);
  }

  async byType(type: string): Promise<OutboxRow[]> {
    return this.db.prepare(`SELECT * FROM outbox WHERE type = ? ORDER BY id`).all(type).map(toOutboxRow);
  }
}

class SqliteProcessed implements ProcessedRepository {
  constructor(private readonly db: DatabaseSync) {}

  async has(consumer: string, messageId: string): Promise<boolean> {
    return !!this.db.prepare(`SELECT 1 FROM processed_messages WHERE consumer = ? AND message_id = ?`).get(consumer, messageId);
  }

  async mark(consumer: string, messageId: string, now: number): Promise<void> {
    this.db.prepare(`INSERT INTO processed_messages (consumer, message_id, processed_at) VALUES (?, ?, ?)`).run(consumer, messageId, now);
  }

  async count(): Promise<number> {
    return Number(this.db.prepare(`SELECT COUNT(*) AS n FROM processed_messages`).get()?.n ?? 0);
  }
}

function toDeadLetter(row: Row): DeadLetter {
  return {
    id: Number(row.id),
    messageId: String(row.message_id),
    topic: String(row.topic),
    type: String(row.type),
    payload: json(row.payload),
    headers: json<MessageHeaders>(row.headers),
    attempts: Number(row.attempts),
    lastError: str(row.last_error),
    deadAt: Number(row.dead_at),
    replayedAt: row.replayed_at == null ? null : Number(row.replayed_at),
    replayedBy: str(row.replayed_by),
  };
}

class SqliteDeadLetters implements DeadLetterRepository {
  constructor(private readonly db: DatabaseSync) {}

  async insert(d: Omit<DeadLetter, "id" | "replayedAt" | "replayedBy">): Promise<number> {
    const result = this.db
      .prepare(
        `INSERT INTO dead_letters (message_id, topic, type, payload, headers, attempts, last_error, dead_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(d.messageId, d.topic, d.type, JSON.stringify(d.payload), JSON.stringify(d.headers), d.attempts, d.lastError, d.deadAt);
    return Number(result.lastInsertRowid);
  }

  async list(limit: number): Promise<DeadLetter[]> {
    return this.db.prepare(`SELECT * FROM dead_letters ORDER BY id DESC LIMIT ?`).all(limit).map(toDeadLetter);
  }

  async countNotReplayed(): Promise<number> {
    return Number(this.db.prepare(`SELECT COUNT(*) AS n FROM dead_letters WHERE replayed_at IS NULL`).get()?.n ?? 0);
  }

  async get(id: number): Promise<DeadLetter | null> {
    const row = this.db.prepare(`SELECT * FROM dead_letters WHERE id = ?`).get(id);
    return row ? toDeadLetter(row) : null;
  }

  async markReplayed(id: number, now: number, by?: string): Promise<boolean> {
    const result = this.db
      .prepare(`UPDATE dead_letters SET replayed_at = ?, replayed_by = ? WHERE id = ? AND replayed_at IS NULL`)
      .run(now, by ?? null, id);
    return Number(result.changes) === 1;
  }
}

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

class SqliteQueue implements QueueRepository {
  constructor(private readonly db: DatabaseSync) {}

  async enqueue(m: Message, copies: number, now: number): Promise<void> {
    const insert = this.db.prepare(
      `INSERT INTO messages (message_id, topic, type, payload, headers, available_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
    );
    for (let i = 0; i < copies; i++) {
      insert.run(m.messageId, m.topic, m.type, JSON.stringify(m.payload), JSON.stringify(m.headers), now, now);
    }
  }

  async receive(topic: string, now: number, leaseMs: number): Promise<Delivery | null> {
    const row = this.db
      .prepare(`SELECT * FROM messages WHERE topic = ? AND available_at <= ? ORDER BY available_at, delivery_id LIMIT 1`)
      .get(topic, now);
    if (!row) return null;
    this.db
      .prepare(`UPDATE messages SET attempts = attempts + 1, available_at = ? WHERE delivery_id = ?`)
      .run(now + leaseMs, Number(row.delivery_id));
    return { ...toDelivery(row), attempts: Number(row.attempts) + 1 };
  }

  async remove(deliveryId: number): Promise<void> {
    this.db.prepare(`DELETE FROM messages WHERE delivery_id = ?`).run(deliveryId);
  }

  async reschedule(deliveryId: number, availableAt: number, error: string): Promise<void> {
    this.db.prepare(`UPDATE messages SET available_at = ?, last_error = ? WHERE delivery_id = ?`).run(availableAt, error, deliveryId);
  }

  async release(deliveryId: number, attempts: number, now: number): Promise<void> {
    this.db
      .prepare(
        `UPDATE messages SET attempts = MAX(attempts - 1, 0), available_at = CASE WHEN attempts = ? THEN ? ELSE available_at END
         WHERE delivery_id = ?`,
      )
      .run(attempts, now, deliveryId);
  }

  async nextAvailableAt(): Promise<number | null> {
    const row = this.db.prepare(`SELECT MIN(available_at) AS t FROM messages`).get();
    return row?.t == null ? null : Number(row.t);
  }

  async depth(topic?: string): Promise<number> {
    const row = topic
      ? this.db.prepare(`SELECT COUNT(*) AS n FROM messages WHERE topic = ?`).get(topic)
      : this.db.prepare(`SELECT COUNT(*) AS n FROM messages`).get();
    return Number(row?.n ?? 0);
  }
}

/** Wraps every method of a repository so it runs through fn (the store's serializing lock). */
function guarded<T extends object>(repo: T, run: <R>(call: () => Promise<R>) => Promise<R>): T {
  return new Proxy(repo, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver);
      if (typeof value !== "function") return value;
      return (...args: unknown[]) => run(() => (value as (...a: unknown[]) => Promise<unknown>).apply(target, args));
    },
  });
}

/** SQLITE_BUSY and SQLITE_LOCKED: another process kept the file locked past busy_timeout. Every other error is returned as it is. */
function lockError(err: unknown): unknown {
  const code = (err as { errcode?: unknown } | null)?.errcode;
  return typeof code === "number" && ((code & 0xff) === 5 || (code & 0xff) === 6) ? new StoreUnavailable(err) : err;
}

let savepointSeq = 0;

/**
 * Repositories on one node:sqlite connection. The connection is shared by every async caller, so
 * all access is serialized through one async lock: a transaction holds it from BEGIN to COMMIT,
 * and a repository call outside a transaction holds it for that call. Code running inside a
 * transaction (tracked with AsyncLocalStorage) already holds the lock and runs straight through.
 */
export class SqliteStore implements Store {
  readonly kind = "sqlite" as const;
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
  private readonly direct: Repositories;
  private readonly holder = new AsyncLocalStorage<true>();
  private tail: Promise<unknown> = Promise.resolve();

  constructor(readonly db: DatabaseSync) {
    this.direct = {
      orders: new SqliteOrders(db),
      saga: new SqliteSaga(db),
      inventory: new SqliteInventory(db),
      payments: new SqlitePayments(db),
      shipping: new SqliteShipping(db),
      agent: new SqliteAgent(db),
      outbox: new SqliteOutbox(db),
      processed: new SqliteProcessed(db),
      deadLetters: new SqliteDeadLetters(db),
      queue: new SqliteQueue(db),
    };
    const run = <R>(call: () => Promise<R>) => this.exclusive(call);
    this.orders = guarded(this.direct.orders, run);
    this.saga = guarded(this.direct.saga, run);
    this.inventory = guarded(this.direct.inventory, run);
    this.payments = guarded(this.direct.payments, run);
    this.shipping = guarded(this.direct.shipping, run);
    this.agent = guarded(this.direct.agent, run);
    this.outbox = guarded(this.direct.outbox, run);
    this.processed = guarded(this.direct.processed, run);
    this.deadLetters = guarded(this.direct.deadLetters, run);
    this.queue = guarded(this.direct.queue, run);
  }

  static open(path = ":memory:"): SqliteStore {
    return new SqliteStore(openDb(path));
  }

  private exclusive<R>(call: () => Promise<R>): Promise<R> {
    if (this.holder.getStore()) return call();
    const result = this.tail
      .then(() => this.holder.run(true, call))
      .catch((err: unknown) => {
        throw lockError(err);
      });
    this.tail = result.catch(() => undefined);
    return result;
  }

  transaction<T>(fn: (tx: Repositories) => Promise<T>): Promise<T> {
    return this.exclusive(async () => {
      if (this.db.isTransaction) {
        const name = `sp_${++savepointSeq}`;
        this.db.exec(`SAVEPOINT ${name}`);
        try {
          const result = await fn(this.direct);
          this.db.exec(`RELEASE ${name}`);
          return result;
        } catch (err) {
          this.db.exec(`ROLLBACK TO ${name}; RELEASE ${name}`);
          throw err;
        }
      }
      this.db.exec("BEGIN IMMEDIATE");
      try {
        const result = await fn(this.direct);
        this.db.exec("COMMIT");
        return result;
      } catch (err) {
        this.db.exec("ROLLBACK");
        throw err;
      }
    });
  }

  /** Reads the rows, publishes them without holding the lock (consumers keep working), then marks them. */
  async relayOutbox(limit: number, clock: Clock, publish: (rows: OutboxRow[]) => Promise<void>): Promise<number> {
    const rows = await this.outbox.unpublished(limit);
    if (rows.length === 0) return 0;
    await publish(rows);
    await this.transaction((tx) => tx.outbox.markPublished(rows.map((r) => r.id), clock.now()));
    return rows.length;
  }

  async close(): Promise<void> {
    await this.exclusive(async () => this.db.close());
  }
}
