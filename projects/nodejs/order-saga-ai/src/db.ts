import { mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { DatabaseSync } from "node:sqlite";

export type Db = DatabaseSync;

/** Injectable time source so tests can move time forward without sleeping. */
export interface Clock {
  now(): number;
}

export const systemClock: Clock = { now: () => Date.now() };

export class ManualClock implements Clock {
  constructor(private current = 1_700_000_000_000) {}
  now(): number {
    return this.current;
  }
  advance(ms: number): void {
    this.current += ms;
  }
  set(ms: number): void {
    this.current = Math.max(this.current, ms);
  }
}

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
  replayed_at INTEGER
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
  updated_at    INTEGER NOT NULL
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
  resolved_at       INTEGER
);
`;

export function openDb(path = ":memory:"): Db {
  if (path !== ":memory:") mkdirSync(dirname(path), { recursive: true });
  const db = new DatabaseSync(path);
  db.exec("PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;");
  db.exec(SCHEMA);
  return db;
}

let savepointSeq = 0;

/** Runs fn atomically. Nested calls use savepoints so an inner failure rolls back only its own writes. */
export function transaction<T>(db: Db, fn: () => T): T {
  if (db.isTransaction) {
    const name = `sp_${++savepointSeq}`;
    db.exec(`SAVEPOINT ${name}`);
    try {
      const result = fn();
      db.exec(`RELEASE ${name}`);
      return result;
    } catch (err) {
      db.exec(`ROLLBACK TO ${name}; RELEASE ${name}`);
      throw err;
    }
  }
  db.exec("BEGIN IMMEDIATE");
  try {
    const result = fn();
    db.exec("COMMIT");
    return result;
  } catch (err) {
    db.exec("ROLLBACK");
    throw err;
  }
}

export function json<T>(value: unknown): T {
  return JSON.parse(String(value)) as T;
}
