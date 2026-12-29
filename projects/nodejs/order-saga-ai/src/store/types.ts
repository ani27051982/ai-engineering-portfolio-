// Author: Animesh Kumar Dubey

/**
 * Repository interfaces: every read and write of service state goes through these. Two
 * implementations exist, with the same behaviour and the same tests:
 *
 *   SqliteStore    node:sqlite, one file or :memory:, the offline default (tests, demo, plain npm start)
 *   PostgresStore  pg pool, per-service schemas, migrations by node-pg-migrate (DATABASE_URL set)
 *
 * Each service owns its repository (orders, saga, inventory, payments, shipping, agent); outbox,
 * processed messages, dead letters and the database queue are messaging infrastructure.
 */
import type { Address, IssueContext, Line } from "../contracts.js";
import type { Clock } from "../db.js";
import type { DeadLetter, Delivery, Message, MessageHeaders } from "../messaging/broker.js";
import type { SagaData, SagaState } from "../services/saga.js";

export type DatabaseKind = "sqlite" | "postgres";

/**
 * The database could not be asked (down, restarting, failing over, locked by another process). It
 * says nothing about the message being handled, so consumers hold the message and use up none of
 * its attempts. Both stores throw it; every other database error is an ordinary failure.
 */
export class StoreUnavailable extends Error {
  constructor(cause: unknown) {
    const err = cause as Error & { errors?: Error[] };
    // A refused connection to a name with several addresses is an AggregateError with an empty message.
    super(err.message || err.errors?.[0]?.message || "the database is unreachable", { cause });
    this.name = "StoreUnavailable";
  }
}

/** A person or a shop: the account's id in Keycloak, and the name it had. */
export interface Placer {
  id: string;
  name: string;
}

export interface OrderRecord {
  id: string;
  customerId: string;
  status: string;
  totalCents: number;
  paymentToken: string;
  address: Address;
  note: string | null;
  traceId: string | null;
  /** Who placed it; null for an order from before sign-in, or without it. */
  placedBy: Placer | null;
  createdAt: number;
  updatedAt: number;
}

/** One row of the operations list: no payment token or address. */
export interface OrderSummaryRecord {
  id: string;
  customerId: string;
  status: string;
  sagaState: string | null;
  totalCents: number;
  createdAt: number;
  updatedAt: number;
}

export interface IdempotencyRecord {
  key: string;
  requestHash: string;
  orderId: string;
}

export interface OrdersRepository {
  insert(order: OrderRecord, lines: Line[]): Promise<void>;
  get(orderId: string): Promise<OrderRecord | null>;
  lines(orderId: string): Promise<Line[]>;
  /** Replaces every line of the order (after a partial shipment or a substitution). */
  replaceLines(orderId: string, lines: Line[]): Promise<void>;
  updateStatus(orderId: string, status: string, totalCents: number, now: number): Promise<void>;
  count(): Promise<number>;
  /** Newest first, optionally one status or the orders of one account only. */
  list(options: { status?: string; placedBy?: string; limit: number }): Promise<OrderSummaryRecord[]>;
  /** Which of these orders the account placed. */
  placedBy(accountId: string, orderIds: string[]): Promise<Set<string>>;
  findIdempotencyKey(key: string): Promise<IdempotencyRecord | null>;
  /** False when the key already exists; the caller then reads the existing record. */
  insertIdempotencyKey(record: IdempotencyRecord, now: number): Promise<boolean>;
}

export interface SagaRecord {
  orderId: string;
  state: SagaState;
  data: SagaData;
}

export interface SagaLogEntry {
  orderId: string;
  at: number;
  direction: "in" | "out" | "ignored";
  type: string;
  messageId: string;
  state: SagaState;
  detail: unknown;
}

export interface SagaRepository {
  /** forUpdate locks the row until the transaction ends (Postgres); SQLite serializes writers anyway. */
  load(orderId: string, options?: { forUpdate?: boolean }): Promise<SagaRecord | null>;
  save(saga: SagaRecord, now: number): Promise<void>;
  appendLog(entry: SagaLogEntry): Promise<void>;
  timeline(orderId: string): Promise<SagaLogEntry[]>;
}

export interface InventoryRepository {
  /** Inserts catalog stock for SKUs that have no row yet. */
  seed(stock: { sku: string; onHand: number }[]): Promise<void>;
  available(sku: string): Promise<number>;
  /** Free quantity per SKU (each SKU counted once), with the stock rows locked in SKU order for the rest of the transaction. */
  lockStock(skus: string[]): Promise<Map<string, number>>;
  reservationsFor(orderId: string): Promise<{ sku: string; quantity: number }[]>;
  reserve(orderId: string, sku: string, quantity: number): Promise<void>;
  /** Gives the order's reservations back; the stock rows are locked in SKU order, as in lockStock. */
  releaseAll(orderId: string): Promise<void>;
}

export interface AuthorizationRecord {
  id: string;
  amountCents: number;
  status: string;
}

export interface PaymentsRepository {
  recordAttempt(orderId: string, attempt: number, outcome: "authorized" | "declined", declineCode: string | null): Promise<void>;
  insertAuthorization(id: string, orderId: string, amountCents: number, now: number): Promise<void>;
  voidAuthorization(id: string): Promise<void>;
  authorizations(orderId: string): Promise<AuthorizationRecord[]>;
}

export interface ShippingRepository {
  insertShipment(id: string, orderId: string, trackingNumber: string, now: number): Promise<void>;
  shipment(orderId: string): Promise<{ id: string; trackingNumber: string } | null>;
  /** Voids the order's label, if there is one. */
  cancelShipment(orderId: string): Promise<void>;
}

export interface ModelCallRecord {
  raw: string | null;
  error: string | null;
}

export interface ReviewRecord {
  id: string;
  issueId: string;
  orderId: string;
  trigger: IssueContext["trigger"];
  category: string | null;
  proposedAction: string | null;
  reasons: string[];
  context: IssueContext;
  status: "open" | "resolved";
  resolutionAction: string | null;
  reviewer: string | null;
  note: string | null;
  createdAt: number;
  resolvedAt: number | null;
}

export interface AgentRepository {
  decision<T>(issueId: string): Promise<T | null>;
  insertDecision(issueId: string, orderId: string, decision: unknown, now: number): Promise<void>;
  countDecisions(): Promise<number>;
  /** Newest first, optionally one outcome (accepted or escalated) or one order only. */
  decisions<T>(options: { outcome?: string; orderId?: string; limit: number }): Promise<{ issueId: string; orderId: string; decision: T; createdAt: number }[]>;
  call(issueId: string): Promise<ModelCallRecord | null>;
  insertCall(issueId: string, provider: string, call: ModelCallRecord, latencyMs: number, now: number): Promise<void>;
  insertReview(review: Omit<ReviewRecord, "status" | "resolutionAction" | "reviewer" | "note" | "resolvedAt">): Promise<void>;
  review(id: string, options?: { forUpdate?: boolean }): Promise<ReviewRecord | null>;
  /** Open reviews oldest first (a work queue); resolved ones, or all, newest first. */
  reviews(options: { status?: "open" | "resolved"; limit: number }): Promise<ReviewRecord[]>;
  countOpenReviews(): Promise<number>;
  resolveReview(id: string, resolution: { action: string; reviewer: string; reviewerId?: string; note: string | null }, now: number): Promise<void>;
}

export interface OutboxRow {
  id: number;
  messageId: string;
  topic: string;
  type: string;
  payload: unknown;
  headers: MessageHeaders;
  createdAt: number;
}

export interface OutboxRepository {
  append(message: Omit<Message, "headers"> & { headers: MessageHeaders }, now: number): Promise<void>;
  pending(): Promise<number>;
  /** Unpublished rows in write order, without locking (for tests and inspection). */
  unpublished(limit: number): Promise<OutboxRow[]>;
  markPublished(ids: number[], now: number): Promise<void>;
  /** Every row of one message type, in write order (tests and the demo). */
  byType(type: string): Promise<OutboxRow[]>;
}

export interface ProcessedRepository {
  has(consumer: string, messageId: string): Promise<boolean>;
  /** Fails on a second insert of the same (consumer, message id): a concurrent duplicate rolls back. */
  mark(consumer: string, messageId: string, now: number): Promise<void>;
  count(): Promise<number>;
}

export interface DeadLetterRepository {
  insert(letter: Omit<DeadLetter, "id" | "replayedAt" | "replayedBy">): Promise<number>;
  /** Newest first. */
  list(limit: number): Promise<DeadLetter[]>;
  countNotReplayed(): Promise<number>;
  get(id: number): Promise<DeadLetter | null>;
  /** Sets replayed_at once, and who did it; false when the letter is unknown or was already replayed. */
  markReplayed(id: number, now: number, by?: string): Promise<boolean>;
}

/** The database-backed queue used when MESSAGE_TRANSPORT=queue (no Kafka). */
export interface QueueRepository {
  enqueue(message: Message, copies: number, now: number): Promise<void>;
  /** Leases the next visible message of a topic until now + leaseMs, incrementing its attempt count. */
  receive(topic: string, now: number, leaseMs: number): Promise<Delivery | null>;
  remove(deliveryId: number): Promise<void>;
  reschedule(deliveryId: number, availableAt: number, error: string): Promise<void>;
  /**
   * Takes back the attempt that receive() counted, and makes the message visible again at now
   * unless its lease ran out and another consumer has received it since (attempts then differs).
   */
  release(deliveryId: number, attempts: number, now: number): Promise<void>;
  nextAvailableAt(): Promise<number | null>;
  depth(topic?: string): Promise<number>;
}

export interface Repositories {
  orders: OrdersRepository;
  saga: SagaRepository;
  inventory: InventoryRepository;
  payments: PaymentsRepository;
  shipping: ShippingRepository;
  agent: AgentRepository;
  outbox: OutboxRepository;
  processed: ProcessedRepository;
  deadLetters: DeadLetterRepository;
  queue: QueueRepository;
}

/**
 * A store is a set of repositories plus transactions. Repository calls made on the store itself
 * run outside any transaction, unless they happen inside transaction(): then they join it, on both
 * implementations (an ambient transaction tracked with AsyncLocalStorage), and a nested
 * transaction() becomes a savepoint.
 */
export interface Store extends Repositories {
  readonly kind: DatabaseKind;
  transaction<T>(fn: (tx: Repositories) => Promise<T>): Promise<T>;
  /**
   * One outbox relay pass: takes up to limit unpublished rows in write order, hands them to publish,
   * and marks them published once publish resolves. If publish throws, nothing is marked.
   * Postgres claims the rows with SELECT ... FOR UPDATE SKIP LOCKED inside one transaction, so
   * several relay replicas never send the same row at the same time. Returns the number marked.
   */
  relayOutbox(limit: number, clock: Clock, publish: (rows: OutboxRow[]) => Promise<void>): Promise<number>;
  close(): Promise<void>;
}
