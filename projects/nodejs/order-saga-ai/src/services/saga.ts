import type { GuardedDecision } from "../agent/policy.js";
import { findProduct, product } from "../catalog.js";
import {
  TOPICS,
  type Address,
  type IssueContext,
  type IssueTrigger,
  type Line,
  type PaymentAuthorized,
  type PaymentDeclined,
  type ReviewResolved,
  type ShipmentCreated,
  type StepDeadLettered,
  type StockShortage,
  type AddressRejected,
} from "../contracts.js";
import { json, type Clock, type Db } from "../db.js";
import type { Handler } from "../messaging/consumer.js";
import type { OutgoingMessage } from "../messaging/outbox.js";

export type SagaState =
  | "RESERVING_INVENTORY"
  | "AUTHORIZING_PAYMENT"
  | "CREATING_SHIPMENT"
  | "RESOLVING_ISSUE"
  | "AWAITING_HUMAN"
  | "AWAITING_CUSTOMER"
  | "COMPENSATING"
  | "COMPLETED"
  | "CANCELLED";

export type Step = "inventory" | "payment";
type ResumeStep = "reserve" | "authorize" | "ship";

export interface PendingIssue {
  issueId: string;
  trigger: IssueTrigger;
  resume: ResumeStep;
  failure: IssueContext["failure"];
}

export interface SagaData {
  customerId: string;
  lines: Line[];
  totalCents: number;
  paymentToken: string;
  address: Address;
  note: string | null;
  /** Steps whose effects need compensating if the saga is cancelled, in completion order. */
  completedSteps: Step[];
  authorizationId?: string;
  trackingNumber?: string;
  paymentAttempts: number;
  paymentRetries: number;
  issueSeq: number;
  pendingIssue?: PendingIssue;
  compensating?: Step;
  cancelReason?: string;
}

export interface Saga {
  orderId: string;
  state: SagaState;
  data: SagaData;
}

export type Emit = (message: OutgoingMessage) => string;

const ACTIVE: SagaState[] = ["RESERVING_INVENTORY", "AUTHORIZING_PAYMENT", "CREATING_SHIPMENT", "RESOLVING_ISSUE"];

export function orderStatus(state: SagaState): string {
  if (state === "COMPLETED") return "completed";
  if (state === "CANCELLED") return "cancelled";
  if (state === "AWAITING_HUMAN" || state === "AWAITING_CUSTOMER") return "on_hold";
  return "processing";
}

/** Short, readable summary of a message for the order timeline. */
function summarize(type: string, payload: unknown): unknown {
  if (type === "ResolveIssue") {
    const ctx = (payload as { context: IssueContext }).context;
    return { issueId: ctx.issueId, trigger: ctx.trigger, failure: ctx.failure };
  }
  if (type === "IssueDecided") {
    const d = payload as GuardedDecision;
    return {
      issueId: d.issueId,
      category: d.category,
      proposedAction: d.proposed?.action ?? null,
      action: d.action,
      outcome: d.outcome,
      reasons: d.reasons,
      confidence: d.confidence,
      rationale: d.rationale,
      customerMessage: d.customerMessage,
      provider: d.provider,
      ...(d.substituteSku ? { substituteSku: d.substituteSku } : {}),
      ...(d.refundCents ? { refundCents: d.refundCents } : {}),
    };
  }
  if (type === "CreateShipment") return { orderId: (payload as { orderId: string }).orderId };
  return payload;
}

/**
 * Orchestrated saga for one order: reserve inventory, authorize payment, create shipment.
 * Lives in the orders service, keeps its state in saga_instances and an append-only saga_log,
 * and talks to the other services only through messages. A failed step opens an issue for the
 * agent; a cancellation compensates completed steps in reverse order (void payment, then
 * release inventory). Replies that do not match the current state are logged and ignored, which
 * makes redelivered or late replies harmless.
 */
export class SagaOrchestrator {
  constructor(
    private readonly db: Db,
    private readonly clock: Clock,
  ) {}

  load(orderId: string): Saga | null {
    const row = this.db.prepare(`SELECT * FROM saga_instances WHERE order_id = ?`).get(orderId);
    if (!row) return null;
    return { orderId, state: String(row.state) as SagaState, data: json<SagaData>(row.data) };
  }

  private save(saga: Saga): void {
    const now = this.clock.now();
    this.db
      .prepare(
        `INSERT INTO saga_instances (order_id, state, data, updated_at) VALUES (?, ?, ?, ?)
         ON CONFLICT(order_id) DO UPDATE SET state = excluded.state, data = excluded.data, updated_at = excluded.updated_at`,
      )
      .run(saga.orderId, saga.state, JSON.stringify(saga.data), now);
    this.db
      .prepare(`UPDATE orders SET status = ?, total_cents = ?, updated_at = ? WHERE id = ?`)
      .run(orderStatus(saga.state), saga.data.totalCents, now, saga.orderId);
  }

  private log(saga: Saga, direction: "in" | "out" | "ignored", type: string, messageId: string, payload: unknown): void {
    this.db
      .prepare(
        `INSERT INTO saga_log (order_id, at, direction, type, message_id, state, detail) VALUES (?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(saga.orderId, this.clock.now(), direction, type, messageId, saga.state, JSON.stringify(summarize(type, payload)));
  }

  private send(saga: Saga, emit: Emit, topic: string, type: string, payload: unknown): void {
    const messageId = emit({ topic, type, payload, headers: { orderId: saga.orderId } });
    this.log(saga, "out", type, messageId, payload);
  }

  /** Starts the saga. Must run inside the transaction that creates the order. */
  start(orderId: string, data: SagaData, emit: Emit): Saga {
    const saga: Saga = { orderId, state: "RESERVING_INVENTORY", data };
    if (data.note && data.note.trim()) this.openIssue(saga, emit, "customer_note", {}, "reserve");
    else this.reserve(saga, emit);
    this.save(saga);
    return saga;
  }

  readonly handler: Handler = (delivery, hc) => {
    const orderId = (delivery.payload as { orderId?: string }).orderId ?? delivery.headers.orderId;
    if (!orderId) throw new Error(`${delivery.type} has no order id`);
    hc.transact((tx) => {
      const saga = this.load(orderId);
      if (!saga) throw new Error(`no saga for order ${orderId}`);
      const handled = this.apply(saga, delivery.type, delivery.payload, tx.emit, delivery.messageId);
      hc.span.setAttributes({ "saga.state": saga.state, "saga.handled": handled });
      this.save(saga);
    });
  };

  private apply(saga: Saga, type: string, payload: unknown, emit: Emit, inboundId: string): boolean {
    const { state, data } = saga;
    const accept = (expected: boolean): boolean => {
      this.log(saga, expected ? "in" : "ignored", type, inboundId, payload);
      return expected;
    };

    switch (type) {
      case "InventoryReserved":
        if (!accept(state === "RESERVING_INVENTORY")) return false;
        data.completedSteps.push("inventory");
        this.authorize(saga, emit);
        return true;
      case "StockShortage":
        if (!accept(state === "RESERVING_INVENTORY")) return false;
        this.openIssue(saga, emit, "stock_shortage", { shortages: (payload as StockShortage).shortages }, "reserve");
        return true;
      case "PaymentAuthorized":
        if (!accept(state === "AUTHORIZING_PAYMENT")) return false;
        data.completedSteps.push("payment");
        data.authorizationId = (payload as PaymentAuthorized).authorizationId;
        this.ship(saga, emit);
        return true;
      case "PaymentDeclined":
        if (!accept(state === "AUTHORIZING_PAYMENT")) return false;
        this.openIssue(saga, emit, "payment_declined", { declineCode: (payload as PaymentDeclined).declineCode }, "authorize");
        return true;
      case "ShipmentCreated":
        if (!accept(state === "CREATING_SHIPMENT")) return false;
        data.trackingNumber = (payload as ShipmentCreated).trackingNumber;
        saga.state = "COMPLETED";
        return true;
      case "AddressRejected":
        if (!accept(state === "CREATING_SHIPMENT")) return false;
        this.openIssue(saga, emit, "address_invalid", { addressProblems: (payload as AddressRejected).problems }, "ship");
        return true;
      case "IssueDecided": {
        const decision = payload as GuardedDecision;
        if (!accept(state === "RESOLVING_ISSUE" && data.pendingIssue?.issueId === decision.issueId)) return false;
        this.applyAction(saga, emit, decision.action, decision.substituteSku, `agent: ${decision.action}`);
        return true;
      }
      case "ReviewResolved": {
        const review = payload as ReviewResolved;
        if (!accept(state === "AWAITING_HUMAN" && data.pendingIssue?.issueId === review.issueId)) return false;
        this.applyAction(saga, emit, review.action, review.substituteSku, `reviewer ${review.reviewer}: ${review.action}`);
        return true;
      }
      case "StepDeadLettered":
        if (!accept(ACTIVE.includes(state))) return false;
        this.compensate(saga, emit, `step failed: ${(payload as StepDeadLettered).commandType} was dead-lettered`);
        return true;
      case "PaymentVoided":
        if (!accept(state === "COMPENSATING" && data.compensating === "payment")) return false;
        this.continueCompensation(saga, emit);
        return true;
      case "InventoryReleased":
        if (!accept(state === "COMPENSATING" && data.compensating === "inventory")) return false;
        this.continueCompensation(saga, emit);
        return true;
      default:
        accept(false);
        return false;
    }
  }

  private reserve(saga: Saga, emit: Emit): void {
    saga.state = "RESERVING_INVENTORY";
    this.send(saga, emit, TOPICS.inventory, "ReserveInventory", { orderId: saga.orderId, lines: saga.data.lines });
  }

  private authorize(saga: Saga, emit: Emit): void {
    saga.state = "AUTHORIZING_PAYMENT";
    saga.data.paymentAttempts++;
    this.send(saga, emit, TOPICS.payments, "AuthorizePayment", {
      orderId: saga.orderId,
      amountCents: saga.data.totalCents,
      paymentToken: saga.data.paymentToken,
      attempt: saga.data.paymentAttempts,
    });
  }

  private ship(saga: Saga, emit: Emit): void {
    saga.state = "CREATING_SHIPMENT";
    this.send(saga, emit, TOPICS.shipping, "CreateShipment", {
      orderId: saga.orderId,
      address: saga.data.address,
      lines: saga.data.lines,
    });
  }

  private openIssue(saga: Saga, emit: Emit, trigger: IssueTrigger, failure: IssueContext["failure"], resume: ResumeStep): void {
    const { data } = saga;
    data.issueSeq++;
    const issueId = `${saga.orderId}-issue-${data.issueSeq}`;
    data.pendingIssue = { issueId, trigger, resume, failure };
    saga.state = "RESOLVING_ISSUE";
    const context: IssueContext = {
      issueId,
      orderId: saga.orderId,
      trigger,
      order: {
        customerId: data.customerId,
        lines: data.lines.map((l) => ({ ...l, name: findProduct(l.sku)?.name ?? l.sku })),
        totalCents: data.totalCents,
        note: data.note,
        shippingAddress: data.address,
      },
      completedSteps: [...data.completedSteps],
      paymentAuthorized: data.completedSteps.includes("payment"),
      paymentRetries: data.paymentRetries,
      failure,
    };
    this.send(saga, emit, TOPICS.agent, "ResolveIssue", { issueId, orderId: saga.orderId, context });
  }

  /** Executes a guarded agent action or a reviewer's action. */
  private applyAction(saga: Saga, emit: Emit, action: string, substituteSku: string | undefined, source: string): void {
    const { data } = saga;
    const issue = data.pendingIssue;
    if (!issue) throw new Error("no pending issue");
    switch (action) {
      case "proceed":
        if (issue.resume === "reserve") this.reserve(saga, emit);
        else if (issue.resume === "authorize") this.authorize(saga, emit);
        else this.ship(saga, emit);
        break;
      case "retry_payment":
        data.paymentRetries++;
        this.authorize(saga, emit);
        break;
      case "ship_partial": {
        const shortages = issue.failure.shortages ?? [];
        data.lines = data.lines
          .map((l) => {
            const s = shortages.find((x) => x.sku === l.sku);
            return s ? { ...l, quantity: Math.min(l.quantity, s.available) } : l;
          })
          .filter((l) => l.quantity > 0);
        data.totalCents = data.lines.reduce((sum, l) => sum + l.quantity * l.unitPriceCents, 0);
        this.rewriteLines(saga);
        this.reserve(saga, emit);
        break;
      }
      case "substitute_item": {
        if (!substituteSku) throw new Error("substitute_item without substituteSku");
        // The customer keeps the original price; the shop absorbs the difference (checked by the guardrails).
        data.lines = data.lines.map((l) => (product(l.sku).substitutes.includes(substituteSku) ? { ...l, sku: substituteSku } : l));
        this.rewriteLines(saga);
        this.reserve(saga, emit);
        break;
      }
      case "request_customer_info":
        saga.state = "AWAITING_CUSTOMER";
        break;
      case "escalate_to_human":
        saga.state = "AWAITING_HUMAN";
        return; // keep pendingIssue for the reviewer
      case "cancel_and_refund":
        this.compensate(saga, emit, `cancelled by ${source}`);
        break;
      default:
        throw new Error(`unknown action ${action}`);
    }
    if (saga.state !== "AWAITING_CUSTOMER") data.pendingIssue = undefined;
  }

  private rewriteLines(saga: Saga): void {
    this.db.prepare(`DELETE FROM order_lines WHERE order_id = ?`).run(saga.orderId);
    const insert = this.db.prepare(
      `INSERT INTO order_lines (order_id, line_no, sku, quantity, unit_price_cents) VALUES (?, ?, ?, ?, ?)`,
    );
    saga.data.lines.forEach((l, i) => insert.run(saga.orderId, i + 1, l.sku, l.quantity, l.unitPriceCents));
  }

  private compensate(saga: Saga, emit: Emit, reason: string): void {
    saga.state = "COMPENSATING";
    saga.data.cancelReason = reason;
    saga.data.pendingIssue = undefined;
    this.continueCompensation(saga, emit);
  }

  /** Undoes the most recent completed step, or finishes the cancellation when none is left. */
  private continueCompensation(saga: Saga, emit: Emit): void {
    const { data } = saga;
    const step = data.completedSteps.pop();
    data.compensating = step;
    if (step === "payment") {
      this.send(saga, emit, TOPICS.payments, "VoidPayment", { orderId: saga.orderId, authorizationId: data.authorizationId });
    } else if (step === "inventory") {
      this.send(saga, emit, TOPICS.inventory, "ReleaseInventory", { orderId: saga.orderId });
    } else {
      saga.state = "CANCELLED";
    }
  }
}
