// Saga orchestrator for orders: state machine, issue handling, agent decisions
// and compensation.
//
// Author: Animesh Kumar Dubey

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
import type { Clock } from "../db.js";
import type { Handler } from "../messaging/consumer.js";
import type { OutgoingMessage } from "../messaging/outbox.js";
import type { Repositories, Store } from "../store/types.js";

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

export type Emit = (message: OutgoingMessage) => Promise<string>;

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

/** What one saga step needs: the transaction's repositories and the outbox writer. */
interface SagaStep {
  tx: Repositories;
  emit: Emit;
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
  /** Called after a transaction that changed an order has committed (cache invalidation). */
  onChange: (orderId: string) => Promise<void> = async () => {};

  constructor(
    private readonly store: Store,
    private readonly clock: Clock,
  ) {}

  async load(orderId: string): Promise<Saga | null> {
    return this.store.saga.load(orderId);
  }

  private async save(saga: Saga, tx: Repositories): Promise<void> {
    const now = this.clock.now();
    await tx.saga.save(saga, now);
    await tx.orders.updateStatus(saga.orderId, orderStatus(saga.state), saga.data.totalCents, now);
  }

  private async log(saga: Saga, tx: Repositories, direction: "in" | "out" | "ignored", type: string, messageId: string, payload: unknown): Promise<void> {
    await tx.saga.appendLog({
      orderId: saga.orderId,
      at: this.clock.now(),
      direction,
      type,
      messageId,
      state: saga.state,
      detail: summarize(type, payload),
    });
  }

  private async send(saga: Saga, s: SagaStep, topic: string, type: string, payload: unknown): Promise<void> {
    const messageId = await s.emit({ topic, type, payload, headers: { orderId: saga.orderId } });
    await this.log(saga, s.tx, "out", type, messageId, payload);
  }

  /** Starts the saga. Must run inside the transaction that creates the order. */
  async start(orderId: string, data: SagaData, s: SagaStep): Promise<Saga> {
    const saga: Saga = { orderId, state: "RESERVING_INVENTORY", data };
    if (data.note && data.note.trim()) await this.openIssue(saga, s, "customer_note", {}, "reserve");
    else await this.reserve(saga, s);
    await this.save(saga, s.tx);
    return saga;
  }

  readonly handler: Handler = async (delivery, hc) => {
    const orderId = (delivery.payload as { orderId?: string }).orderId ?? delivery.headers.orderId;
    if (!orderId) throw new Error(`${delivery.type} has no order id`);
    await hc.transact(async ({ repos, emit }) => {
      // Locked until commit (Postgres), so two replies for one order are applied one after the other.
      const saga = await repos.saga.load(orderId, { forUpdate: true });
      if (!saga) throw new Error(`no saga for order ${orderId}`);
      const handled = await this.apply(saga, { tx: repos, emit }, delivery.type, delivery.payload, delivery.messageId);
      hc.span.setAttributes({ "saga.state": saga.state, "saga.handled": handled });
      await this.save(saga, repos);
    });
    await this.onChange(orderId);
  };

  private async apply(saga: Saga, s: SagaStep, type: string, payload: unknown, inboundId: string): Promise<boolean> {
    const { state, data } = saga;
    const accept = async (expected: boolean): Promise<boolean> => {
      await this.log(saga, s.tx, expected ? "in" : "ignored", type, inboundId, payload);
      return expected;
    };

    switch (type) {
      case "InventoryReserved":
        if (!(await accept(state === "RESERVING_INVENTORY"))) return false;
        data.completedSteps.push("inventory");
        await this.authorize(saga, s);
        return true;
      case "StockShortage":
        if (!(await accept(state === "RESERVING_INVENTORY"))) return false;
        await this.openIssue(saga, s, "stock_shortage", { shortages: (payload as StockShortage).shortages }, "reserve");
        return true;
      case "PaymentAuthorized":
        if (!(await accept(state === "AUTHORIZING_PAYMENT"))) return false;
        data.completedSteps.push("payment");
        data.authorizationId = (payload as PaymentAuthorized).authorizationId;
        await this.ship(saga, s);
        return true;
      case "PaymentDeclined":
        if (!(await accept(state === "AUTHORIZING_PAYMENT"))) return false;
        await this.openIssue(saga, s, "payment_declined", { declineCode: (payload as PaymentDeclined).declineCode }, "authorize");
        return true;
      case "ShipmentCreated":
        if (!(await accept(state === "CREATING_SHIPMENT"))) return false;
        data.trackingNumber = (payload as ShipmentCreated).trackingNumber;
        saga.state = "COMPLETED";
        return true;
      case "AddressRejected":
        if (!(await accept(state === "CREATING_SHIPMENT"))) return false;
        await this.openIssue(saga, s, "address_invalid", { addressProblems: (payload as AddressRejected).problems }, "ship");
        return true;
      case "IssueDecided": {
        const decision = payload as GuardedDecision;
        if (!(await accept(state === "RESOLVING_ISSUE" && data.pendingIssue?.issueId === decision.issueId))) return false;
        await this.applyAction(saga, s, decision.action, decision.substituteSku, `agent: ${decision.action}`);
        return true;
      }
      case "ReviewResolved": {
        const review = payload as ReviewResolved;
        if (!(await accept(state === "AWAITING_HUMAN" && data.pendingIssue?.issueId === review.issueId))) return false;
        await this.applyAction(saga, s, review.action, review.substituteSku, `reviewer ${review.reviewer}: ${review.action}`);
        return true;
      }
      case "StepDeadLettered":
        if (!(await accept(ACTIVE.includes(state)))) return false;
        await this.compensate(saga, s, `step failed: ${(payload as StepDeadLettered).commandType} was dead-lettered`);
        return true;
      case "PaymentVoided":
        if (!(await accept(state === "COMPENSATING" && data.compensating === "payment"))) return false;
        await this.continueCompensation(saga, s);
        return true;
      case "InventoryReleased":
        if (!(await accept(state === "COMPENSATING" && data.compensating === "inventory"))) return false;
        await this.continueCompensation(saga, s);
        return true;
      default:
        await accept(false);
        return false;
    }
  }

  private async reserve(saga: Saga, s: SagaStep): Promise<void> {
    saga.state = "RESERVING_INVENTORY";
    await this.send(saga, s, TOPICS.inventory, "ReserveInventory", { orderId: saga.orderId, lines: saga.data.lines });
  }

  private async authorize(saga: Saga, s: SagaStep): Promise<void> {
    saga.state = "AUTHORIZING_PAYMENT";
    saga.data.paymentAttempts++;
    await this.send(saga, s, TOPICS.payments, "AuthorizePayment", {
      orderId: saga.orderId,
      amountCents: saga.data.totalCents,
      paymentToken: saga.data.paymentToken,
      attempt: saga.data.paymentAttempts,
    });
  }

  private async ship(saga: Saga, s: SagaStep): Promise<void> {
    saga.state = "CREATING_SHIPMENT";
    await this.send(saga, s, TOPICS.shipping, "CreateShipment", {
      orderId: saga.orderId,
      address: saga.data.address,
      lines: saga.data.lines,
    });
  }

  private async openIssue(saga: Saga, s: SagaStep, trigger: IssueTrigger, failure: IssueContext["failure"], resume: ResumeStep): Promise<void> {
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
    await this.send(saga, s, TOPICS.agent, "ResolveIssue", { issueId, orderId: saga.orderId, context });
  }

  /** Executes a guarded agent action or a reviewer's action. */
  private async applyAction(saga: Saga, s: SagaStep, action: string, substituteSku: string | undefined, source: string): Promise<void> {
    const { data } = saga;
    const issue = data.pendingIssue;
    if (!issue) throw new Error("no pending issue");
    switch (action) {
      case "proceed":
        if (issue.resume === "reserve") await this.reserve(saga, s);
        else if (issue.resume === "authorize") await this.authorize(saga, s);
        else await this.ship(saga, s);
        break;
      case "retry_payment":
        data.paymentRetries++;
        await this.authorize(saga, s);
        break;
      case "ship_partial": {
        const shortages = issue.failure.shortages ?? [];
        data.lines = data.lines
          .map((l) => {
            const short = shortages.find((x) => x.sku === l.sku);
            return short ? { ...l, quantity: Math.min(l.quantity, short.available) } : l;
          })
          .filter((l) => l.quantity > 0);
        data.totalCents = data.lines.reduce((sum, l) => sum + l.quantity * l.unitPriceCents, 0);
        await s.tx.orders.replaceLines(saga.orderId, data.lines);
        await this.reserve(saga, s);
        break;
      }
      case "substitute_item": {
        if (!substituteSku) throw new Error("substitute_item without substituteSku");
        // The customer keeps the original price; the shop absorbs the difference (checked by the guardrails).
        data.lines = data.lines.map((l) => (product(l.sku).substitutes.includes(substituteSku) ? { ...l, sku: substituteSku } : l));
        await s.tx.orders.replaceLines(saga.orderId, data.lines);
        await this.reserve(saga, s);
        break;
      }
      case "request_customer_info":
        saga.state = "AWAITING_CUSTOMER";
        break;
      case "escalate_to_human":
        saga.state = "AWAITING_HUMAN";
        return; // keep pendingIssue for the reviewer
      case "cancel_and_refund":
        await this.compensate(saga, s, `cancelled by ${source}`);
        break;
      default:
        throw new Error(`unknown action ${action}`);
    }
    if (saga.state !== "AWAITING_CUSTOMER") data.pendingIssue = undefined;
  }

  private async compensate(saga: Saga, s: SagaStep, reason: string): Promise<void> {
    saga.state = "COMPENSATING";
    saga.data.cancelReason = reason;
    saga.data.pendingIssue = undefined;
    await this.continueCompensation(saga, s);
  }

  /** Undoes the most recent completed step, or finishes the cancellation when none is left. */
  private async continueCompensation(saga: Saga, s: SagaStep): Promise<void> {
    const { data } = saga;
    const step = data.completedSteps.pop();
    data.compensating = step;
    if (step === "payment") {
      await this.send(saga, s, TOPICS.payments, "VoidPayment", { orderId: saga.orderId, authorizationId: data.authorizationId });
    } else if (step === "inventory") {
      await this.send(saga, s, TOPICS.inventory, "ReleaseInventory", { orderId: saga.orderId });
    } else {
      saga.state = "CANCELLED";
    }
  }
}
