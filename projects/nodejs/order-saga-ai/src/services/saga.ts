// Saga orchestrator for orders: state machine, issue handling, agent decisions
// and compensation.
//
// Author: Animesh Kumar Dubey

import { partialLines, type GuardedDecision } from "../agent/policy.js";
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

export type Step = "inventory" | "payment" | "shipment";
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
  /** The command that undoes the current step was dead-lettered; the saga waits until it is replayed. */
  compensationDead?: boolean;
  cancelReason?: string;
}

export interface Saga {
  orderId: string;
  state: SagaState;
  data: SagaData;
}

export type Emit = (message: OutgoingMessage) => Promise<string>;

/** The command and the reply that undo each step. */
const UNDO: Record<Step, { topic: string; command: string; reply: string }> = {
  shipment: { topic: TOPICS.shipping, command: "CancelShipment", reply: "ShipmentCancelled" },
  payment: { topic: TOPICS.payments, command: "VoidPayment", reply: "PaymentVoided" },
  inventory: { topic: TOPICS.inventory, command: "ReleaseInventory", reply: "InventoryReleased" },
};

/** Replies that report an effect in another service: each must be adopted by the saga or undone. */
const EFFECTS: Partial<Record<string, Step>> = { InventoryReserved: "inventory", PaymentAuthorized: "payment", ShipmentCreated: "shipment" };

export function orderStatus({ state, data }: Pick<Saga, "state" | "data">): string {
  if (state === "COMPLETED") return "completed";
  if (state === "CANCELLED") return "cancelled";
  if (state === "AWAITING_HUMAN" || state === "AWAITING_CUSTOMER" || data.compensationDead) return "on_hold";
  return "processing";
}

/** The type of the one command the saga has sent and not yet had an answer to; null when it waits for a person or is final. */
function awaitedCommand({ state, data }: Saga): string | null {
  switch (state) {
    case "RESERVING_INVENTORY":
      return "ReserveInventory";
    case "AUTHORIZING_PAYMENT":
      return "AuthorizePayment";
    case "CREATING_SHIPMENT":
      return "CreateShipment";
    case "RESOLVING_ISSUE":
      return "ResolveIssue";
    case "COMPENSATING":
      return data.compensating ? UNDO[data.compensating].command : null;
    default:
      return null;
  }
}

/** The order view shows what was sent to payments, but never the token itself. */
export function withoutPaymentToken(detail: unknown): unknown {
  if (typeof detail !== "object" || detail === null || !("paymentToken" in detail)) return detail;
  const { paymentToken: _paymentToken, ...rest } = detail;
  return rest;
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
  return withoutPaymentToken(payload);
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
 * makes redelivered or late replies harmless, with one exception: a reply that reports an effect
 * (stock reserved, payment authorized, label created) for an order being cancelled is undone too.
 * Such a reply arrives when a command runs after it was given up, for example because it was
 * redelivered or replayed. Every service writes its effect and its reply in one transaction, so no
 * effect can stay behind unseen, whatever the order in which messages arrive.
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

  /**
   * Whether the saga still waits for the answer to this command. A message id that belongs to an
   * earlier command of the order does not count; one the saga never sent (a corrupted or missing
   * id) does, because the command it stands for may be the one that is awaited.
   */
  async waitsFor(saga: Saga, commandType: string, messageId: string | undefined, repos: Pick<Repositories, "saga"> = this.store): Promise<boolean> {
    if (awaitedCommand(saga) !== commandType) return false;
    if (messageId === undefined) return true;
    const sent = (await repos.saga.timeline(saga.orderId)).filter((e) => e.direction === "out").map((e) => e.messageId);
    return messageId === sent.at(-1) || !sent.includes(messageId);
  }

  private async save(saga: Saga, tx: Repositories): Promise<void> {
    const now = this.clock.now();
    await tx.saga.save(saga, now);
    await tx.orders.updateStatus(saga.orderId, orderStatus(saga), saga.data.totalCents, now);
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

    const effect = EFFECTS[type];
    if (effect && (state === "COMPENSATING" || state === "CANCELLED")) {
      await accept(true);
      if (effect === "payment") data.authorizationId = (payload as PaymentAuthorized).authorizationId;
      data.completedSteps.push(effect);
      // While another step is being undone, this one is next on the stack.
      if (state === "CANCELLED") await this.continueCompensation(saga, s);
      return true;
    }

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
        // The review opens in the transaction that decides, so a person can be faster than a delayed IssueDecided.
        const waiting = state === "AWAITING_HUMAN" || state === "RESOLVING_ISSUE";
        if (!(await accept(waiting && data.pendingIssue?.issueId === review.issueId))) return false;
        await this.applyAction(saga, s, review.action, review.substituteSku, `reviewer ${review.reviewer}: ${review.action}`);
        return true;
      }
      case "StepDeadLettered": {
        const dead = payload as StepDeadLettered;
        if (!(await accept(await this.waitsFor(saga, dead.commandType, dead.messageId, s.tx)))) return false;
        // A step that cannot be undone must not be skipped: the order is on hold until the command is replayed.
        if (state === "COMPENSATING") data.compensationDead = true;
        else await this.compensate(saga, s, `step failed: ${dead.commandType} was dead-lettered`);
        return true;
      }
      case "ShipmentCancelled":
      case "PaymentVoided":
      case "InventoryReleased":
        if (!(await accept(state === "COMPENSATING" && data.compensating !== undefined && UNDO[data.compensating].reply === type))) return false;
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
        const lines = partialLines(data.lines, issue.failure.shortages ?? []);
        if (lines.length === 0) {
          // Refused before it gets here; never let an empty order through.
          await this.compensate(saga, s, `nothing available to ship (${source})`);
          break;
        }
        data.lines = lines;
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
    saga.data.cancelReason = reason;
    saga.data.pendingIssue = undefined;
    await this.continueCompensation(saga, s);
  }

  /** Undoes the most recent completed step, or finishes the cancellation when none is left. */
  private async continueCompensation(saga: Saga, s: SagaStep): Promise<void> {
    const { data } = saga;
    const step = data.completedSteps.pop();
    data.compensating = step;
    data.compensationDead = undefined;
    if (!step) {
      saga.state = "CANCELLED";
      return;
    }
    saga.state = "COMPENSATING";
    await this.send(saga, s, UNDO[step].topic, UNDO[step].command, {
      orderId: saga.orderId,
      ...(step === "payment" ? { authorizationId: data.authorizationId } : {}),
    });
  }
}
