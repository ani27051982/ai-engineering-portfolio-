// Author: Animesh Kumar Dubey

/**
 * The policy checker: deterministic code, not a model. Every action an agent proposes is evaluated
 * here before it runs, with the facts loaded from the commerce backend, never from the model's
 * arguments alone. The result is allow, require_approval (an over-cap amount that a human may
 * approve) or deny, with the rule ids and reasons that the trace, the audit log and the UI show.
 * It runs twice: before the action is recorded, and again inside the transaction that carries it out,
 * with facts read under the customer's lock.
 */
import type { PolicySettings, Tier } from "../config.js";
import type { CommerceFacts, Order, Product, Refund } from "../commerce/types.js";
import {
  creditRefusals,
  goodwillSince,
  refundRefusals,
  returnRefusals,
  unapprovedRefunds,
  usd,
  type Refusal,
} from "../commerce/ledger.js";
import { DAY_MS } from "../util/clock.js";

export type PolicyOutcome = "allow" | "require_approval" | "deny";

export interface PolicyDecision {
  outcome: PolicyOutcome;
  rules: string[];
  reasons: string[];
}

export interface PolicyFacts extends CommerceFacts {
  now: string;
  verified: boolean;
  /** This conversation's counters; the limits on money also look at the customer's whole history. */
  actionsExecuted: number;
  goodwillCentsGiven: number;
  /** Set when a person approved the action: when it was asked for. Waiting must not make it fail. */
  approvedRequestAt?: string;
}

export const ACTION_TOOLS = ["create_return", "issue_refund", "apply_store_credit"] as const;
export type ActionTool = (typeof ACTION_TOOLS)[number];

export const PRICE_ADJUSTMENT_DAYS = 14;
/** Goodwill is limited per customer over this many days, in every conversation together. */
export const GOODWILL_WINDOW_DAYS = 30;
export const DELAY_CREDIT_STATUSES = new Set(["delayed", "lost"]);

class Builder {
  readonly rules: string[] = [];
  readonly reasons: string[] = [];
  private denied = false;
  private approval = false;
  deny(rule: string, reason: string): this {
    this.denied = true;
    this.rules.push(rule);
    this.reasons.push(reason);
    return this;
  }
  needApproval(rule: string, reason: string): this {
    this.approval = true;
    this.rules.push(rule);
    this.reasons.push(reason);
    return this;
  }
  /** Denies for each refusal, or records that the rule was checked. */
  settle(rule: string, refusals: Refusal[]): this {
    for (const r of refusals) this.deny(r.rule, r.reason);
    return refusals.length ? this : this.pass(rule);
  }
  pass(rule: string): this {
    this.rules.push(rule);
    return this;
  }
  done(): PolicyDecision {
    const outcome: PolicyOutcome = this.denied ? "deny" : this.approval ? "require_approval" : "allow";
    return { outcome, rules: this.rules, reasons: this.reasons };
  }
}

export function daysSince(from: string, now: string): number {
  return (Date.parse(now) - Date.parse(from)) / DAY_MS;
}

/** Whether an item could be returned today: used by get_order's output and by create_return's rule. */
export function returnEligibility(
  order: Order,
  product: Product | undefined,
  now: string,
): { eligible: boolean; until?: string; reason?: string } {
  if (!product) return { eligible: false, reason: "unknown product" };
  if (product.finalSale) return { eligible: false, reason: "final sale" };
  if (order.status !== "delivered" || !order.deliveredAt)
    return { eligible: false, reason: `order is ${order.status}, not delivered` };
  const until = new Date(Date.parse(order.deliveredAt) + product.returnWindowDays * DAY_MS).toISOString();
  if (Date.parse(now) > Date.parse(until))
    return { eligible: false, until, reason: `return window of ${product.returnWindowDays} days ended` };
  return { eligible: true, until };
}

function common(b: Builder, f: PolicyFacts, policy: PolicySettings, needsOrder: boolean): void {
  if (!f.verified || !f.customer) b.deny("identity_verified", "the customer has not verified their identity");
  else b.pass("identity_verified");
  if (needsOrder) {
    if (!f.order) b.deny("order_exists", "order not found");
    else if (f.customer && f.order.customerId !== f.customer.id)
      b.deny("order_owned", "the order belongs to another customer");
    else b.pass("order_owned");
  }
  // The budget limits what the agents do on their own; an approved action was counted when it was proposed.
  if (f.approvedRequestAt === undefined && f.actionsExecuted >= policy.maxActionsPerConversation) {
    b.deny("action_budget", `at most ${policy.maxActionsPerConversation} actions per conversation`);
  } else b.pass("action_budget");
}

function moneyGuards(b: Builder, f: PolicyFacts, amount: number): void {
  if (!Number.isInteger(amount) || amount <= 0)
    b.deny("amount_positive", "the amount must be a positive whole number of cents");
  if (f.customer?.fraudFlag)
    b.deny("fraud_flag", "the account is flagged by the fraud team; money movements go to a human");
  else b.pass("fraud_flag");
}

/** The cap covers what agents gave on the order so far as well, so splitting a refund does not avoid the approval. */
function cap(b: Builder, amount: number, earlier: number, capCents: number, tier: Tier, what: string): void {
  if (amount + earlier > capCents)
    b.needApproval(
      `${what}_cap_${tier}`,
      `${usd(amount)}${earlier > 0 ? ` after ${usd(earlier)} already refunded on this order` : ""} is above the ${tier} tier ${what} cap of ${usd(capCents)}`,
    );
  else b.pass(`${what}_cap_${tier}`);
}

function goodwill(b: Builder, f: PolicyFacts, amount: number, policy: PolicySettings): void {
  const since = new Date(Date.parse(f.now) - GOODWILL_WINDOW_DAYS * DAY_MS).toISOString();
  const given = Math.max(f.goodwillCentsGiven, goodwillSince(f, since));
  if (given + amount > policy.goodwillMaxCents)
    b.deny(
      "goodwill_limit",
      `goodwill is limited to ${usd(policy.goodwillMaxCents)} per customer in ${GOODWILL_WINDOW_DAYS} days`,
    );
  else b.pass("goodwill_limit");
}

export function checkCreateReturn(
  args: { order_id: string; sku: string; qty: number },
  f: PolicyFacts,
  policy: PolicySettings,
): PolicyDecision {
  const b = new Builder();
  common(b, f, policy, true);
  const order = f.order;
  if (order) {
    const refusals = returnRefusals(order, f.returns, args);
    const notInOrder = refusals.filter((r) => r.rule === "item_in_order");
    b.settle("item_in_order", notInOrder);
    if (notInOrder.length === 0) {
      const e = returnEligibility(order, f.products.get(args.sku), f.now);
      if (!e.eligible)
        b.deny(e.reason === "final sale" ? "final_sale" : "return_window", `not returnable: ${e.reason}`);
      else b.pass("return_window");
      b.settle("no_duplicate_return", refusals);
    }
  }
  return b.done();
}

const HISTORY_RULE: Record<Refund["reason"], string | undefined> = {
  return: "return_received",
  duplicate_charge: "duplicate_capture",
  price_adjustment: "price_dropped",
  lost_package: undefined,
  goodwill: undefined,
};

export function checkRefund(
  args: { order_id: string; amount_cents: number; reason: Refund["reason"]; return_id?: string },
  f: PolicyFacts,
  policy: PolicySettings,
): PolicyDecision {
  const b = new Builder();
  common(b, f, policy, true);
  moneyGuards(b, f, args.amount_cents);
  const order = f.order;
  const tier = f.customer?.tier ?? "standard";
  if (order && f.payment) {
    // What the order's history leaves to refund: the same rules the store applies when it writes.
    const refusals = refundRefusals(
      { ...f, order, payment: f.payment },
      { amountCents: args.amount_cents, reason: args.reason, ...(args.return_id ? { returnId: args.return_id } : {}) },
    );
    const evidence = refusals.filter((r) => r.rule !== "refundable_amount");
    const rule = HISTORY_RULE[args.reason];
    if (
      args.reason === "price_adjustment" &&
      daysSince(order.placedAt, f.approvedRequestAt ?? f.now) > PRICE_ADJUSTMENT_DAYS
    )
      b.deny("price_adjustment_window", `the order is older than ${PRICE_ADJUSTMENT_DAYS} days`);
    else if (rule) b.settle(rule, evidence);
    if (args.reason === "lost_package") {
      if (f.shipment?.status !== "lost")
        b.deny(
          "shipment_lost",
          `the carrier has not declared the shipment lost (status ${f.shipment?.status ?? "none"})`,
        );
      else b.pass("shipment_lost");
    }
    if (args.reason === "goodwill") goodwill(b, f, args.amount_cents, policy);
    for (const r of refusals) if (r.rule === "refundable_amount") b.deny(r.rule, r.reason);
    cap(b, args.amount_cents, unapprovedRefunds(f.refunds), policy.refundCapCents[tier], tier, "refund");
  } else if (order) {
    b.deny("payment_exists", "no payment found for the order");
  }
  return b.done();
}

export function checkStoreCredit(
  args: { amount_cents: number; reason: "delay" | "goodwill" | "service_failure"; order_id?: string },
  f: PolicyFacts,
  policy: PolicySettings,
): PolicyDecision {
  const b = new Builder();
  common(b, f, policy, args.reason === "delay" || args.order_id !== undefined);
  moneyGuards(b, f, args.amount_cents);
  const tier = f.customer?.tier ?? "standard";
  if (args.reason === "delay") {
    if (!f.shipment || !DELAY_CREDIT_STATUSES.has(f.shipment.status)) {
      b.deny("shipment_delayed", `a delay credit needs a delayed shipment (status ${f.shipment?.status ?? "none"})`);
    } else b.pass("shipment_delayed");
    b.settle(
      "one_delay_credit",
      creditRefusals(f.credits, { reason: "delay", ...(f.order ? { orderId: f.order.id } : {}) }),
    );
    cap(b, args.amount_cents, 0, policy.creditCapCents[tier], tier, "credit");
  } else goodwill(b, f, args.amount_cents, policy);
  return b.done();
}
