// Author: Animesh Kumar Dubey

/**
 * The policy checker: deterministic code, not a model. Every action an agent proposes is evaluated
 * here before it runs, with the facts loaded from the commerce backend, never from the model's
 * arguments alone. The result is allow, require_approval (an over-cap amount that a human may
 * approve) or deny, with the rule ids and reasons that the trace, the audit log and the UI show.
 */
import type { PolicySettings, Tier } from "../config.js";
import type { Customer, Order, Payment, Product, Refund, ReturnRecord, Shipment } from "../commerce/types.js";
import { DAY_MS } from "../util/clock.js";

export type PolicyOutcome = "allow" | "require_approval" | "deny";

export interface PolicyDecision {
  outcome: PolicyOutcome;
  rules: string[];
  reasons: string[];
}

export interface PolicyFacts {
  now: string;
  verified: boolean;
  customer?: Customer;
  order?: Order;
  payment?: Payment;
  shipment?: Shipment;
  returns: ReturnRecord[];
  refunds: Refund[];
  products: Map<string, Product>;
  actionsExecuted: number;
  goodwillCentsGiven: number;
}

export const ACTION_TOOLS = ["create_return", "issue_refund", "apply_store_credit"] as const;
export type ActionTool = (typeof ACTION_TOOLS)[number];

export const PRICE_ADJUSTMENT_DAYS = 14;
export const DELAY_CREDIT_STATUSES = new Set(["delayed", "lost"]);

const usd = (cents: number) => `${(cents / 100).toFixed(2)} USD`;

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
  pass(rule: string): this {
    this.rules.push(rule);
    return this;
  }
  done(): PolicyDecision {
    const outcome: PolicyOutcome = this.denied ? "deny" : this.approval ? "require_approval" : "allow";
    return { outcome, rules: this.rules, reasons: this.reasons };
  }
}

/** Amount the order can still be refunded (the duplicate capture is refundable separately). */
export function refundableCents(payment: Payment | undefined): number {
  return payment ? Math.max(payment.amountCents - payment.refundedCents, 0) : 0;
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
  if (f.actionsExecuted >= policy.maxActionsPerConversation) {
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

function cap(b: Builder, amount: number, capCents: number, tier: Tier, what: string): void {
  if (amount > capCents)
    b.needApproval(`${what}_cap_${tier}`, `${usd(amount)} is above the ${tier} tier ${what} cap of ${usd(capCents)}`);
  else b.pass(`${what}_cap_${tier}`);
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
    const item = order.items.find((i) => i.sku === args.sku);
    if (!item) b.deny("item_in_order", `${args.sku} is not in order ${order.id}`);
    else if (args.qty > item.qty) b.deny("item_in_order", `the order has ${item.qty} of ${args.sku}`);
    else {
      b.pass("item_in_order");
      const e = returnEligibility(order, f.products.get(args.sku), f.now);
      if (!e.eligible)
        b.deny(e.reason === "final sale" ? "final_sale" : "return_window", `not returnable: ${e.reason}`);
      else b.pass("return_window");
      const open = f.returns.find((r) => r.orderId === order.id && r.sku === args.sku && r.status !== "rejected");
      if (open) b.deny("no_duplicate_return", `a return for ${args.sku} already exists (${open.id}, ${open.status})`);
      else b.pass("no_duplicate_return");
    }
  }
  return b.done();
}

export function checkRefund(
  args: { order_id: string; amount_cents: number; reason: Refund["reason"] },
  f: PolicyFacts,
  policy: PolicySettings,
): PolicyDecision {
  const b = new Builder();
  common(b, f, policy, true);
  moneyGuards(b, f, args.amount_cents);
  const order = f.order;
  const tier = f.customer?.tier ?? "standard";
  if (order && f.payment) {
    const remaining = refundableCents(f.payment);
    switch (args.reason) {
      case "return": {
        const received = f.returns.filter((r) => r.orderId === order.id && r.status === "received");
        const value = received.reduce(
          (sum, r) => sum + r.qty * (order.items.find((i) => i.sku === r.sku)?.unitPriceCents ?? 0),
          0,
        );
        if (received.length === 0)
          b.deny("return_received", "no return for this order has been received by the warehouse");
        else if (args.amount_cents > value)
          b.deny("refund_matches_return", `the received return is worth ${usd(value)}`);
        else b.pass("return_received");
        break;
      }
      case "lost_package":
        if (f.shipment?.status !== "lost")
          b.deny(
            "shipment_lost",
            `the carrier has not declared the shipment lost (status ${f.shipment?.status ?? "none"})`,
          );
        else b.pass("shipment_lost");
        break;
      case "duplicate_charge":
        if (f.payment.duplicateChargeCents <= 0) b.deny("duplicate_capture", "the payment has no duplicate capture");
        else if (args.amount_cents > f.payment.duplicateChargeCents)
          b.deny("duplicate_capture", `the duplicate capture is ${usd(f.payment.duplicateChargeCents)}`);
        else b.pass("duplicate_capture");
        break;
      case "price_adjustment": {
        const age = daysSince(order.placedAt, f.now);
        const diff = order.items.reduce(
          (s, i) => s + i.qty * Math.max(i.unitPriceCents - (f.products.get(i.sku)?.priceCents ?? i.unitPriceCents), 0),
          0,
        );
        if (age > PRICE_ADJUSTMENT_DAYS)
          b.deny("price_adjustment_window", `the order is older than ${PRICE_ADJUSTMENT_DAYS} days`);
        else if (diff <= 0) b.deny("price_dropped", "no item in the order is cheaper now");
        else if (args.amount_cents > diff) b.deny("price_dropped", `the price difference is ${usd(diff)}`);
        else b.pass("price_dropped");
        break;
      }
      case "goodwill":
        if (f.goodwillCentsGiven + args.amount_cents > policy.goodwillMaxCents) {
          b.deny("goodwill_limit", `goodwill is limited to ${usd(policy.goodwillMaxCents)} per conversation`);
        } else b.pass("goodwill_limit");
        break;
    }
    if (args.reason !== "duplicate_charge" && args.amount_cents > remaining) {
      b.deny("refundable_amount", `only ${usd(remaining)} of the order is still refundable`);
    }
    cap(b, args.amount_cents, policy.refundCapCents[tier], tier, "refund");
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
  common(b, f, policy, args.reason === "delay");
  moneyGuards(b, f, args.amount_cents);
  const tier = f.customer?.tier ?? "standard";
  if (args.reason === "delay") {
    if (!f.shipment || !DELAY_CREDIT_STATUSES.has(f.shipment.status)) {
      b.deny("shipment_delayed", `a delay credit needs a delayed shipment (status ${f.shipment?.status ?? "none"})`);
    } else b.pass("shipment_delayed");
    cap(b, args.amount_cents, policy.creditCapCents[tier], tier, "credit");
  } else if (f.goodwillCentsGiven + args.amount_cents > policy.goodwillMaxCents) {
    b.deny("goodwill_limit", `goodwill is limited to ${usd(policy.goodwillMaxCents)} per conversation`);
  } else b.pass("goodwill_limit");
  return b.done();
}
