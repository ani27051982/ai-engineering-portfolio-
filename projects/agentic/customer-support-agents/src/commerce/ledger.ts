// Author: Animesh Kumar Dubey

/**
 * What an order can still be paid, worked out from everything already recorded on it. Pure functions,
 * used by the policy checker (to explain a refusal) and by both commerce stores (inside the
 * transaction that writes, under the customer's lock), so the two can never disagree.
 */
import type {
  CommerceFacts,
  CreditInput,
  Order,
  Payment,
  Product,
  Refund,
  RefundInput,
  ReturnInput,
  ReturnRecord,
  StoreCredit,
} from "./types.js";

export interface Refusal {
  rule: string;
  reason: string;
}

/** An action that the rules stopped. Nothing was written. */
export class ActionRefusedError extends Error {
  constructor(
    readonly refusals: Refusal[],
    readonly rules: string[] = refusals.map((r) => r.rule),
  ) {
    super(`refused: ${refusals.map((r) => r.reason).join("; ")}`);
  }
  get reasons(): string[] {
    return this.refusals.map((r) => r.reason);
  }
}

export const usd = (cents: number) => `${(cents / 100).toFixed(2)} USD`;

type History = Pick<CommerceFacts, "returns" | "refunds" | "products"> & { order: Order; payment: Payment };

/** Amount the order can still be refunded (the duplicate capture is refundable separately). */
export function refundableCents(payment: Payment | undefined): number {
  return payment ? Math.max(payment.amountCents - payment.refundedCents, 0) : 0;
}

/** Units of an item that are not in a return yet (a rejected return frees its units again). */
export function unitsLeft(order: Order, returns: ReturnRecord[], sku: string): number {
  const ordered = order.items.find((i) => i.sku === sku)?.qty ?? 0;
  const inReturns = returns
    .filter((r) => r.orderId === order.id && r.sku === sku && r.status !== "rejected")
    .reduce((n, r) => n + r.qty, 0);
  return Math.max(ordered - inReturns, 0);
}

/** How much cheaper one unit is today. Final-sale items (open box, gift cards) get no price adjustment. */
function dropPerUnit(unitPriceCents: number, product: Product | undefined): number {
  return product && !product.finalSale ? Math.max(unitPriceCents - product.priceCents, 0) : 0;
}

/** Price adjustments already paid, per SKU. */
function adjusted(h: Pick<History, "order" | "refunds" | "products">): Map<string, number> {
  const out = new Map<string, number>();
  const add = (sku: string, cents: number) => out.set(sku, (out.get(sku) ?? 0) + cents);
  for (const r of h.refunds) {
    if (r.reason !== "price_adjustment") continue;
    if (r.items) {
      for (const [sku, cents] of Object.entries(r.items)) add(sku, cents);
      continue;
    }
    // Written before the split was recorded: give it to the items that are cheaper now, then to any.
    let left = r.amountCents;
    for (const limit of [
      (i: Order["items"][number]) => i.qty * dropPerUnit(i.unitPriceCents, h.products.get(i.sku)),
      (i: Order["items"][number]) => i.qty * i.unitPriceCents,
    ]) {
      for (const i of h.order.items) {
        const part = Math.min(left, Math.max(limit(i) - (out.get(i.sku) ?? 0), 0));
        if (part > 0) add(i.sku, part);
        left -= part;
      }
    }
  }
  return out;
}

/**
 * Who has the price adjustments: the units in each return, and the units still with the customer. A
 * return takes its units' share along when it is created (`adjustedCents`), and what is paid later is
 * for the units that were kept. Returns without a recorded share (seeded, or written by the version
 * before this one) took nothing when they are refunded already, and otherwise share evenly.
 */
function adjustmentShares(h: Pick<History, "order" | "refunds" | "returns" | "products">): {
  returned: Map<string, number>;
  kept: Map<string, number>;
} {
  const kept = adjusted(h);
  const returned = new Map<string, number>();
  const take = (r: ReturnRecord, cents: number) => {
    returned.set(r.id, cents);
    kept.set(r.sku, Math.max((kept.get(r.sku) ?? 0) - cents, 0));
  };
  const active = h.returns.filter((r) => r.orderId === h.order.id && r.status !== "rejected");
  const open = active.filter((r) => r.adjustedCents === undefined && r.status !== "refunded");
  for (const r of active) if (!open.includes(r)) take(r, r.adjustedCents ?? 0);
  for (const [i, r] of open.entries()) {
    const units = open
      .slice(i)
      .filter((o) => o.sku === r.sku)
      .reduce((n, o) => n + o.qty, unitsLeft(h.order, h.returns, r.sku));
    take(r, Math.floor(((kept.get(r.sku) ?? 0) * r.qty) / units));
  }
  return { returned, kept };
}

/** Shares that are not recorded yet. Every action on the order records them before it changes anything. */
export function unrecordedShares(
  h: Parameters<typeof adjustmentShares>[0],
): { returnId: string; adjustedCents: number }[] {
  const { returned } = adjustmentShares(h);
  return h.returns
    .filter((r) => r.adjustedCents === undefined && returned.has(r.id))
    .map((r) => ({ returnId: r.id, adjustedCents: returned.get(r.id)! }));
}

/** The part of the price adjustments paid so far that the units of a new return take along. */
export function newReturnShare(
  h: Parameters<typeof adjustmentShares>[0],
  input: Pick<ReturnInput, "sku" | "qty">,
): number {
  const units = unitsLeft(h.order, h.returns, input.sku);
  return Math.floor(((adjustmentShares(h).kept.get(input.sku) ?? 0) * input.qty) / Math.max(units, 1));
}

/** The price difference still owed: per item, for the units the customer keeps, less what those units got before. */
export function priceAdjustment(h: Pick<History, "order" | "refunds" | "returns" | "products">): {
  availableCents: number;
  paidCents: number;
  items: [sku: string, cents: number][];
} {
  const { kept } = adjustmentShares(h);
  const items = h.order.items.map((i): [string, number] => {
    const owed = unitsLeft(h.order, h.returns, i.sku) * dropPerUnit(i.unitPriceCents, h.products.get(i.sku));
    return [i.sku, Math.max(owed - (kept.get(i.sku) ?? 0), 0)];
  });
  return {
    availableCents: items.reduce((s, [, cents]) => s + cents, 0),
    paidCents: [...adjusted(h).values()].reduce((s, cents) => s + cents, 0),
    items,
  };
}

/** Which items a price adjustment of this amount pays for (recorded with the refund). */
export function adjustmentItems(h: Parameters<typeof priceAdjustment>[0], amountCents: number): Record<string, number> {
  const out: Record<string, number> = {};
  let left = amountCents;
  for (const [sku, cents] of priceAdjustment(h).items) {
    const part = Math.min(left, cents);
    if (part > 0) out[sku] = part;
    left -= part;
  }
  return out;
}

/** What each received return is worth: the price paid, less the price adjustment its units already got. */
export function receivedReturns(
  h: Pick<History, "order" | "refunds" | "returns" | "products">,
): { record: ReturnRecord; valueCents: number }[] {
  const { returned } = adjustmentShares(h);
  return h.returns
    .filter((r) => r.orderId === h.order.id && r.status === "received")
    .map((record) => {
      const price = h.order.items.find((i) => i.sku === record.sku)?.unitPriceCents ?? 0;
      return { record, valueCents: Math.max(record.qty * price - (returned.get(record.id) ?? 0), 0) };
    });
}

/**
 * The received returns that a refund pays for: one, or all of them together, and always in full. A
 * part would close the return and leave the rest unpaid, or pay one return twice. The store marks
 * exactly these as refunded.
 */
export function coveredReturns(h: History, amountCents: number, returnId?: string): ReturnRecord[] | Refusal {
  const received = receivedReturns(h);
  if (received.length === 0)
    return { rule: "return_received", reason: "no return for this order has been received by the warehouse" };
  const candidates = returnId ? received.filter((r) => r.record.id === returnId) : received;
  if (candidates.length === 0)
    return { rule: "return_received", reason: `${returnId} is not a received return of this order` };
  const left = refundableCents(h.payment);
  if (left === 0) return candidates.map((r) => r.record); // nothing to match: refused as not refundable
  const due = (returns: typeof received) =>
    Math.min(
      returns.reduce((s, r) => s + r.valueCents, 0),
      left,
    );
  const match = [candidates, ...candidates.map((r) => [r])].find((returns) => due(returns) === amountCents);
  if (match) return match.map((r) => r.record);
  const each = candidates.map((r) => `${r.record.id}: ${usd(due([r]))}`).join(", ");
  return {
    rule: "refund_matches_return",
    reason:
      candidates.length === 1
        ? `a return is refunded in full, with its return_id (${each})`
        : `the order has ${candidates.length} received returns (${each}); refund each in full with its return_id, or all together (${usd(due(candidates))})`,
  };
}

/** Why the order's history does not allow this refund; empty when it does. */
export function refundRefusals(h: History, input: Pick<RefundInput, "amountCents" | "reason" | "returnId">): Refusal[] {
  const out: Refusal[] = [];
  switch (input.reason) {
    case "return": {
      const covered = coveredReturns(h, input.amountCents, input.returnId);
      if (!Array.isArray(covered)) out.push(covered);
      break;
    }
    case "duplicate_charge": {
      const left = h.payment.duplicateChargeCents;
      if (left <= 0) out.push({ rule: "duplicate_capture", reason: "the payment has no duplicate capture" });
      else if (input.amountCents > left)
        out.push({ rule: "duplicate_capture", reason: `the duplicate capture is ${usd(left)}` });
      break;
    }
    case "price_adjustment": {
      const { availableCents, paidCents } = priceAdjustment(h);
      if (availableCents <= 0)
        out.push({
          rule: "price_dropped",
          reason:
            paidCents > 0
              ? `the price difference on this order was already refunded (${usd(paidCents)})`
              : "no item in the order is cheaper now",
        });
      else if (input.amountCents > availableCents)
        out.push({ rule: "price_dropped", reason: `the price difference is ${usd(availableCents)}` });
      break;
    }
  }
  const remaining = refundableCents(h.payment);
  if (input.reason !== "duplicate_charge" && input.amountCents > remaining)
    out.push({ rule: "refundable_amount", reason: `only ${usd(remaining)} of the order is still refundable` });
  return out;
}

/** Why an item cannot be returned (again); empty when it can. The return window is the policy checker's. */
export function returnRefusals(
  order: Order,
  returns: ReturnRecord[],
  input: Pick<ReturnInput, "sku" | "qty">,
): Refusal[] {
  const item = order.items.find((i) => i.sku === input.sku);
  if (!item) return [{ rule: "item_in_order", reason: `${input.sku} is not in order ${order.id}` }];
  if (input.qty > item.qty) return [{ rule: "item_in_order", reason: `the order has ${item.qty} of ${input.sku}` }];
  const left = unitsLeft(order, returns, input.sku);
  if (input.qty <= left) return [];
  const open = returns.find((r) => r.orderId === order.id && r.sku === input.sku && r.status !== "rejected");
  return [
    {
      rule: "no_duplicate_return",
      reason:
        left === 0
          ? `a return for ${input.sku} already exists (${open?.id}, ${open?.status})`
          : `only ${left} of ${input.sku} ${left === 1 ? "is" : "are"} not in a return yet`,
    },
  ];
}

/** One delay credit per order. A credit from before orders were recorded counts for each of them. */
export function creditRefusals(credits: StoreCredit[], input: Pick<CreditInput, "reason" | "orderId">): Refusal[] {
  if (input.reason !== "delay" || !input.orderId) return [];
  const earlier = credits.find((c) => c.reason === "delay" && (!c.orderId || c.orderId === input.orderId));
  return earlier
    ? [
        {
          rule: "one_delay_credit",
          reason: `a credit of ${usd(earlier.amountCents)} for this delay was already given`,
        },
      ]
    : [];
}

/** Money the agents gave out as goodwill since a date: credits (goodwill, service failure) and goodwill refunds. */
export function goodwillSince(f: Pick<CommerceFacts, "credits" | "goodwillRefunds">, since: string): number {
  const from = Date.parse(since);
  return [...f.credits.filter((c) => c.reason !== "delay"), ...f.goodwillRefunds]
    .filter((x) => Date.parse(x.createdAt) >= from)
    .reduce((s, x) => s + x.amountCents, 0);
}

/** What was refunded on the order without a person's approval. */
export function unapprovedRefunds(refunds: Refund[]): number {
  return refunds.filter((r) => !r.approvedBy).reduce((s, r) => s + r.amountCents, 0);
}
