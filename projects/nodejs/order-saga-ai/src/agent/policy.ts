// Guardrails for the issue agent: allowed actions per category, output schema
// and limit checks.
//
// Author: Animesh Kumar Dubey

import { z } from "zod";
import type { AgentPolicy } from "../config.js";
import type { IssueContext, IssueTrigger, Line, Shortage } from "../contracts.js";
import { findProduct } from "../catalog.js";
import { storableString } from "../text.js";

/**
 * Guardrails for the order issue agent. The prompt describes the rules, but they are enforced here,
 * in code, on whatever the model returns. Anything malformed or out of policy becomes
 * escalate_to_human, and the saga only ever executes the final action computed here.
 */

export const ACTIONS = [
  "retry_payment",
  "ship_partial",
  "substitute_item",
  "request_customer_info",
  "cancel_and_refund",
  "escalate_to_human",
  "proceed",
] as const;
export type Action = (typeof ACTIONS)[number];

export const CATEGORIES = [
  "payment_declined",
  "stock_shortage",
  "address_invalid",
  "delivery_instruction",
  "cancellation_request",
  "change_request",
  "question",
] as const;
export type Category = (typeof CATEGORIES)[number];

/** Which categories the agent may pick for each trigger. */
export const CATEGORIES_BY_TRIGGER: Record<IssueTrigger, readonly Category[]> = {
  payment_declined: ["payment_declined"],
  stock_shortage: ["stock_shortage"],
  address_invalid: ["address_invalid"],
  customer_note: ["delivery_instruction", "cancellation_request", "change_request", "question"],
};

/** Action allowlist per category. */
export const ACTIONS_BY_CATEGORY: Record<Category, readonly Action[]> = {
  payment_declined: ["retry_payment", "request_customer_info", "cancel_and_refund", "escalate_to_human"],
  stock_shortage: ["ship_partial", "substitute_item", "request_customer_info", "cancel_and_refund", "escalate_to_human"],
  address_invalid: ["request_customer_info", "cancel_and_refund", "escalate_to_human"],
  delivery_instruction: ["proceed", "escalate_to_human"],
  cancellation_request: ["cancel_and_refund", "escalate_to_human"],
  change_request: ["substitute_item", "request_customer_info", "proceed", "escalate_to_human"],
  question: ["request_customer_info", "proceed", "escalate_to_human"],
};

/** Shape the model must return. Category and action are plain strings here and checked against the allowlists below. */
export const AgentOutputSchema = z.object({
  category: storableString(),
  action: storableString(),
  rationale: storableString().min(1).max(1000),
  confidence: z.number().min(0).max(1),
  customer_message: storableString().min(1).max(800),
  substitute_sku: storableString().optional(),
});
export type AgentOutput = z.infer<typeof AgentOutputSchema>;

export type GuardrailReason =
  | "agent_error"
  | "malformed_output"
  | "unknown_category"
  | "category_not_allowed"
  | "unknown_action"
  | "action_not_allowed"
  | "retry_limit_reached"
  | "refund_over_limit"
  | "nothing_to_ship"
  | "substitute_missing"
  | "substitute_not_offered"
  | "substitute_out_of_stock"
  | "substitution_over_limit"
  | "low_confidence";

export interface GuardedDecision {
  issueId: string;
  orderId: string;
  trigger: IssueTrigger;
  /** The model's output when it parsed; kept for audit even when it was overruled. */
  proposed: AgentOutput | null;
  category: Category | null;
  /** The action the saga executes. */
  action: Action;
  outcome: "accepted" | "escalated";
  reasons: GuardrailReason[];
  rationale: string;
  confidence: number | null;
  /** Draft for the customer; never sent automatically. */
  customerMessage: string;
  substituteSku?: string;
  /** Money the action gives back to the customer, in cents. */
  refundCents: number;
  /** Price difference the shop absorbs on a substitution, in cents. */
  substitutionCostCents: number;
  provider: string;
  reviewRequired: boolean;
}

export function fallbackMessage(orderId: string): string {
  return `Thank you for your order ${orderId}. We found an issue with it and a member of our team will review it and contact you shortly.`;
}

/** Strips markdown code fences and surrounding prose that models sometimes add around JSON. */
export function extractJson(raw: string): unknown {
  const fenced = /```(?:json)?\s*([\s\S]*?)```/i.exec(raw);
  const text = (fenced?.[1] ?? raw).trim();
  const start = text.indexOf("{");
  const end = text.lastIndexOf("}");
  if (start < 0 || end < start) throw new Error("no JSON object in output");
  return JSON.parse(text.slice(start, end + 1));
}

/** Substitutes the agent may use: the ones inventory offered for a shortage, else catalog substitutes with no stock data. */
export function offeredSubstitutes(ctx: IssueContext): { forSku: string; sku: string; unitPriceCents: number; available: number | null }[] {
  if (ctx.failure.shortages?.length) {
    return ctx.failure.shortages.flatMap((s) =>
      s.substitutes.map((sub) => ({ forSku: s.sku, sku: sub.sku, unitPriceCents: sub.unitPriceCents, available: sub.available })),
    );
  }
  return ctx.order.lines.flatMap((line) =>
    (findProduct(line.sku)?.substitutes ?? []).map((sku) => ({
      forSku: line.sku,
      sku,
      unitPriceCents: findProduct(sku)?.priceCents ?? 0,
      available: null,
    })),
  );
}

/** What ship_partial leaves of the lines: the free quantity of a short SKU is handed to its lines in order. */
export function partialLines<L extends Line>(lines: L[], shortages: Shortage[]): L[] {
  const left = new Map(shortages.map((s) => [s.sku, s.available]));
  return lines.flatMap((line) => {
    const free = left.get(line.sku);
    if (free === undefined) return [line];
    const quantity = Math.min(line.quantity, Math.max(0, free));
    left.set(line.sku, free - quantity);
    return quantity > 0 ? [{ ...line, quantity }] : [];
  });
}

/** Whether ship_partial would ship anything. Checked for the agent's proposal and for a reviewer's choice. */
export function anythingToShip(ctx: IssueContext): boolean {
  return partialLines(ctx.order.lines, ctx.failure.shortages ?? []).length > 0;
}

const totalCents = (lines: Line[]) => lines.reduce((sum, l) => sum + l.quantity * l.unitPriceCents, 0);

export function applyGuardrails(
  ctx: IssueContext,
  raw: string | null,
  error: string | null,
  policy: AgentPolicy,
  provider: string,
): GuardedDecision {
  const base = {
    issueId: ctx.issueId,
    orderId: ctx.orderId,
    trigger: ctx.trigger,
    provider,
    refundCents: 0,
    substitutionCostCents: 0,
  };
  const escalate = (reasons: GuardrailReason[], proposed: AgentOutput | null, category: Category | null): GuardedDecision => ({
    ...base,
    proposed,
    category,
    action: "escalate_to_human",
    outcome: "escalated",
    reasons,
    rationale: proposed?.rationale ?? `Agent output rejected: ${reasons.join(", ")}`,
    confidence: proposed?.confidence ?? null,
    customerMessage: fallbackMessage(ctx.orderId),
    reviewRequired: true,
  });

  if (error !== null || raw === null) return escalate(["agent_error"], null, null);

  let parsed: AgentOutput;
  try {
    const result = AgentOutputSchema.safeParse(extractJson(raw));
    if (!result.success) return escalate(["malformed_output"], null, null);
    parsed = result.data;
  } catch {
    return escalate(["malformed_output"], null, null);
  }

  if (!(CATEGORIES as readonly string[]).includes(parsed.category)) return escalate(["unknown_category"], parsed, null);
  const category = parsed.category as Category;
  if (!CATEGORIES_BY_TRIGGER[ctx.trigger].includes(category)) return escalate(["category_not_allowed"], parsed, category);
  if (!(ACTIONS as readonly string[]).includes(parsed.action)) return escalate(["unknown_action"], parsed, category);
  const action = parsed.action as Action;
  if (!ACTIONS_BY_CATEGORY[category].includes(action)) return escalate(["action_not_allowed"], parsed, category);

  const reasons: GuardrailReason[] = [];
  let refundCents = 0;
  let substitutionCostCents = 0;
  let substituteSku: string | undefined;

  if (action === "retry_payment" && ctx.paymentRetries >= policy.maxPaymentRetries) reasons.push("retry_limit_reached");

  if (action === "cancel_and_refund") refundCents = ctx.paymentAuthorized ? ctx.order.totalCents : 0;

  if (action === "ship_partial") {
    if (!anythingToShip(ctx)) reasons.push("nothing_to_ship");
    refundCents = totalCents(ctx.order.lines) - totalCents(partialLines(ctx.order.lines, ctx.failure.shortages ?? []));
  }

  if (action === "substitute_item") {
    substituteSku = parsed.substitute_sku;
    const offer = offeredSubstitutes(ctx).find((o) => o.sku === substituteSku);
    if (!substituteSku) reasons.push("substitute_missing");
    else if (!offer) reasons.push("substitute_not_offered");
    else {
      const replaced = ctx.order.lines.filter((l) => l.sku === offer.forSku);
      // The order may already hold the substitute on another line; both draw on the same stock.
      const needed = ctx.order.lines.filter((l) => l.sku === offer.forSku || l.sku === offer.sku).reduce((sum, l) => sum + l.quantity, 0);
      if (offer.available !== null && offer.available < needed) reasons.push("substitute_out_of_stock");
      substitutionCostCents = replaced.reduce((sum, l) => sum + Math.max(0, offer.unitPriceCents - l.unitPriceCents) * l.quantity, 0);
      if (substitutionCostCents > policy.substitutionLimitCents) reasons.push("substitution_over_limit");
    }
  }

  if (refundCents > policy.refundLimitCents) reasons.push("refund_over_limit");
  if (parsed.confidence < policy.confidenceThreshold && action !== "escalate_to_human") reasons.push("low_confidence");

  if (reasons.length > 0) {
    return { ...escalate(reasons, parsed, category), refundCents, substitutionCostCents, substituteSku };
  }
  return {
    ...base,
    proposed: parsed,
    category,
    action,
    outcome: "accepted",
    reasons: [],
    rationale: parsed.rationale,
    confidence: parsed.confidence,
    customerMessage: parsed.customer_message,
    substituteSku,
    refundCents,
    substitutionCostCents,
    reviewRequired: action === "escalate_to_human",
  };
}
