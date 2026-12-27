// Tests for the agent guardrails: allowlists, refund and substitution limits,
// confidence and parsing.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from "vitest";
import { applyGuardrails, extractJson, partialLines } from "../src/agent/policy.js";
import { RuleBasedStandIn } from "../src/agent/providers.js";
import { DEFAULT_POLICY } from "../src/config.js";
import type { IssueContext, IssueTrigger } from "../src/contracts.js";
import { ADDRESS, decisionJson } from "./helpers.js";

function context(trigger: IssueTrigger, overrides: Partial<IssueContext> = {}): IssueContext {
  return {
    issueId: "ord-1-issue-1",
    orderId: "ord-1",
    trigger,
    order: {
      customerId: "cust-001",
      lines: [{ sku: "TENT-2P", name: "Two-person trail tent", quantity: 1, unitPriceCents: 18900 }],
      totalCents: 18900,
      note: null,
      shippingAddress: ADDRESS,
    },
    completedSteps: [],
    paymentAuthorized: false,
    paymentRetries: 0,
    failure: {},
    ...overrides,
  };
}

const guard = (ctx: IssueContext, raw: string | null, policy = DEFAULT_POLICY) => applyGuardrails(ctx, raw, null, policy, "test");

const lampShortage = context("stock_shortage", {
  order: { ...context("stock_shortage").order, lines: [{ sku: "LAMP-150", name: "headlamp", quantity: 2, unitPriceCents: 2900 }], totalCents: 5800 },
  failure: { shortages: [{ sku: "LAMP-150", requested: 2, available: 0, unitPriceCents: 2900, substitutes: [{ sku: "LAMP-300", unitPriceCents: 3900, available: 20 }] }] },
});

describe("guardrails", () => {
  it("accepts an in-policy decision and keeps the model's message draft", () => {
    const d = guard(context("payment_declined"), decisionJson({ category: "payment_declined", action: "retry_payment" }));
    expect(d).toMatchObject({ action: "retry_payment", outcome: "accepted", reasons: [], reviewRequired: false, customerMessage: "Hello from the shop." });
  });

  it("escalates an action outside the category allowlist", () => {
    const d = guard(context("payment_declined"), decisionJson({ category: "payment_declined", action: "ship_partial" }));
    expect(d).toMatchObject({ action: "escalate_to_human", outcome: "escalated", reasons: ["action_not_allowed"], reviewRequired: true });
    expect(d.proposed?.action).toBe("ship_partial");
    expect(d.customerMessage).toContain("a member of our team will review it");
  });

  it("escalates an unknown action and a category that does not fit the trigger", () => {
    expect(guard(context("payment_declined"), decisionJson({ category: "payment_declined", action: "issue_voucher" })).reasons).toEqual(["unknown_action"]);
    expect(guard(context("payment_declined"), decisionJson({ category: "stock_shortage", action: "ship_partial" })).reasons).toEqual(["category_not_allowed"]);
    expect(guard(context("payment_declined"), decisionJson({ category: "billing", action: "retry_payment" })).reasons).toEqual(["unknown_category"]);
  });

  it("escalates a refund above the limit", () => {
    const ctx = context("address_invalid", { paymentAuthorized: true, order: { ...context("address_invalid").order, totalCents: 30000 } });
    const d = guard(ctx, decisionJson({ category: "address_invalid", action: "cancel_and_refund" }));
    expect(d).toMatchObject({ action: "escalate_to_human", reasons: ["refund_over_limit"], refundCents: 30000 });
    const under = guard(context("address_invalid", { paymentAuthorized: true }), decisionJson({ category: "address_invalid", action: "cancel_and_refund" }));
    expect(under).toMatchObject({ action: "cancel_and_refund", outcome: "accepted", refundCents: 18900 });
  });

  it("counts the value of unshipped units against the refund limit for ship_partial", () => {
    const ctx = context("stock_shortage", {
      order: { ...context("stock_shortage").order, lines: [{ sku: "TENT-2P", name: "tent", quantity: 3, unitPriceCents: 18900 }], totalCents: 56700 },
      failure: { shortages: [{ sku: "TENT-2P", requested: 3, available: 1, unitPriceCents: 18900, substitutes: [] }] },
    });
    const raw = decisionJson({ category: "stock_shortage", action: "ship_partial" });
    expect(guard(ctx, raw)).toMatchObject({ action: "escalate_to_human", reasons: ["refund_over_limit"], refundCents: 37800 });
    expect(guard(ctx, raw, { ...DEFAULT_POLICY, refundLimitCents: 40000 })).toMatchObject({ action: "ship_partial", outcome: "accepted" });
  });

  it("checks substitutions: offered, in stock, and within the value limit", () => {
    const sub = (sku?: string) => decisionJson({ category: "stock_shortage", action: "substitute_item", substitute_sku: sku });
    expect(guard(lampShortage, sub("LAMP-300"))).toMatchObject({ action: "substitute_item", substitutionCostCents: 2000 });
    expect(guard(lampShortage, sub("TENT-2P")).reasons).toEqual(["substitute_not_offered"]);
    expect(guard(lampShortage, sub()).reasons).toEqual(["substitute_missing"]);
    expect(guard(lampShortage, sub("LAMP-300"), { ...DEFAULT_POLICY, substitutionLimitCents: 1999 }).reasons).toEqual(["substitution_over_limit"]);
  });

  it("counts what the order already holds of a substitute, and every line of the replaced SKU", () => {
    const lines = [
      { sku: "LAMP-150", name: "headlamp", quantity: 1, unitPriceCents: 2900 },
      { sku: "LAMP-300", name: "headlamp", quantity: 2, unitPriceCents: 3900 },
      { sku: "LAMP-150", name: "headlamp", quantity: 1, unitPriceCents: 2900 },
    ];
    const ctx = (available: number): IssueContext => ({
      ...lampShortage,
      order: { ...lampShortage.order, lines, totalCents: 13600 },
      failure: { shortages: [{ ...lampShortage.failure.shortages![0]!, substitutes: [{ sku: "LAMP-300", unitPriceCents: 3900, available }] }] },
    });
    const raw = decisionJson({ category: "stock_shortage", action: "substitute_item", substitute_sku: "LAMP-300" });
    expect(guard(ctx(3), raw).reasons).toEqual(["substitute_out_of_stock"]);
    expect(guard(ctx(4), raw)).toMatchObject({ action: "substitute_item", reasons: [], substitutionCostCents: 2000 });
  });

  it("hands the free quantity of a SKU to its lines in order for a partial shipment", () => {
    const lines = [
      { sku: "LAMP-300", quantity: 2, unitPriceCents: 2900 },
      { sku: "BOTTLE-1L", quantity: 1, unitPriceCents: 1900 },
      { sku: "LAMP-300", quantity: 3, unitPriceCents: 3900 },
    ];
    const short = (available: number) => [{ sku: "LAMP-300", requested: 5, available, unitPriceCents: 2900, substitutes: [] }];
    expect(partialLines(lines, short(3)).map((l) => [l.sku, l.quantity])).toEqual([["LAMP-300", 2], ["BOTTLE-1L", 1], ["LAMP-300", 1]]);
    expect(partialLines(lines, short(1)).map((l) => [l.sku, l.quantity])).toEqual([["LAMP-300", 1], ["BOTTLE-1L", 1]]);
    expect(partialLines(lines, short(0)).map((l) => l.sku)).toEqual(["BOTTLE-1L"]);
    const order = { ...lampShortage.order, lines: lines.map((l) => ({ ...l, name: l.sku })), totalCents: 19400 };
    const d = guard({ ...lampShortage, order, failure: { shortages: short(3) } }, decisionJson({ category: "stock_shortage", action: "ship_partial" }));
    expect(d).toMatchObject({ action: "ship_partial", refundCents: 2 * 3900 });
  });

  it("escalates output with a character the database cannot store", () => {
    for (const bad of ["Hello \u0000", "Hello \ud83d"]) {
      const raw = decisionJson({ category: "payment_declined", action: "retry_payment", customer_message: bad });
      expect(guard(context("payment_declined"), raw).reasons).toEqual(["malformed_output"]);
    }
    const emoji = decisionJson({ category: "payment_declined", action: "retry_payment", customer_message: "Hello \u{1f600}" });
    expect(guard(context("payment_declined"), emoji).action).toBe("retry_payment");
  });

  it("enforces the payment retry limit", () => {
    const d = guard(context("payment_declined", { paymentRetries: 1 }), decisionJson({ category: "payment_declined", action: "retry_payment" }));
    expect(d.reasons).toEqual(["retry_limit_reached"]);
  });

  it("sends low-confidence decisions to the review queue with the proposal kept", () => {
    const d = guard(context("payment_declined"), decisionJson({ category: "payment_declined", action: "retry_payment", confidence: 0.69 }));
    expect(d).toMatchObject({ action: "escalate_to_human", reasons: ["low_confidence"], confidence: 0.69, reviewRequired: true });
    expect(d.proposed?.action).toBe("retry_payment");
  });

  it("falls back to escalate_to_human on malformed or schema-invalid output and on provider errors", () => {
    const ctx = context("payment_declined");
    expect(guard(ctx, "I think you should retry the payment").reasons).toEqual(["malformed_output"]);
    expect(guard(ctx, '{"category": "payment_declined", "action": "retry_payment"').reasons).toEqual(["malformed_output"]);
    expect(guard(ctx, decisionJson({ category: "payment_declined", action: "retry_payment", confidence: 1.7 })).reasons).toEqual(["malformed_output"]);
    expect(guard(ctx, decisionJson({ category: "payment_declined", action: "retry_payment", customer_message: "" })).reasons).toEqual(["malformed_output"]);
    expect(applyGuardrails(ctx, null, "timeout", DEFAULT_POLICY, "test")).toMatchObject({ action: "escalate_to_human", reasons: ["agent_error"], proposed: null });
  });

  it("parses JSON wrapped in a code fence", () => {
    const raw = "Here is my decision:\n```json\n" + decisionJson({ category: "payment_declined", action: "retry_payment" }) + "\n```";
    expect(extractJson(raw)).toMatchObject({ action: "retry_payment" });
    expect(guard(context("payment_declined"), raw).outcome).toBe("accepted");
  });

  it("treats the agent's own escalation as accepted but still opens a review", () => {
    const d = guard(context("payment_declined"), decisionJson({ category: "payment_declined", action: "escalate_to_human", confidence: 0.3 }));
    expect(d).toMatchObject({ action: "escalate_to_human", outcome: "accepted", reasons: [], reviewRequired: true });
  });
});

describe("rule-based stand-in", () => {
  const standIn = new RuleBasedStandIn();
  const decide = async (ctx: IssueContext) => JSON.parse(await standIn.complete("", "", ctx)) as { category: string; action: string; confidence: number };

  it("is labelled as a stand-in and is deterministic", async () => {
    expect(standIn.model).toBe("rule-based stand-in (not a model)");
    const ctx = context("payment_declined", { failure: { declineCode: "processor_unavailable" } });
    expect(await standIn.complete("", "", ctx)).toBe(await standIn.complete("", "", ctx));
  });

  it("maps triggers and notes to categories and actions", async () => {
    expect(await decide(context("payment_declined", { failure: { declineCode: "processor_unavailable" } }))).toMatchObject({ action: "retry_payment" });
    expect(await decide(context("payment_declined", { paymentRetries: 1, failure: { declineCode: "processor_unavailable" } }))).toMatchObject({ action: "cancel_and_refund" });
    expect(await decide(context("payment_declined", { failure: { declineCode: "insufficient_funds" } }))).toMatchObject({ action: "request_customer_info" });
    expect(await decide(lampShortage)).toMatchObject({ action: "substitute_item" });
    const note = (text: string) => context("customer_note", { order: { ...context("customer_note").order, note: text } });
    expect(await decide(note("Please leave it with the neighbour"))).toMatchObject({ category: "delivery_instruction", action: "proceed" });
    expect(await decide(note("Please cancel my order"))).toMatchObject({ category: "cancellation_request", confidence: 0.85 });
    expect(await decide(note("Cancel if it cannot ship by Friday"))).toMatchObject({ category: "cancellation_request", confidence: 0.55 });
    expect(await decide(note("Can I swap the jacket for size L?"))).toMatchObject({ category: "change_request", confidence: 0.5 });
  });
});
