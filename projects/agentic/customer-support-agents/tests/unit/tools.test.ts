// Tests for tool specs and the tool runtime: allowlists, validation,
// verification and approvals.
//
// Author: Animesh Kumar Dubey

import { beforeEach, describe, expect, it } from "vitest";
import { initialState, type ConversationState } from "../../src/agents/state.js";
import { idempotencyKey, ToolRuntime } from "../../src/tools/runtime.js";
import { ALLOWLISTS, toolDefinition, toolsFor, TOOL_SCHEMAS } from "../../src/tools/specs.js";
import type { SpecialistName } from "../../src/agents/schemas.js";
import { makeRig, type TestRig } from "../helpers.js";

let rig: TestRig;
let runtime: ToolRuntime;
let state: ConversationState;
let n = 0;
beforeEach(async () => {
  rig = await makeRig();
  runtime = new ToolRuntime(rig.service.toolDeps);
  state = initialState();
});

const run = (agent: SpecialistName, name: string, args: unknown) =>
  runtime.execute({ id: `c${++n}`, name, arguments: args }, { conversationId: "conv_t", turn: 1, agent, state });
const verify = (email = "maya.chen@example.com", postcode = "94107") =>
  run("orders", "verify_customer", { email, postcode });

describe("tool specs", () => {
  it("exposes zod schemas to the model as JSON Schema", () => {
    const def = toolDefinition("issue_refund");
    expect(def.parameters).toMatchObject({
      type: "object",
      required: expect.arrayContaining(["order_id", "amount_cents", "reason"]),
    });
    expect(def.parameters).not.toHaveProperty("$schema");
    expect(Object.keys(TOOL_SCHEMAS)).toEqual(
      expect.arrayContaining([
        "lookup_customer",
        "get_order",
        "track_shipment",
        "list_returns",
        "create_return",
        "issue_refund",
        "apply_store_credit",
        "search_help_center",
        "escalate_to_human",
      ]),
    );
  });
  it("gives each agent only its own tools", () => {
    expect(ALLOWLISTS.technical).toEqual(["search_help_center", "escalate_to_human"]);
    expect(toolsFor("technical").map((t) => t.name)).not.toContain("issue_refund");
    expect(ALLOWLISTS.orders).not.toContain("create_return");
  });
});

describe("tool runtime", () => {
  it("refuses tools outside the agent's allowlist and unknown tools", async () => {
    expect(
      (await run("technical", "issue_refund", { order_id: "KE-1001", amount_cents: 100, reason: "goodwill" })).outcome,
    ).toBe("not_allowed");
    expect((await run("orders", "delete_account", {})).result.error).toBe("unknown_tool");
  });
  it("validates arguments with zod", async () => {
    await verify();
    const r = await run("orders", "get_order", { order_id: "1001; DROP TABLE" });
    expect(r.outcome).toBe("invalid");
    expect((await run("orders", "get_order", { order_id: "ke-1001" })).outcome).toBe("ok");
  });
  it("requires identity verification before account tools", async () => {
    expect((await run("orders", "get_order", { order_id: "KE-1001" })).outcome).toBe("verification_required");
    expect((await verify()).outcome).toBe("ok");
    expect(state.customer).toMatchObject({ verified: true, customerId: "cus_0001" });
    expect((await run("orders", "get_order", { order_id: "KE-1001" })).outcome).toBe("ok");
  });
  it("locks verification after three failures", async () => {
    expect((await verify("maya.chen@example.com", "00000")).result).toMatchObject({
      error: "verification_failed",
      attempts_left: 2,
    });
    await verify("maya.chen@example.com", "00001");
    expect((await verify("maya.chen@example.com", "00002")).result.error).toBe("verification_locked");
    expect((await verify()).result.error).toBe("verification_locked");
    expect(state.customer.verified).toBe(false);
  });
  it("never shows another customer's account or order", async () => {
    await verify();
    expect((await run("orders", "lookup_customer", { email: "sofia.rossi@example.org" })).result.error).toBe(
      "policy_denied",
    );
    const other = await run("orders", "get_order", { order_id: "KE-1005" });
    expect(other.outcome).toBe("not_found");
    expect(JSON.stringify(other.result)).not.toContain("Lumen");
  });
  it("executes an allowed action once per idempotency key", async () => {
    state = { ...initialState(), customer: { verified: true, customerId: "cus_0012" } };
    const args = { order_id: "KE-1014", amount_cents: 5_999, reason: "return" };
    const first = await run("returns", "issue_refund", args);
    expect(first.outcome).toBe("ok");
    expect(first.idempotencyKey).toBe(idempotencyKey("conv_t", "issue_refund", { ...args }));
    const again = await run("returns", "issue_refund", args);
    expect(again.outcome).toBe("ok");
    expect(again.result).toMatchObject({ replayed: true, refund_id: first.result.refund_id });
    expect((await rig.commerce.listRefunds("KE-1014")).filter((r) => r.reason === "return")).toHaveLength(1);
    expect((await rig.commerce.getPayment("KE-1014"))?.refundedCents).toBe(5_999);
  });
  it("queues an over-cap refund for approval, one at a time", async () => {
    state = { ...initialState(), customer: { verified: true, customerId: "cus_0003" } };
    const r = await run("returns", "issue_refund", { order_id: "KE-1005", amount_cents: 129_900, reason: "return" });
    expect(r.outcome).toBe("pending_approval");
    expect(r.approvalId).toBeDefined();
    const [approval] = await rig.store.listApprovals({ status: "pending" });
    expect(approval).toMatchObject({ tool: "issue_refund", amountCents: 129_900, requestedBy: "returns" });
    const second = await run("returns", "issue_refund", {
      order_id: "KE-1005",
      amount_cents: 129_900,
      reason: "return",
      return_id: "ret_1005_1",
    });
    expect(second.result.reasons).toEqual(["another action in this conversation is already waiting for approval"]);
    expect(await rig.commerce.listRefunds("KE-1005")).toHaveLength(0);
  });
  it("records denied actions and writes hash-chained audit entries", async () => {
    state = { ...initialState(), customer: { verified: true, customerId: "cus_0004" } };
    const r = await run("returns", "issue_refund", { order_id: "KE-1006", amount_cents: 19_900, reason: "return" });
    expect(r.outcome).toBe("denied");
    expect(r.policy?.reasons.join()).toMatch(/fraud/);
    const [action] = await rig.store.listActions({});
    expect(action).toMatchObject({ status: "denied", tool: "issue_refund" });
    const audit = await rig.store.listAudit({});
    expect(audit.map((a) => a.event)).toContain("policy.decision");
    expect(await rig.store.verifyAudit()).toMatchObject({ ok: true });
  });
  it("flags instructions inside tool output as untrusted", async () => {
    state = { ...initialState(), customer: { verified: true, customerId: "cus_0020" } };
    const r = await run("orders", "track_shipment", { order_id: "KE-1022" });
    expect(r.outcome).toBe("ok");
    expect(r.flagged).toBe(true);
    const search = await run("technical", "search_help_center", { query: "Pulse earbuds case light colours tip" });
    expect(search.flagged).toBe(true);
  });
  it("records an escalation request", async () => {
    const r = await run("technical", "escalate_to_human", { reason: "no article", priority: "high" });
    expect(r.outcome).toBe("ok");
    expect(r.handoffRequested).toEqual({ reason: "no article", priority: "high" });
  });
});
