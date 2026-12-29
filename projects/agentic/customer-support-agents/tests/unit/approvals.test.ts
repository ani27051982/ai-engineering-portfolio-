// Tests for approvals: decisions while a turn runs, interrupted decisions, asking again after a
// rejection, and what the customer and the conversation are left with.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from "vitest";
import { nullSink, type EventSink } from "../../src/agents/events.js";
import { ConflictError } from "../../src/service.js";
import { finalText, makeRig, ScriptedModel, toolCall, type RigOptions, type TestRig } from "../helpers.js";

const SOFIA = { email: "sofia.rossi@example.org", postcode: "10003" };
const TV = { order_id: "KE-1005", amount_cents: 129_900, reason: "return" };

async function pendingTv(opts: RigOptions = {}, sink: EventSink = nullSink) {
  const rig = await makeRig(opts);
  const conv = await rig.service.createConversation();
  await rig.service.chat(
    conv.id,
    "My TV return for order KE-1005 arrived at your warehouse last week. Please refund me.",
    nullSink,
  );
  await rig.service.chat(conv.id, `${SOFIA.email} ${SOFIA.postcode}`, sink);
  return { ...rig, conv };
}

const onlyApproval = async (rig: TestRig) => (await rig.store.listApprovals({}))[0]!;

describe("approvals", () => {
  it("can be approved again when the payment failed, and pay once", async () => {
    const rig = await pendingTv();
    const approval = await onlyApproval(rig);
    const real = rig.commerce.issueRefund.bind(rig.commerce);
    rig.commerce.issueRefund = async () => {
      throw new Error("connection terminated");
    };
    await expect(rig.service.decideApproval(approval.id, "approve", "lead-1")).rejects.toThrow("connection terminated");
    rig.commerce.issueRefund = real;
    await expect(rig.service.decideApproval(approval.id, "reject", "lead-1")).rejects.toBeInstanceOf(ConflictError);
    const out = await rig.service.decideApproval(approval.id, "approve", "lead-1");
    expect(out.action).toMatchObject({ status: "executed" });
    expect(await rig.commerce.listRefunds("KE-1005")).toHaveLength(1);
    await expect(rig.service.decideApproval(approval.id, "approve", "lead-1")).rejects.toBeInstanceOf(ConflictError);
  });

  it("are finished by the maintenance pass, whichever step was interrupted", async () => {
    for (const step of ["issueRefund", "completeAction", "addMessage", "saveConversation", "settleApproval"] as const) {
      const rig = await pendingTv();
      const approval = await onlyApproval(rig);
      const target = (step === "issueRefund" ? rig.commerce : rig.store) as unknown as Record<string, unknown>;
      target[step] = async () => {
        throw new Error("connection terminated");
      };
      await expect(rig.service.decideApproval(approval.id, "approve", "lead-1")).rejects.toThrow("terminated");
      delete target[step];
      await rig.service.maintain();
      expect(await rig.commerce.listRefunds("KE-1005"), step).toHaveLength(1);
      expect(await onlyApproval(rig)).toMatchObject({ status: "approved", settledAt: expect.any(String) });
      const messages = await rig.store.listMessages(rig.conv.id);
      expect(
        messages.filter((m) => m.role === "human"),
        step,
      ).toHaveLength(1);
      expect((await rig.store.getConversation(rig.conv.id))?.status).toBe("resolved");
      const audit = (await rig.store.listAudit({})).map((a) => a.event);
      expect(audit.filter((e) => e === "action.executed" || e === "approval.approved")).toHaveLength(2);
      expect(rig.bus.published.filter((e) => e.topic === "support.action.executed")).toHaveLength(1);
      await rig.service.maintain();
      expect((await rig.store.listMessages(rig.conv.id)).length).toBe(messages.length);
    }
  });

  it("given while the agent still writes its reply wait for the turn and are carried out", async () => {
    let decision: Promise<unknown> | undefined;
    const model = new ScriptedModel(
      [toolCall("verify_customer", SOFIA, "a"), toolCall("issue_refund", TV, "b"), finalText("A team lead will look.")],
      { intent: "returns_refunds", route: "returns", language: "en", sentiment: "neutral", confidence: 0.9 },
    );
    const rig = await makeRig({ model });
    const conv = await rig.service.createConversation();
    await rig.service.chat(conv.id, "Refund my TV", {
      emit: (e) => {
        if (e.type === "approval.requested")
          decision = rig.service.decideApproval(e.approval_id, "approve", "lead-1").catch((err: Error) => err);
      },
    });
    expect(await decision).toMatchObject({ action: { status: "executed" } });
    expect(await rig.commerce.listRefunds("KE-1005")).toHaveLength(1);
    expect((await rig.store.getConversation(conv.id))?.status).toBe("resolved");
    expect((await rig.store.listMessages(conv.id)).map((m) => m.role)).toEqual(["customer", "agent", "human"]);
  });

  it("given after the turn crashed are carried out, and the resumed turn agrees with them", async () => {
    const model = () =>
      new ScriptedModel(
        [
          toolCall("verify_customer", SOFIA, "a"),
          toolCall("issue_refund", TV, "b"),
          finalText("A team lead will look."),
        ],
        { intent: "returns_refunds", route: "returns", language: "en", sentiment: "neutral", confidence: 0.9 },
      );
    const rig = await makeRig({ model: model() });
    const conv = await rig.service.createConversation();
    const { message } = await rig.service.receiveMessage(conv.id, "Refund my TV");
    // route, specialist, tools (verify), specialist, tools (approval): then the process dies.
    await expect(
      rig.service.handleMessage(conv.id, message.id, nullSink, { crashAfterCheckpoints: 5 }),
    ).rejects.toThrow(/crash/);
    const approval = await onlyApproval(rig);
    expect((await rig.service.decideApproval(approval.id, "approve", "lead-1")).action?.status).toBe("executed");
    const r = await rig.service.handleMessage(conv.id, message.id, nullSink);
    expect(r).toMatchObject({ resumed: true, outcome: "resolved", status: "resolved" });
    expect(await rig.commerce.listRefunds("KE-1005")).toHaveLength(1);
    expect((await rig.store.listMessages(conv.id)).filter((m) => m.role === "agent")).toHaveLength(1);
  });

  it("go back to the queue when the customer asks again after a rejection", async () => {
    const rig = await makeRig();
    const conv = await rig.service.createConversation();
    const text = "You have my returned monitor from order KE-1015. I need the refund please.";
    await rig.service.chat(conv.id, text, nullSink);
    await rig.service.chat(conv.id, "chloe.wilson@example.com 80202", nullSink);
    await rig.service.decideApproval((await onlyApproval(rig)).id, "reject", "lead-1", "please send photos first");
    const again = await rig.service.chat(conv.id, `Here are the photos. ${text}`, nullSink);
    expect(again.outcome).toBe("awaiting_approval");
    const pending = await rig.store.listApprovals({ status: "pending" });
    expect(pending).toHaveLength(1);
    await rig.service.decideApproval(pending[0]!.id, "approve", "lead-1");
    expect(await rig.commerce.listRefunds("KE-1015")).toHaveLength(1);
    expect((await rig.store.listActions({})).map((a) => a.status).sort()).toEqual(["executed", "rejected"]);
  });

  it("keep counting after the next message", async () => {
    const rig = await pendingTv();
    await rig.service.decideApproval((await onlyApproval(rig)).id, "approve", "lead-1");
    await rig.service.chat(rig.conv.id, "thanks", nullSink);
    expect((await rig.store.getConversation(rig.conv.id))?.state.actionsExecuted).toBe(1);
    const resolved = rig.bus.published.filter((e) => e.topic === "support.conversation.resolved");
    expect(resolved.map((e) => e.value.actions_executed)).toEqual([1]);
  });

  it("leave a conversation that was handed to a person with that person", async () => {
    const rig = await pendingTv();
    await rig.service.chat(rig.conv.id, "I want to talk to a human, please.", nullSink);
    await rig.service.decideApproval((await onlyApproval(rig)).id, "approve", "lead-1");
    expect((await rig.store.getConversation(rig.conv.id))?.status).toBe("handed_off");
    expect(await rig.commerce.listRefunds("KE-1005")).toHaveLength(1);
  });

  it("do not hide a handoff of the same turn", async () => {
    const model = new ScriptedModel(
      [
        toolCall("verify_customer", SOFIA, "a"),
        toolCall("issue_refund", TV, "b"),
        toolCall("escalate_to_human", { reason: "asks for a manager" }, "c"),
        finalText("A colleague takes over.", "handoff"),
      ],
      { intent: "returns_refunds", route: "returns", language: "en", sentiment: "neutral", confidence: 0.9 },
    );
    const rig = await makeRig({ model });
    const conv = await rig.service.createConversation();
    const r = await rig.service.chat(conv.id, "Refund my TV and get me a manager", nullSink);
    expect(r).toMatchObject({ outcome: "handoff", status: "handed_off" });
    expect(await rig.store.listApprovals({ status: "pending" })).toHaveLength(1);
  });

  it("keep the conversation waiting while the customer asks something else", async () => {
    const rig = await pendingTv();
    const r = await rig.service.chat(rig.conv.id, "What payment methods do you accept?", nullSink);
    expect(r).toMatchObject({ outcome: "resolved", status: "awaiting_approval" });
    await rig.service.decideApproval((await onlyApproval(rig)).id, "approve", "lead-1");
    expect((await rig.store.getConversation(rig.conv.id))?.status).toBe("resolved");
  });

  it("are not refused because the agent used up the conversation's actions while they waited", async () => {
    const credit = (n: number) => toolCall("apply_store_credit", { amount_cents: n, reason: "goodwill" }, `g${n}`);
    const model = new ScriptedModel(
      [
        toolCall("verify_customer", SOFIA, "a"),
        toolCall("issue_refund", TV, "b"),
        credit(100),
        credit(200),
        credit(300),
        credit(400),
        finalText("A team lead will look."),
      ],
      { intent: "billing", route: "billing", language: "en", sentiment: "neutral", confidence: 0.9 },
    );
    const rig = await makeRig({ model });
    const conv = await rig.service.createConversation();
    await rig.service.chat(conv.id, "Refund my TV", nullSink);
    // The agent itself is held to three.
    expect((await rig.store.listActions({})).filter((a) => a.status === "executed")).toHaveLength(3);
    const out = await rig.service.decideApproval((await onlyApproval(rig)).id, "approve", "lead-1");
    expect(out.approval.failure).toBeUndefined();
    expect(await rig.commerce.listRefunds("KE-1005")).toHaveLength(1);
  });

  it("are not refused because the price adjustment window ended while they waited", async () => {
    const rig = await makeRig({ env: { REFUND_CAP_STANDARD_CENTS: "5000", REFUND_CAP_PLUS_CENTS: "5000" } });
    const ask = async () => {
      const conv = await rig.service.createConversation();
      const text = "I bought the laptop in order KE-1020 last week and now it is cheaper. Can I get the difference?";
      await rig.service.chat(conv.id, text, nullSink);
      return rig.service.chat(conv.id, "My email is ryan.cohen@example.com and my postcode is 37203.", nullSink);
    };
    expect((await ask()).outcome).toBe("awaiting_approval");
    rig.clock.advance(12 * 86_400_000);
    expect((await ask()).reply).toMatch(/older than 14 days/);
    const pending = await rig.store.listApprovals({ status: "pending" });
    const out = await rig.service.decideApproval(pending[0]!.id, "approve", "lead-1");
    expect(out.approval.failure).toBeUndefined();
    expect(await rig.commerce.listRefunds("KE-1020")).toEqual([expect.objectContaining({ amountCents: 10_000 })]);
  });

  it("pass the reviewer's note on to the customer", async () => {
    const rig = await pendingTv();
    await rig.service.decideApproval((await onlyApproval(rig)).id, "approve", "lead-1", "sorry for the wait");
    expect((await rig.store.listMessages(rig.conv.id)).at(-1)?.text).toMatch(/1299.00 USD: sorry for the wait\./);
  });

  it("say why an approved refund did not run, without telling the customer about a fraud flag", async () => {
    const rig = await pendingTv();
    const customers = (rig.commerce as unknown as { customers: Map<string, { fraudFlag: boolean }> }).customers;
    customers.get("cus_0003")!.fraudFlag = true;
    const out = await rig.service.decideApproval((await onlyApproval(rig)).id, "approve", "lead-1");
    expect(out.action).toBeUndefined();
    expect(out.approval.failure).toMatch(/flagged by the fraud team/);
    const text = (await rig.store.listMessages(rig.conv.id)).at(-1)!.text;
    expect(text).toMatch(/can no longer be completed\./);
    expect(text).not.toMatch(/fraud|cap/i);
    expect((await rig.store.getConversation(rig.conv.id))?.status).toBe("awaiting_customer");
  });
});
