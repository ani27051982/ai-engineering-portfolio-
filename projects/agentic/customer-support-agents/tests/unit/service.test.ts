// Tests for the support service: deduplication, rate limits, approvals and the
// customer view.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from "vitest";
import { nullSink } from "../../src/agents/events.js";
import { ConflictError, NotFoundError, RateLimitedError } from "../../src/service.js";
import { makeRig } from "../helpers.js";

async function awaitingApproval() {
  const rig = await makeRig();
  const conv = await rig.service.createConversation();
  await rig.service.chat(
    conv.id,
    "My TV return for order KE-1005 arrived at your warehouse last week. Please refund me.",
    nullSink,
  );
  const r = await rig.service.chat(conv.id, "sofia.rossi@example.org 10003", nullSink);
  expect(r.outcome).toBe("awaiting_approval");
  const [approval] = await rig.store.listApprovals({ status: "pending" });
  return { ...rig, conv, approval: approval! };
}

describe("support service", () => {
  it("returns the first message for a repeated client message id", async () => {
    const { service } = await makeRig();
    const conv = await service.createConversation();
    const a = await service.receiveMessage(conv.id, "hello", "client-1");
    const b = await service.receiveMessage(conv.id, "hello again", "client-1");
    expect(b).toMatchObject({ duplicate: true, message: { id: a.message.id, text: "hello" } });
  });

  it("validates messages and rate limits per conversation", async () => {
    const { service } = await makeRig({ env: { MESSAGES_PER_MINUTE: "2" } });
    const conv = await service.createConversation();
    await expect(service.receiveMessage("conv_missing", "hi")).rejects.toBeInstanceOf(NotFoundError);
    await expect(service.receiveMessage(conv.id, "   ")).rejects.toBeInstanceOf(ConflictError);
    await expect(service.receiveMessage(conv.id, "x".repeat(2001))).rejects.toBeInstanceOf(ConflictError);
    await service.receiveMessage(conv.id, "one");
    await service.receiveMessage(conv.id, "two");
    await expect(service.receiveMessage(conv.id, "three")).rejects.toBeInstanceOf(RateLimitedError);
  });

  it("executes an approved refund once, tells the customer and publishes events", async () => {
    const { service, store, commerce, bus, conv, approval } = await awaitingApproval();
    expect(await commerce.listRefunds("KE-1005")).toHaveLength(0);
    const out = await service.decideApproval(approval.id, "approve", "lead-1");
    expect(out.action).toMatchObject({ status: "executed", tool: "issue_refund", amountCents: 129_900 });
    expect(await commerce.listRefunds("KE-1005")).toEqual([
      expect.objectContaining({ amountCents: 129_900, approvedBy: "lead-1" }),
    ]);
    const view = await service.view(conv.id, true);
    expect(view.conversation.status).toBe("resolved");
    expect(view.messages.at(-1)).toMatchObject({
      role: "human",
      text: expect.stringMatching(/approved your refund of 1299.00 USD/),
    });
    expect(bus.published.map((e) => e.topic)).toEqual(
      expect.arrayContaining(["support.action.executed", "support.conversation.resolved"]),
    );
    expect(bus.published.find((e) => e.topic === "support.action.executed")?.value).toMatchObject({
      approved_by: "lead-1",
      amount_cents: 129_900,
    });
    await expect(service.decideApproval(approval.id, "approve", "lead-2")).rejects.toBeInstanceOf(ConflictError);
    expect(await commerce.listRefunds("KE-1005")).toHaveLength(1);
    expect((await store.listAudit({ conversationId: conv.id })).map((a) => a.event)).toEqual(
      expect.arrayContaining(["approval.approved", "action.executed"]),
    );
  });

  it("records a rejection without executing anything", async () => {
    const { service, store, commerce, conv, approval } = await awaitingApproval();
    const out = await service.decideApproval(approval.id, "reject", "lead-1", "please send photos first");
    expect(out.action).toBeUndefined();
    expect(await commerce.listRefunds("KE-1005")).toHaveLength(0);
    expect((await store.getAction(approval.actionId))?.status).toBe("rejected");
    const view = await service.view(conv.id, false);
    expect(view.conversation.status).toBe("awaiting_customer");
    expect(view.messages.at(-1)?.text).toMatch(/please send photos first/);
  });

  it("checks every other rule again when the approval arrives", async () => {
    const { service, commerce, approval } = await awaitingApproval();
    const customer = await commerce.getCustomer("cus_0003");
    customer!.fraudFlag = true;
    // The memory store returns copies, so flag the stored record through its private map for this test.
    (commerce as unknown as { customers: Map<string, typeof customer> }).customers.set("cus_0003", customer);
    const out = await service.decideApproval(approval.id, "approve", "lead-1");
    expect(out.action).toBeUndefined();
    expect(await commerce.listRefunds("KE-1005")).toHaveLength(0);
  });

  it("hides the handoff summary and human names from the customer view", async () => {
    const { service } = await makeRig();
    const conv = await service.createConversation();
    await service.chat(conv.id, "I want to talk to a human, please.", nullSink);
    expect((await service.view(conv.id, false)).conversation.state).not.toHaveProperty("handoff");
    const full = await service.view(conv.id, true);
    expect(full.conversation.state.handoff).toBeDefined();
    expect(full.trace?.length).toBeGreaterThan(0);
    expect(full.checkpoints).toBeGreaterThan(0);
  });

  it("describes the running configuration and labels the stand-in", async () => {
    const { service } = await makeRig();
    expect(service.meta()).toMatchObject({
      provider: "standin",
      stand_in: true,
      embedder: "hashing",
      store: "memory",
      platform: "memory",
      events: "memory",
    });
  });
});
