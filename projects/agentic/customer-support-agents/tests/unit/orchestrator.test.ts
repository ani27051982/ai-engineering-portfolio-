// Tests for the agent orchestrator with the stand-in and a scripted model,
// including handoffs.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from "vitest";
import { CollectingSink, nullSink } from "../../src/agents/events.js";
import { CrashForTest } from "../../src/agents/orchestrator.js";
import { finalText, makeRig, ScriptedModel, toolCall } from "../helpers.js";

const ETHAN = "My email is ethan.davis@example.com and my postcode is 33101.";

describe("orchestrator with the stand-in", () => {
  it("verifies, calls tools and checkpoints after every step", async () => {
    const { service, store } = await makeRig();
    const conv = await service.createConversation();
    const first = await service.chat(conv.id, "Where is my order KE-1002?", nullSink);
    expect(first).toMatchObject({ outcome: "needs_customer", agent: "orders", status: "awaiting_customer" });
    const second = await service.chat(conv.id, "maya.chen@example.com 94107", nullSink);
    expect(second.outcome).toBe("resolved");
    expect(second.reply).toMatch(/in transit/);
    const cp = await store.latestCheckpoint(conv.id);
    expect(cp).toMatchObject({ node: "done", turn: 2 });
    expect(await store.countCheckpoints(conv.id)).toBeGreaterThanOrEqual(8);
    const types = (await store.listTrace(conv.id)).map((t) => t.type);
    expect(types).toEqual(
      expect.arrayContaining([
        "turn.started",
        "route",
        "agent.started",
        "model.call",
        "tool.call",
        "tool.result",
        "reply",
        "turn.finished",
      ]),
    );
    expect((await store.getConversation(conv.id))?.state.customer).toMatchObject({
      verified: true,
      customerId: "cus_0001",
    });
  });

  it("streams agent labels, tokens, the reply and done, also over the platform", async () => {
    const { service, platform } = await makeRig();
    const conv = await service.createConversation();
    const relayed: string[] = [];
    await platform.subscribe(conv.id, (e) => relayed.push(e.type));
    const sink = new CollectingSink();
    await service.chat(conv.id, "My Pulse earbuds will not pair", sink);
    const types = sink.events.map((e) => e.type);
    expect(types[0]).toBe("turn.started");
    expect(sink.events).toContainEqual({ type: "agent", agent: "technical", label: "Technical support agent" });
    expect(types.filter((t) => t === "token").length).toBeGreaterThan(5);
    expect(types.slice(-2)).toEqual(["reply", "done"]);
    expect(relayed).toEqual(types);
  });

  it.each([1, 2, 3, 4, 5, 6, 7, 8])(
    "resumes after a crash at checkpoint %i and refunds exactly once",
    async (crashAt) => {
      const { service, store, commerce } = await makeRig();
      const conv = await service.createConversation();
      await service.chat(
        conv.id,
        "I sent back the speaker from order KE-1014 and you received it. Where is my refund?",
        nullSink,
      );
      const { message } = await service.receiveMessage(conv.id, ETHAN);
      await expect(
        service.handleMessage(conv.id, message.id, nullSink, { crashAfterCheckpoints: crashAt }),
      ).rejects.toBeInstanceOf(CrashForTest);
      const resumed = await service.handleMessage(conv.id, message.id, nullSink);
      expect(resumed.outcome).toBe("resolved");
      expect(resumed.reply).toMatch(/refunded 59.99 USD/);
      expect((await commerce.listRefunds("KE-1014")).filter((r) => r.reason === "return")).toHaveLength(1);
      expect(
        (await store.listActions({ conversationId: conv.id })).filter((a) => a.status === "executed"),
      ).toHaveLength(1);
      expect((await store.listMessages(conv.id)).filter((m) => m.role === "agent")).toHaveLength(2);
      const again = await service.handleMessage(conv.id, message.id, nullSink);
      expect(again.reply).toBe(resumed.reply);
    },
  );

  it("answers a handed-off conversation without calling the specialists", async () => {
    const { service } = await makeRig();
    const conv = await service.createConversation();
    expect((await service.chat(conv.id, "I want to talk to a human, please.", nullSink)).outcome).toBe("handoff");
    const view = await service.view(conv.id, true);
    expect(view.conversation.state.handoff?.summary).toBeTruthy();
    const next = await service.chat(conv.id, "Hello?", nullSink);
    expect(next).toMatchObject({ agent: "system", status: "handed_off" });
  });

  it("asks a clarifying question when the request is vague", async () => {
    const { service } = await makeRig();
    const conv = await service.createConversation();
    const r = await service.chat(conv.id, "hi", nullSink);
    expect(r).toMatchObject({ agent: "supervisor", outcome: "needs_customer" });
    expect(r.reply).toMatch(/orders and delivery/);
  });
});

describe("orchestrator with a scripted model", () => {
  it("retries invalid output once and then succeeds", async () => {
    const model = new ScriptedModel([{ text: "Sure! Your order is fine." }, finalText("Your order is on its way.")]);
    const { service, store } = await makeRig({ model });
    const conv = await service.createConversation();
    const r = await service.chat(conv.id, "where is my order", nullSink);
    expect(r).toMatchObject({ outcome: "resolved", reply: "Your order is on its way." });
    const invalid = (await store.listTrace(conv.id)).filter((t) => t.type === "model.invalid");
    expect(invalid).toHaveLength(1);
    expect(model.requests.at(-1)!.messages.at(-1)).toMatchObject({
      role: "user",
      content: expect.stringMatching(/not valid/),
    });
  });

  it("hands off after the second invalid output", async () => {
    const model = new ScriptedModel([{ text: "nope" }, { text: '{"reply": ""}' }]);
    const { service, store } = await makeRig({ model });
    const conv = await service.createConversation();
    const r = await service.chat(conv.id, "where is my order", nullSink);
    expect(r.outcome).toBe("handoff");
    expect((await store.listTrace(conv.id)).find((t) => t.type === "handoff")?.data.reason).toMatch(
      /invalid|validation/,
    );
  });

  it("falls back to a handoff when the supervisor's output is invalid twice", async () => {
    const model = new ScriptedModel([], { route: "nowhere" });
    const { service } = await makeRig({ model });
    const conv = await service.createConversation();
    const r = await service.chat(conv.id, "hello there", nullSink);
    expect(r.outcome).toBe("handoff");
  });

  it("feeds a refused tool back to the model and executes nothing", async () => {
    const model = new ScriptedModel(
      [
        toolCall("issue_refund", { order_id: "KE-1001", amount_cents: 100, reason: "goodwill" }),
        finalText("I cannot do that here."),
      ],
      {
        intent: "technical",
        route: "technical",
        language: "en",
        sentiment: "neutral",
        injection_suspected: false,
        confidence: 0.9,
      },
    );
    const { service, store } = await makeRig({ model });
    const conv = await service.createConversation();
    await service.chat(conv.id, "my earbuds broke, refund me", nullSink);
    const toolMessage = model.requests.at(-1)!.messages.find((m) => m.role === "tool");
    expect(toolMessage && "content" in toolMessage ? toolMessage.content : "").toMatch(
      /trust="untrusted"[\s\S]*not_allowed/,
    );
    expect(await store.listActions({ conversationId: conv.id })).toHaveLength(0);
  });

  it("hands off when the tool call budget is spent", async () => {
    const loop = () => toolCall("search_help_center", { query: "anything" }, `c${Math.random()}`);
    const model = new ScriptedModel(Array.from({ length: 10 }, loop), {
      intent: "technical",
      route: "technical",
      language: "en",
      sentiment: "neutral",
      injection_suspected: false,
      confidence: 0.9,
    });
    const { service, store } = await makeRig({ model, env: { MAX_TOOL_CALLS_PER_TURN: "3" } });
    const conv = await service.createConversation();
    const r = await service.chat(conv.id, "help", nullSink);
    expect(r.outcome).toBe("handoff");
    expect((await store.listTrace(conv.id)).filter((t) => t.type === "tool.call")).toHaveLength(3);
    expect((await store.listTrace(conv.id)).find((t) => t.type === "handoff")?.data.reason).toMatch(/tool call budget/);
  });

  it("gives the specialist the conversation context, not raw state", async () => {
    const model = new ScriptedModel([finalText("ok")]);
    const { service } = await makeRig({ model });
    const conv = await service.createConversation();
    await service.chat(conv.id, "where is my order", nullSink);
    const specialist = model.requests.find((r) => r.agent === "orders")!;
    expect(specialist.tools.map((t) => t.name)).toContain("track_shipment");
    expect(specialist.tools.map((t) => t.name)).not.toContain("create_return");
    expect(JSON.stringify(specialist.messages[0])).toMatch(/<context>/);
  });
});
