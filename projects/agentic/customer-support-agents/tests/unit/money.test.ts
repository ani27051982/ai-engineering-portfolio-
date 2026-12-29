// Tests that refunds, credits and returns are decided against the customer's whole history, in every
// conversation together, and carried out exactly once when something fails in between.
//
// Author: Animesh Kumar Dubey

import { beforeEach, describe, expect, it } from "vitest";
import { nullSink } from "../../src/agents/events.js";
import { initialState, type ConversationState } from "../../src/agents/state.js";
import { MemoryCommerceStore } from "../../src/commerce/memory.js";
import { ToolRuntime } from "../../src/tools/runtime.js";
import { canonicalJson, sha256 } from "../../src/util/hash.js";
import { commerceContract } from "../commerce-contract.js";
import {
  finalText,
  FakeKafkaBus,
  makeRig,
  memoryWorld,
  moneyDataset,
  ScriptedModel,
  toolCall,
  type TestRig,
} from "../helpers.js";

describe("in-memory commerce store", () => {
  commerceContract(async () => {
    const store = new MemoryCommerceStore(moneyDataset());
    return { store, world: memoryWorld(store) };
  });
});

const RYAN = "My email is ryan.cohen@example.com and my postcode is 37203.";
const PRIYA = "My email is priya.patel@example.com and my postcode is 30309.";
const ETHAN = "My email is ethan.davis@example.com and my postcode is 33101.";

/** The same request in a new conversation. */
async function ask(rig: TestRig, text: string, identity: string) {
  const conv = await rig.service.createConversation();
  await rig.service.chat(conv.id, text, nullSink);
  return { id: conv.id, ...(await rig.service.chat(conv.id, identity, nullSink)) };
}

describe("across conversations", () => {
  it("pays a price difference once", async () => {
    const rig = await makeRig();
    const text = "I bought the laptop in order KE-1020 last week and now it is cheaper. Can I get the difference?";
    expect((await ask(rig, text, RYAN)).reply).toMatch(/100.00 USD/);
    const second = await ask(rig, text, RYAN);
    expect(second.reply).toMatch(/already refunded/);
    expect((await rig.commerce.getPayment("KE-1020"))?.refundedCents).toBe(10_000);
    const [action] = await rig.store.listActions({ conversationId: second.id });
    expect(action).toMatchObject({ status: "denied", rules: expect.arrayContaining(["price_dropped"]) });
  });

  it("credits a delay once", async () => {
    const rig = await makeRig();
    const text = "Order KE-1011 is delayed again. Can I get something for the trouble?";
    await ask(rig, text, PRIYA);
    expect((await ask(rig, text, PRIYA)).reply).toMatch(/already given/);
    expect((await rig.commerce.getCustomer("cus_0009"))?.storeCreditCents).toBe(1_000);
  });
});

describe("one agent's proposals", () => {
  let rig: TestRig;
  let runtime: ToolRuntime;
  let state: ConversationState;
  let conversation = "conv_a";
  let turn = 1;
  let n = 0;
  const as = (customerId: string) => {
    state = { ...initialState(), customer: { verified: true, customerId } };
  };
  const run = (name: string, args: unknown, agent: "billing" | "returns" | "orders" = "billing") =>
    runtime.execute({ id: `c${++n}`, name, arguments: args }, { conversationId: conversation, turn, agent, state });

  beforeEach(async () => {
    rig = await makeRig({ dataset: moneyDataset() });
    runtime = new ToolRuntime(rig.service.toolDeps);
    conversation = "conv_a";
    turn = 1;
  });

  it("do not become another refund because the note is worded differently", async () => {
    as("cus_0018");
    const args = { order_id: "KE-1020", amount_cents: 10_000, reason: "price_adjustment" };
    const all = [];
    for (const note of ["a", "b", "c"]) all.push(await run("issue_refund", { ...args, note }));
    expect(all.map((r) => r.outcome)).toEqual(["ok", "ok", "ok"]);
    expect(all.slice(1).every((r) => r.result.replayed)).toBe(true);
    expect(await rig.commerce.listRefunds("KE-1020")).toHaveLength(1);
  });

  it("are found again when the version before this one recorded them, with the note in the key", async () => {
    as("cus_0022");
    const old = async (args: Record<string, unknown>, status: "executed" | "executing" | "rejected", id: string) =>
      rig.store.recordAction({
        id,
        conversationId: conversation,
        turn: 1,
        agent: "billing",
        tool: "apply_store_credit",
        args,
        idempotencyKey: `${conversation}:apply_store_credit:${sha256(canonicalJson(args)).slice(0, 16)}`,
        status,
        amountCents: Number(args.amount_cents),
        rules: [],
        reasons: [],
        ...(status === "executed" ? { result: { credit_id: "crd_1" }, executedAt: "2026-12-01T12:00:00.000Z" } : {}),
        createdAt: "2026-12-01T12:00:00.000Z",
      });
    // Paid, and the turn was interrupted before it said so.
    const paid = { amount_cents: 1_000, reason: "goodwill", note: "slow parcel" };
    await old(paid, "executed", "act_old1");
    for (const note of ["slow parcel", "sorry", undefined])
      expect((await run("apply_store_credit", { ...paid, note })).result).toMatchObject({ replayed: true });
    expect((await rig.commerce.getCustomer("cus_0022"))?.storeCreditCents).toBe(0);
    // Started, not paid: carried out once, under the old key.
    const started = { amount_cents: 500, reason: "goodwill", note: "slow parcel" };
    await old(started, "executing", "act_old2");
    const r = await run("apply_store_credit", started);
    expect(r).toMatchObject({ outcome: "ok", actionId: "act_old2" });
    expect((await rig.commerce.findCreditByKey(r.idempotencyKey!))?.amountCents).toBe(500);
    expect((await run("apply_store_credit", started)).result.replayed).toBe(true);
    expect((await rig.commerce.getCustomer("cus_0022"))?.storeCreditCents).toBe(500);
    // Refused earlier: asked for again in a later turn, it is a new request.
    const refused = { amount_cents: 200, reason: "goodwill", note: "slow parcel" };
    await old(refused, "rejected", "act_old3");
    expect((await run("apply_store_credit", refused)).outcome).toBe("denied");
    turn = 2;
    const again = await run("apply_store_credit", refused);
    expect(again.outcome).toBe("ok");
    expect(again.actionId).not.toBe("act_old3");
  });

  it("count service failure credits and goodwill together, per customer", async () => {
    as("cus_0022");
    expect((await run("apply_store_credit", { amount_cents: 2_500, reason: "service_failure" })).outcome).toBe("ok");
    expect(state.goodwillCentsGiven).toBe(2_500);
    const more = await run("apply_store_credit", { amount_cents: 1, reason: "service_failure" });
    expect(more.policy?.rules).toContain("goodwill_limit");
    conversation = "conv_b";
    as("cus_0022");
    const other = await run("issue_refund", { order_id: "KE-1024", amount_cents: 100, reason: "goodwill" });
    expect(other.policy?.rules).toContain("goodwill_limit");
    rig.clock.advance(31 * 86_400_000);
    expect((await run("apply_store_credit", { amount_cents: 2_500, reason: "goodwill" })).outcome).toBe("ok");
  });

  it("cannot stay under the cap by splitting a refund", async () => {
    as("cus_0005");
    const lost = { order_id: "KE-1007", reason: "lost_package" };
    rig.settings.policy.refundCapCents.standard = 5_000;
    expect((await run("issue_refund", { ...lost, amount_cents: 5_000 }, "orders")).outcome).toBe("ok");
    const rest = await run("issue_refund", { ...lost, amount_cents: 3_900 }, "orders");
    expect(rest.outcome).toBe("pending_approval");
    expect(rest.policy?.reasons.join()).toMatch(/after 50.00 USD already refunded/);
  });

  it("are checked again when they are carried out, so a race between two conversations pays once", async () => {
    as("cus_0006");
    const args = { order_id: "KE-1008", amount_cents: 5_999, reason: "duplicate_charge" };
    const other = { ...state };
    const results = await Promise.all([
      run("issue_refund", args),
      runtime.execute(
        { id: "x", name: "issue_refund", arguments: args },
        { conversationId: "conv_b", turn: 1, agent: "billing", state: other },
      ),
    ]);
    expect(results.map((r) => r.outcome).sort()).toEqual(["denied", "ok"]);
    expect(await rig.commerce.listRefunds("KE-1008")).toHaveLength(1);
    const actions = await rig.store.listActions({});
    expect(actions.map((a) => a.status).sort()).toEqual(["denied", "executed"]);
  });

  it("see what each received return is worth", async () => {
    as("cus_0018");
    await run("issue_refund", { order_id: "KE-1020", amount_cents: 10_000, reason: "price_adjustment" });
    const returns = (rig.commerce as unknown as { returns: unknown[] }).returns;
    returns.push({
      id: "ret_1020_1",
      orderId: "KE-1020",
      customerId: "cus_0018",
      sku: "KE-LAP-100",
      qty: 1,
      reason: "changed_mind",
      status: "received",
      createdAt: "2026-11-30T12:00:00.000Z",
    });
    const conv = await rig.service.createConversation();
    await rig.service.chat(conv.id, "You received my return for order KE-1020. Where is my refund?", nullSink);
    const r = await rig.service.chat(conv.id, RYAN, nullSink);
    expect(r.outcome).toBe("awaiting_approval");
    expect(await rig.store.listApprovals({ conversationId: conv.id })).toEqual([
      expect.objectContaining({ amountCents: 109_900 }),
    ]);
  });
});

describe("a failure between the payment and its record", () => {
  const TEXT = "I sent back the speaker from order KE-1014 and you received it. Where is my refund?";

  async function interrupted(breakIt: (rig: TestRig) => void) {
    const rig = await makeRig({ env: { KAFKA_BOOTSTRAP_SERVERS: "b.test:9092" }, bus: new FakeKafkaBus() });
    const conv = await rig.service.createConversation();
    await rig.service.chat(conv.id, TEXT, nullSink);
    const { message } = await rig.service.receiveMessage(conv.id, ETHAN);
    breakIt(rig);
    await expect(rig.service.handleMessage(conv.id, message.id, nullSink)).rejects.toThrow("connection terminated");
    return { rig, conv, message };
  }
  const fail = () => {
    throw new Error("connection terminated");
  };

  it("after the refund: the resumed turn reports it, with one refund, one audit entry and one event", async () => {
    const { rig, conv, message } = await interrupted(({ store }) => {
      // Whichever write records the result fails once, as if the process died after the commit.
      const s = store as unknown as Record<string, unknown>;
      for (const name of ["updateAction", "completeAction"]) {
        const real = s[name];
        if (typeof real !== "function") continue;
        s[name] = async () => {
          // Back to the methods of the class.
          delete s.updateAction;
          delete s.completeAction;
          fail();
        };
      }
    });
    expect(await rig.commerce.listRefunds("KE-1014")).toHaveLength(1);
    const r = await rig.service.handleMessage(conv.id, message.id, nullSink);
    expect(r.reply).toMatch(/refunded 59.99 USD/);
    expect(await rig.commerce.listRefunds("KE-1014")).toHaveLength(1);
    const audit = await rig.store.listAudit({ conversationId: conv.id });
    expect(audit.filter((a) => a.event === "action.executed")).toHaveLength(1);
    expect(rig.bus.published.filter((e) => e.topic === "support.action.executed")).toHaveLength(1);
    expect((await rig.store.getConversation(conv.id))?.state.actionsExecuted).toBe(1);
  });

  it("before the refund: nothing is reported as executed, and the retry pays", async () => {
    const { rig, conv, message } = await interrupted(({ commerce }) => {
      const real = commerce.issueRefund.bind(commerce);
      commerce.issueRefund = async (...args) => {
        commerce.issueRefund = real;
        return fail() ?? real(...args);
      };
    });
    expect((await rig.store.listActions({})).map((a) => a.status)).toEqual(["executing"]);
    expect((await rig.store.getConversation(conv.id))?.status).not.toBe("resolved");
    expect((await rig.service.handleMessage(conv.id, message.id, nullSink)).reply).toMatch(/refunded 59.99 USD/);
    expect((await rig.store.listActions({})).map((a) => a.status)).toEqual(["executed"]);
  });

  it("is recorded by the maintenance pass, and the turn that resumes later finds it", async () => {
    const { rig, conv, message } = await interrupted(({ store }) => {
      store.completeAction = async () => fail();
    });
    delete (rig.store as Partial<TestRig["store"]>).completeAction;
    // The money has moved: audit entry and event do not wait for the turn, which may never resume.
    await rig.service.maintain();
    expect(await rig.store.listActions({})).toEqual([
      expect.objectContaining({ status: "executed", result: expect.objectContaining({ amount_cents: 5_999 }) }),
    ]);
    expect(rig.bus.published.filter((e) => e.topic === "support.action.executed")).toHaveLength(1);
    await rig.service.maintain();
    expect((await rig.service.handleMessage(conv.id, message.id, nullSink)).reply).toMatch(/refunded 59.99 USD/);
    expect(await rig.commerce.listRefunds("KE-1014")).toHaveLength(1);
    expect(rig.bus.published.filter((e) => e.topic === "support.action.executed")).toHaveLength(1);
    const audit = await rig.store.listAudit({ conversationId: conv.id });
    expect(audit.filter((a) => a.event === "action.executed")).toHaveLength(1);
  });

  it("is recorded however many other actions wait for their turn", async () => {
    const { rig, conv } = await interrupted(({ store }) => {
      store.completeAction = async () => fail();
    });
    delete (rig.store as Partial<TestRig["store"]>).completeAction;
    const [paid] = await rig.store.listActions({});
    // 250 older actions of conversations whose turn can still be resumed; nothing was paid for them.
    const cp = (await rig.store.latestCheckpoint(conv.id))!;
    for (let i = 0; i < 250; i++) {
      const id = String(i).padStart(3, "0");
      await rig.store.saveCheckpoint({ ...cp, conversationId: `conv_w${id}` });
      await rig.store.recordAction({
        ...paid!,
        id: `act_w${id}`,
        conversationId: `conv_w${id}`,
        idempotencyKey: `w${id}`,
        createdAt: "2026-11-30T12:00:00.000Z",
      });
    }
    await rig.service.maintain();
    expect((await rig.store.getAction(paid!.id))?.status).toBe("executed");
    expect((await rig.store.getAction("act_w249"))?.status).toBe("executing");
  });

  it("marks an action that never ran as denied when its turn is given up", async () => {
    const { rig, conv } = await interrupted(({ commerce }) => {
      commerce.issueRefund = async () => fail();
    });
    // The turn can still be resumed: hands off.
    await rig.service.maintain();
    expect((await rig.store.listActions({})).map((a) => a.status)).toEqual(["executing"]);
    // The conversation moved on without it.
    const cp = (await rig.store.latestCheckpoint(conv.id))!;
    await rig.store.saveCheckpoint({ ...cp, node: "done", turnState: { ...cp.turnState, node: "done" } });
    await rig.service.maintain();
    expect((await rig.store.listActions({})).map((a) => a.status)).toEqual(["denied"]);
    expect(await rig.commerce.listRefunds("KE-1014")).toHaveLength(0);
  });

  it("is finished before the customer's next message is answered", async () => {
    const { rig, conv, message } = await interrupted(({ store }) => {
      store.completeAction = async () => fail();
    });
    delete (rig.store as Partial<TestRig["store"]>).completeAction;
    await rig.service.chat(conv.id, "What payment methods do you accept?", nullSink);
    const messages = await rig.store.listMessages(conv.id);
    expect(messages.filter((m) => m.role === "agent").map((m) => m.turn)).toEqual([1, message.turn, 3]);
    expect(messages.find((m) => m.role === "agent" && m.turn === message.turn)?.text).toMatch(/refunded 59.99/);
    expect((await rig.store.listActions({})).map((a) => a.status)).toEqual(["executed"]);
  });
});

describe("events", () => {
  it("reach Kafka in the end when the broker is away during the refund, each with a fixed id", async () => {
    const bus = new FakeKafkaBus();
    const rig = await makeRig({ env: { KAFKA_BOOTSTRAP_SERVERS: "b.test:9092" }, bus });
    bus.down = true;
    const r = await ask(rig, "I was charged twice for order KE-1008.", "lucas.martin@example.net 98101");
    expect(r.outcome).toBe("resolved");
    expect(bus.published).toHaveLength(0);
    bus.down = false;
    await rig.service.maintain();
    expect(bus.published.map((e) => e.topic)).toEqual(["support.action.executed", "support.conversation.resolved"]);
    const [action] = await rig.store.listActions({});
    expect(bus.published[0]!.value.event_id).toBe(`evt_${action!.id}`);
    expect(bus.published[1]!.value.event_id).toBe(`evt_${r.id}_turn2`);
    await rig.service.maintain();
    expect(bus.published).toHaveLength(2);
  });

  it("wait in the outbox when this process has no broker connection", async () => {
    const rig = await makeRig({ env: { KAFKA_BOOTSTRAP_SERVERS: "b.test:9092" } });
    await ask(rig, "I was charged twice for order KE-1008.", "lucas.martin@example.net 98101");
    await rig.service.maintain();
    expect(rig.bus.published).toHaveLength(0);
    const waiting: string[] = [];
    await rig.store.drainEvents(async (e) => void waiting.push(e.topic));
    expect(waiting).toEqual(["action.executed", "conversation.resolved"]);
  });
});

describe("a model that calls the refund tool twice in one turn", () => {
  it("counts it once", async () => {
    const refund = { order_id: "KE-1014", amount_cents: 5_999, reason: "return" };
    const model = new ScriptedModel([
      toolCall("verify_customer", { email: "ethan.davis@example.com", postcode: "33101" }, "a"),
      toolCall("issue_refund", refund, "b"),
      toolCall("issue_refund", refund, "c"),
      finalText("Refunded."),
    ]);
    const rig = await makeRig({ model });
    const conv = await rig.service.createConversation();
    await rig.service.chat(conv.id, "Refund KE-1014", nullSink);
    expect((await rig.store.getConversation(conv.id))?.state.actionsExecuted).toBe(1);
    expect(rig.bus.published.filter((e) => e.topic === "support.action.executed")).toHaveLength(1);
  });
});
