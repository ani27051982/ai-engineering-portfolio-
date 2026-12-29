// Integration tests for the Postgres support store: messages, checkpoints,
// actions and audit chain.
//
// Author: Animesh Kumar Dubey

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type pg from "pg";
import { PostgresSupportStore } from "../../src/store/postgres.js";
import { initialState, newTurn } from "../../src/agents/state.js";
import { SupersededError, type ActionRecord, type Approval } from "../../src/store/types.js";
import { createPool } from "../../src/db/pool.js";
import { DATABASE_URL, RUN, prepareDatabase } from "./env.js";

let pool: pg.Pool;
let store: PostgresSupportStore;
const at = "2026-12-01T12:00:00.000Z";
const conv = (n: string) => `conv_it${RUN}_${n}`;

async function newConversation(n: string) {
  const id = conv(n);
  await store.createConversation({
    id,
    status: "open",
    channel: "web",
    state: initialState(),
    createdAt: at,
    updatedAt: at,
  });
  return id;
}

beforeAll(async () => {
  pool = await prepareDatabase();
  store = new PostgresSupportStore(pool);
});
afterAll(async () => pool.end());

describe("Postgres support store", () => {
  it("round-trips conversations and keeps one message per client message id", async () => {
    const id = await newConversation("a");
    const c = await store.getConversation(id);
    expect(c).toMatchObject({ id, status: "open", channel: "web", state: { customer: { verified: false } } });
    const m = {
      conversationId: id,
      turn: 1,
      role: "customer" as const,
      text: "hi",
      clientMessageId: "c-1",
      createdAt: at,
    };
    const first = await store.addMessage({ ...m, id: `msg_it${RUN}_1` });
    const second = await store.addMessage({ ...m, id: `msg_it${RUN}_2`, text: "hi again" });
    expect(first.duplicate).toBe(false);
    expect(second).toMatchObject({ duplicate: true, message: { id: `msg_it${RUN}_1`, text: "hi" } });
    expect(await store.listMessages(id)).toHaveLength(1);
    await store.saveConversation({
      ...c!,
      status: "resolved",
      customerId: "cus_0001",
      updatedAt: new Date().toISOString(),
    });
    // The newest one: the database keeps the conversations of earlier runs, and the list holds 50.
    expect((await store.listConversations({ status: "resolved" })).map((x) => x.id)).toContain(id);
  });

  it("numbers customer messages one after the other, however they arrive", async () => {
    const id = await newConversation("turns");
    const send = (n: number, clientMessageId?: string) =>
      store.addCustomerMessage({
        id: `msg_it${RUN}_t${n}`,
        conversationId: id,
        text: `message ${n} \u0000`,
        ...(clientMessageId ? { clientMessageId } : {}),
        createdAt: at,
      });
    const sent = await Promise.all(Array.from({ length: 8 }, (_, i) => send(i)));
    expect(sent.map((m) => m.message.turn).sort()).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
    const twice = await Promise.all([send(20, "same"), send(21, "same")]);
    expect(new Set(twice.map((m) => m.message.id)).size).toBe(1);
    expect(twice.map((m) => m.message.turn)).toEqual([9, 9]);
    expect(await store.listMessages(id)).toHaveLength(9);
    await expect(
      store.addCustomerMessage({ id: "x", conversationId: "conv_none", text: "x", createdAt: at }),
    ).rejects.toThrow(/not found/);
  });

  it("numbers trace events of concurrent writers and refuses a checkpoint after somebody else's", async () => {
    const id = await newConversation("race");
    const trace = (i: number) =>
      store.addTrace({ conversationId: id, turn: 1, type: "reply", data: { i, text: "\u0000\ud83d" }, at });
    await Promise.all(Array.from({ length: 12 }, (_, i) => trace(i)));
    expect((await store.listTrace(id)).map((t) => t.seq)).toEqual(Array.from({ length: 12 }, (_, i) => i + 1));
    const cp = { conversationId: id, turn: 1, node: "route" as const, state: initialState(), createdAt: at };
    const turnState = newTurn(1, "m1");
    const first = await store.saveCheckpoint({ ...cp, turnState }, 0);
    await store.saveCheckpoint({ ...cp, turnState }, first.seq);
    await expect(store.saveCheckpoint({ ...cp, turnState }, first.seq)).rejects.toBeInstanceOf(SupersededError);
    expect((await store.listInterrupted()).map((c) => [c.conversationId, c.seq])).toContainEqual([id, 2]);
    await store.saveCheckpoint({ ...cp, node: "done", turnState: { ...turnState, node: "done" } }, 2);
    expect((await store.listInterrupted()).map((c) => c.conversationId)).not.toContain(id);
  });

  it("completes an action once, with one audit entry and one event that waits for the broker", async () => {
    const id = await newConversation("complete");
    const action: ActionRecord = {
      id: `act_it${RUN}_c`,
      conversationId: id,
      turn: 1,
      agent: "returns",
      tool: "issue_refund",
      args: { order_id: "KE-1014" },
      idempotencyKey: `${id}:issue_refund:c`,
      status: "executing",
      rules: [],
      reasons: [],
      createdAt: at,
    };
    await store.recordAction(action);
    expect((await store.listUnfinishedActions()).map((a) => a.id)).toContain(action.id);
    const event = { id: `evt_${action.id}`, topic: "action.executed" as const, key: id, payload: { a: 1 } };
    const complete = () =>
      store.completeAction(
        action.id,
        { result: { refund_id: "r1" }, executedAt: at },
        { conversationId: id, actor: "agent:returns", event: "action.executed", data: {} },
        event,
      );
    expect((await Promise.all([complete(), complete(), complete()])).filter(Boolean)).toHaveLength(1);
    expect(await store.listAudit({ conversationId: id })).toHaveLength(1);
    expect((await store.listUnfinishedActions()).map((a) => a.id)).not.toContain(action.id);
    await store.enqueueEvent(event); // the same event id is kept once
    await expect(
      store.drainEvents(async () => {
        throw new Error("no broker");
      }),
    ).rejects.toThrow("no broker");
    const sent: string[] = [];
    let second = -1;
    await store.drainEvents(async (e) => {
      sent.push(e.id);
      second = await store.drainEvents(async (x) => void sent.push(x.id));
    });
    expect(sent).toEqual([event.id]);
    expect(second).toBe(0);
    expect(await store.drainEvents(async (e) => void sent.push(e.id))).toBe(0);
  });

  it("numbers checkpoints and returns the latest", async () => {
    const id = await newConversation("b");
    const base = { conversationId: id, turn: 1, state: initialState(), createdAt: at };
    const turnState = newTurn(1, "m1");
    for (const node of ["route", "specialist", "done"] as const)
      await store.saveCheckpoint({ ...base, node, turnState: { ...turnState, node } });
    expect(await store.countCheckpoints(id)).toBe(3);
    expect(await store.latestCheckpoint(id)).toMatchObject({ seq: 3, node: "done" });
    const t1 = await store.addTrace({
      conversationId: id,
      turn: 1,
      type: "route",
      agent: "supervisor",
      data: { to: "orders" },
      at,
    });
    const t2 = await store.addTrace({ conversationId: id, turn: 1, type: "reply", data: {}, at });
    expect([t1.seq, t2.seq]).toEqual([1, 2]);
  });

  it("stores one action per idempotency key and allows one pending approval per conversation", async () => {
    const id = await newConversation("c");
    const action: ActionRecord = {
      id: `act_it${RUN}_1`,
      conversationId: id,
      turn: 1,
      agent: "returns",
      tool: "issue_refund",
      args: { order_id: "KE-1005" },
      idempotencyKey: `${id}:issue_refund:abc`,
      status: "pending_approval",
      amountCents: 129_900,
      rules: ["refund_cap"],
      reasons: ["over cap"],
      createdAt: at,
    };
    expect((await store.recordAction(action)).replayed).toBe(false);
    const again = await store.recordAction({ ...action, id: `act_it${RUN}_2` });
    expect(again).toMatchObject({ replayed: true, action: { id: action.id } });
    expect((await store.findActionByKey(action.idempotencyKey))?.id).toBe(action.id);
    const approval: Approval = {
      id: `apr_it${RUN}_1`,
      conversationId: id,
      actionId: action.id,
      tool: "issue_refund",
      args: action.args,
      amountCents: 129_900,
      reasons: ["over cap"],
      requestedBy: "returns",
      status: "pending",
      createdAt: at,
    };
    expect(await store.createApproval(approval)).toBeDefined();
    expect(await store.createApproval({ ...approval, id: `apr_it${RUN}_2` })).toBeUndefined();
    expect((await store.getAction(action.id))?.approvalId).toBe(approval.id);
    const decisions = await Promise.all([
      store.decideApproval(approval.id, "approved", "a", undefined, at),
      store.decideApproval(approval.id, "rejected", "b", "no", at),
    ]);
    expect(decisions.filter(Boolean)).toHaveLength(1);
    expect((await store.listUnsettledApprovals()).map((a) => a.id)).toContain(approval.id);
    await store.settleApproval(approval.id, at, "already refunded");
    expect((await store.listUnsettledApprovals()).map((a) => a.id)).not.toContain(approval.id);
    expect(await store.getApproval(approval.id)).toMatchObject({ settledAt: at, failure: "already refunded" });
  });

  it("keeps the audit chain valid under concurrent appends and refuses edits", async () => {
    const id = await newConversation("d");
    const entries = await Promise.all(
      Array.from({ length: 25 }, (_, i) =>
        store.appendAudit({ conversationId: id, actor: "test", event: "test.event", data: { i } }, at),
      ),
    );
    expect(new Set(entries.map((e) => e.seq)).size).toBe(25);
    expect(await store.verifyAudit()).toMatchObject({ ok: true });
    await expect(pool.query("UPDATE audit_log SET actor = 'x' WHERE conversation_id = $1", [id])).rejects.toThrow(
      /append-only/,
    );
    expect(await store.listAudit({ conversationId: id })).toHaveLength(25);
  });

  it("notices that the newest audit entry was removed", async () => {
    const id = await newConversation("tail");
    await store.appendAudit({ conversationId: id, actor: "test", event: "last", data: {} }, at);
    await pool.query("ALTER TABLE audit_log DISABLE TRIGGER audit_log_no_update");
    const last = "(SELECT max(seq) FROM audit_log)";
    try {
      await pool.query(`CREATE TABLE audit_removed AS SELECT * FROM audit_log WHERE seq = ${last}`);
      await pool.query(`DELETE FROM audit_log WHERE seq = ${last}`);
      expect(await store.verifyAudit()).toMatchObject({ ok: false });
      await pool.query("INSERT INTO audit_log SELECT * FROM audit_removed");
      expect(await store.verifyAudit()).toMatchObject({ ok: true });
    } finally {
      await pool.query("INSERT INTO audit_log SELECT * FROM audit_removed ON CONFLICT DO NOTHING");
      await pool.query("DROP TABLE audit_removed");
      await pool.query("ALTER TABLE audit_log ENABLE TRIGGER audit_log_no_update");
    }
  });

  it("lists unfinished actions page by page, so none hides behind the first hundred", async () => {
    const id = await newConversation("unfinished");
    const ids = Array.from({ length: 150 }, (_, i) => `act_it${RUN}_u${String(i).padStart(3, "0")}`);
    for (const [i, action] of ids.entries())
      await store.recordAction({
        id: action,
        conversationId: id,
        turn: 1,
        agent: "billing",
        tool: "issue_refund",
        args: {},
        idempotencyKey: action,
        status: "executing",
        rules: [],
        reasons: [],
        createdAt: i < 120 ? at : "2026-12-01T13:00:00.000Z",
      });
    const seen: string[] = [];
    for (let page = await store.listUnfinishedActions(); page.length;) {
      expect(page.length).toBeLessThanOrEqual(100);
      seen.push(...page.map((a) => a.id));
      page = await store.listUnfinishedActions(page.at(-1));
    }
    expect(seen.filter((a) => ids.includes(a))).toEqual(ids);
    await pool.query("UPDATE actions SET status = 'denied' WHERE conversation_id = $1", [id]);
  });

  it("saves eval runs and reports stats", async () => {
    await pool.query("DELETE FROM eval_runs WHERE id LIKE 'eval_it%'");
    await store.saveEvalRun({
      id: `eval_it${RUN}`,
      createdAt: "2099-01-01T00:00:00.000Z",
      report: { gate: { passed: true } },
    });
    expect((await store.latestEvalRun())?.id).toBe(`eval_it${RUN}`);
    await pool.query("DELETE FROM eval_runs WHERE id LIKE 'eval_it%'");
    const stats = await store.stats();
    expect(stats.messages).toBeGreaterThan(0);
    expect(stats.approvals.pending ?? 0).toBeGreaterThanOrEqual(0);
    await store.ping();
  });
});

describe("Postgres pool", () => {
  it("survives an idle connection that the server closes, and bounds every statement", async () => {
    const own = createPool(DATABASE_URL, { max: 1 });
    try {
      const { rows } = await own.query<{ pid: number; statement: string; lock: string }>(
        "SELECT pg_backend_pid() AS pid, current_setting('statement_timeout') AS statement, current_setting('lock_timeout') AS lock",
      );
      expect(rows[0]).toMatchObject({ statement: "20s", lock: "10s" });
      await pool.query("SELECT pg_terminate_backend($1)", [rows[0]!.pid]);
      await expect.poll(() => own.totalCount, { timeout: 3_000 }).toBe(0);
      expect((await own.query<{ n: number }>("SELECT 1 AS n")).rows[0]!.n).toBe(1);
    } finally {
      await own.end();
    }
  });
});
