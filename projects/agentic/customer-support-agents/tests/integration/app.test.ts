// Integration tests for the full stack on Postgres and Redis: approvals, crash
// recovery and SSE.
//
// Author: Animesh Kumar Dubey

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type pg from "pg";
import { buildApp, type App } from "../../src/app.js";
import { buildServer } from "../../src/api/server.js";
import { nullSink } from "../../src/agents/events.js";
import { CrashForTest } from "../../src/agents/orchestrator.js";
import { SequentialIds } from "../../src/util/ids.js";
import { seedCommerce } from "../../src/commerce/postgres.js";
import { generateDataset } from "../../src/commerce/dataset.js";
import { BUSINESS_DATE } from "../helpers.js";
import { RUN, cleanRedis, integrationSettings, prepareDatabase } from "./env.js";

const settings = integrationSettings({ CONSOLE_API_KEYS: "it-key" });
let pool: pg.Pool;
let app: App;

beforeAll(async () => {
  pool = await prepareDatabase();
  app = await buildApp(settings, { ids: new SequentialIds(`a${RUN}_`), noKafka: true });
});
afterAll(async () => {
  await app?.close();
  await pool.end();
  await cleanRedis(settings.redisKeyPrefix);
});

describe("full stack on Postgres and Redis", () => {
  it("wires the Postgres stores, the Redis platform and the stand-in model", () => {
    expect(app.service.meta()).toMatchObject({
      store: "postgres",
      commerce: "postgres",
      help_center: "postgres",
      platform: "redis",
      stand_in: true,
    });
  });

  it("queues a refund above the cap for approval and executes it once after approval", async () => {
    const { service } = app;
    const conv = await service.createConversation();
    await service.chat(
      conv.id,
      "My TV return for order KE-1005 arrived at your warehouse last week. Please refund me.",
      nullSink,
    );
    const r = await service.chat(conv.id, "sofia.rossi@example.org 10003", nullSink);
    expect(r.outcome).toBe("awaiting_approval");
    const [approval] = (await service.listApprovals("pending", 50)).filter((a) => a.conversationId === conv.id);
    const decisions = await Promise.allSettled([
      service.decideApproval(approval!.id, "approve", "lead-1"),
      service.decideApproval(approval!.id, "approve", "lead-2"),
    ]);
    expect(decisions.filter((d) => d.status === "fulfilled")).toHaveLength(1);
    const refunds = await service.d.commerce.listRefunds("KE-1005");
    expect(refunds).toEqual([expect.objectContaining({ amountCents: 129_900, reason: "return" })]);
    const view = await service.view(conv.id, true);
    expect(view.conversation.status).toBe("resolved");
    expect(view.checkpoints).toBeGreaterThan(0);
    expect(await service.d.store.verifyAudit()).toMatchObject({ ok: true });
  });

  it.each([2, 5])("resumes from the Postgres checkpoint after a crash at step %i and refunds once", async (crashAt) => {
    await seedCommerce(pool, generateDataset({ businessDate: BUSINESS_DATE }));
    const { service } = app;
    const conv = await service.createConversation();
    await service.chat(
      conv.id,
      "I sent back the speaker from order KE-1014 and you received it. Where is my refund?",
      nullSink,
    );
    const { message } = await service.receiveMessage(conv.id, "ethan.davis@example.com 33101");
    await expect(
      service.handleMessage(conv.id, message.id, nullSink, { crashAfterCheckpoints: crashAt }),
    ).rejects.toBeInstanceOf(CrashForTest);
    const resumed = (await service.resumeInterrupted(nullSink)).find((t) => t.reply.includes("59.99"));
    expect(resumed?.outcome).toBe("resolved");
    expect(await service.d.commerce.listRefunds("KE-1014")).toHaveLength(1);
    const actions = await service.d.store.listActions({ conversationId: conv.id });
    expect(actions.filter((a) => a.status === "executed")).toHaveLength(1);
  });

  it("pays every approval that is given while the customer keeps writing", async () => {
    const { service } = app;
    for (let i = 0; i < 12; i++) {
      await seedCommerce(pool, generateDataset({ businessDate: BUSINESS_DATE }));
      const conv = await service.createConversation();
      await service.chat(
        conv.id,
        "My TV return for order KE-1005 arrived at your warehouse last week. Please refund me.",
        nullSink,
      );
      await service.chat(conv.id, "sofia.rossi@example.org 10003", nullSink);
      const [approval] = await service.d.store.listApprovals({ conversationId: conv.id });
      const [turn, decision] = await Promise.all([
        service.chat(conv.id, "What payment methods do you accept?", nullSink),
        service.decideApproval(approval!.id, "approve", "lead-1"),
      ]);
      expect(turn.reply).toMatch(/PayPal/);
      expect(decision.action?.status).toBe("executed");
      expect(await service.d.commerce.listRefunds("KE-1005")).toHaveLength(1);
      expect((await service.d.store.getConversation(conv.id))?.state.actionsExecuted).toBe(1);
    }
  });

  it("pays once when several conversations ask for the same refund at the same time", async () => {
    await seedCommerce(pool, generateDataset({ businessDate: BUSINESS_DATE }));
    const { service } = app;
    const replies = await Promise.all(
      [1, 2, 3, 4].map(async () => {
        const conv = await service.createConversation();
        await service.chat(conv.id, "I was charged twice for order KE-1008.", nullSink);
        return (await service.chat(conv.id, "lucas.martin@example.net 98101", nullSink)).reply;
      }),
    );
    expect(replies.filter((r) => /I have refunded the duplicate charge/.test(r))).toHaveLength(1);
    expect(await service.d.commerce.listRefunds("KE-1008")).toHaveLength(1);
  });

  it("finishes a refund whose record was lost, once, and an approval that was interrupted", async () => {
    await seedCommerce(pool, generateDataset({ businessDate: BUSINESS_DATE }));
    const { service } = app;
    const { store, commerce } = service.d;
    const conv = await service.createConversation();
    await service.chat(conv.id, "I sent back the speaker from order KE-1014. Where is my refund?", nullSink);
    const { message } = await service.receiveMessage(conv.id, "ethan.davis@example.com 33101");
    store.completeAction = async () => {
      throw new Error("killed");
    };
    await expect(service.handleMessage(conv.id, message.id, nullSink)).rejects.toThrow("killed");
    expect(await commerce.listRefunds("KE-1014")).toHaveLength(1);
    delete (store as Partial<typeof store>).completeAction;
    const resumed = await service.handleMessage(conv.id, message.id, nullSink);
    expect(resumed.reply).toMatch(/refunded 59.99 USD/);
    expect(await commerce.listRefunds("KE-1014")).toHaveLength(1);

    const tv = await service.createConversation();
    await service.chat(tv.id, "My TV return for order KE-1005 arrived at your warehouse. Please refund me.", nullSink);
    await service.chat(tv.id, "sofia.rossi@example.org 10003", nullSink);
    const [approval] = await store.listApprovals({ conversationId: tv.id });
    commerce.issueRefund = async () => {
      throw new Error("killed");
    };
    await expect(service.decideApproval(approval!.id, "approve", "lead-1")).rejects.toThrow("killed");
    delete (commerce as Partial<typeof commerce>).issueRefund;
    await service.maintain();
    expect(await commerce.listRefunds("KE-1005")).toHaveLength(1);
    expect((await store.getConversation(tv.id))?.status).toBe("resolved");
    expect(await store.listUnsettledApprovals()).toEqual([]);
    expect(await store.verifyAudit()).toMatchObject({ ok: true });
  });

  it("streams a turn over SSE and serves the console views from Postgres", async () => {
    const server = buildServer(app);
    const id = (await server.inject({ method: "POST", url: "/conversations", payload: {} })).json<{ id: string }>().id;
    const res = await server.inject({
      method: "POST",
      url: `/conversations/${id}/messages`,
      payload: { text: "My Pulse earbuds will not pair" },
      headers: { accept: "text/event-stream" },
    });
    const events = res.body
      .split("\n")
      .filter((line) => line.startsWith("data: "))
      .map((line) => JSON.parse(line.slice(6)) as { type: string; agent?: string });
    expect(events.filter((e) => e.type === "agent").map((e) => e.agent)).toEqual(["supervisor", "technical"]);
    expect(events.at(-1)?.type).toBe("done");
    const h = { "x-console-key": "it-key" };
    const view = (await server.inject({ url: `/conversations/${id}`, headers: h })).json<{
      trace: { type: string }[];
    }>();
    expect(view.trace.map((t) => t.type)).toEqual(expect.arrayContaining(["route", "tool.call", "reply"]));
    expect((await server.inject({ url: "/audit/verify", headers: h })).json()).toMatchObject({ ok: true });
    expect((await server.inject({ url: "/readyz" })).statusCode).toBe(200);
    await server.close();
  });
});
