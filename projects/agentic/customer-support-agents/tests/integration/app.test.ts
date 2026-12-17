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
