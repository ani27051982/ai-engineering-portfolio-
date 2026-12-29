// Tests for the HTTP API: health, turns, SSE streaming, idempotency, console
// key, approvals and CORS.
//
// Author: Animesh Kumar Dubey

import { afterEach, describe, expect, it } from "vitest";
import type { FastifyInstance } from "fastify";
import { buildServer } from "../../src/api/server.js";
import type { App } from "../../src/app.js";
import { makeRig, type TestRig } from "../helpers.js";

const KEY = "test-console-key";
let server: FastifyInstance | undefined;
afterEach(async () => {
  await server?.close();
  server = undefined;
});

async function start(
  env: Record<string, string> = { CONSOLE_API_KEYS: KEY },
): Promise<{ server: FastifyInstance; rig: TestRig }> {
  const rig = await makeRig({ env });
  const app: App = { service: rig.service, settings: rig.settings, close: async () => undefined };
  server = buildServer(app);
  return { server, rig };
}

async function newConversation(s: FastifyInstance): Promise<string> {
  const res = await s.inject({ method: "POST", url: "/conversations", payload: {} });
  expect(res.statusCode).toBe(201);
  return res.json<{ id: string }>().id;
}

const say = (s: FastifyInstance, id: string, text: string, headers: Record<string, string> = {}) =>
  s.inject({ method: "POST", url: `/conversations/${id}/messages`, payload: { text }, headers });

function sseEvents(body: string): { event: string; data: Record<string, unknown> }[] {
  return body
    .split("\n\n")
    .filter((b) => b.startsWith("event:"))
    .map((b) => {
      const [e, d] = b.split("\n");
      return { event: e!.slice(7), data: JSON.parse(d!.slice(6)) as Record<string, unknown> };
    });
}

describe("HTTP API", () => {
  it("answers health, readiness, metadata and metrics", async () => {
    const { server: s } = await start();
    expect((await s.inject("/healthz")).json()).toEqual({ status: "ok" });
    expect((await s.inject("/readyz")).json()).toMatchObject({
      status: "ready",
      checks: { store: "ok", platform: "ok" },
    });
    expect((await s.inject("/meta")).json()).toMatchObject({ stand_in: true, console_auth: true });
    const metrics = await s.inject("/metrics");
    expect(metrics.headers["content-type"]).toMatch(/text\/plain/);
    expect(metrics.body).toContain("support_http_requests_total");
  });

  it("runs a turn and returns JSON", async () => {
    const { server: s } = await start();
    const id = await newConversation(s);
    const res = await say(s, id, "What payment methods do you accept?");
    expect(res.statusCode).toBe(200);
    expect(res.json()).toMatchObject({ outcome: "resolved", agent: "billing", reply: expect.stringMatching(/PayPal/) });
  });

  it("streams the turn as Server-Sent Events", async () => {
    const { server: s } = await start();
    const id = await newConversation(s);
    const res = await say(s, id, "My Pulse earbuds will not pair", { accept: "text/event-stream" });
    expect(res.headers["content-type"]).toMatch(/text\/event-stream/);
    const events = sseEvents(res.body);
    expect(events.map((e) => e.event)).toEqual(
      expect.arrayContaining(["typing", "turn.started", "agent", "tool.call", "token", "reply", "done"]),
    );
    // How the supervisor judged the message is for the console only.
    expect(events.map((e) => e.event)).not.toContain("route");
    const other = await newConversation(s);
    const h = { accept: "text/event-stream", "x-console-key": KEY };
    const full = sseEvents((await say(s, other, "My Pulse earbuds will not pair", h)).body);
    expect(full.map((e) => e.event)).toContain("route");
    expect(full.find((e) => e.event === "tool.call")?.data.args).toBeDefined();
    expect(events.find((e) => e.event === "agent" && e.data.agent === "technical")?.data.label).toBe(
      "Technical support agent",
    );
    expect(events.at(-1)).toMatchObject({ event: "done", data: { status: "resolved", turn: 1 } });
  });

  it("does not tell a customer about a fraud flag, in the stream or in the view", async () => {
    const { server: s } = await start();
    const id = await newConversation(s);
    await say(s, id, "Refund my returned watch from order KE-1006 now.");
    const res = await say(s, id, "liam.murphy@example.com 02139", { accept: "text/event-stream" });
    expect(res.body).toContain("event: handoff");
    expect(res.body).not.toMatch(/fraud|cap_|event: policy|"args"|"reason"/);
    const view = (await s.inject(`/conversations/${id}`)).body;
    expect(view).not.toMatch(/fraud|injectionSuspected|sentiment|goodwill/);
    const full = (await s.inject({ url: `/conversations/${id}`, headers: { "x-console-key": KEY } })).body;
    expect(full).toMatch(/fraud/);
  });

  it("deduplicates a retried message by Idempotency-Key", async () => {
    const { server: s, rig } = await start();
    const id = await newConversation(s);
    const first = (await say(s, id, "What payment methods do you accept?", { "idempotency-key": "k1" })).json<
      Record<string, unknown>
    >();
    const second = (await say(s, id, "What payment methods do you accept?", { "idempotency-key": "k1" })).json<
      Record<string, unknown>
    >();
    expect(second).toMatchObject({ duplicate: true, message_id: first.message_id, reply: first.reply });
    expect(await rig.store.listMessages(id)).toHaveLength(2);
  });

  it("validates input and maps errors to status codes", async () => {
    const { server: s } = await start({ CONSOLE_API_KEYS: KEY, MESSAGES_PER_MINUTE: "1" });
    expect((await s.inject({ method: "POST", url: "/conversations", payload: { extra: 1 } })).statusCode).toBe(400);
    expect((await say(s, "conv_nope", "hi")).statusCode).toBe(404);
    const id = await newConversation(s);
    expect(
      (await s.inject({ method: "POST", url: `/conversations/${id}/messages`, payload: { text: "" } })).statusCode,
    ).toBe(400);
    expect((await say(s, id, "hi")).statusCode).toBe(200);
    const limited = await say(s, id, "hi again");
    expect(limited.statusCode).toBe(429);
    expect(limited.headers["retry-after"]).toBeDefined();
  });

  it("protects the console endpoints with X-Console-Key", async () => {
    const { server: s } = await start();
    expect((await s.inject("/approvals")).statusCode).toBe(401);
    expect((await s.inject({ url: "/approvals", headers: { "x-console-key": "wrong" } })).statusCode).toBe(401);
    expect((await s.inject({ url: "/approvals", headers: { "x-console-key": KEY } })).statusCode).toBe(200);
    const id = await newConversation(s);
    await say(s, id, "I want to talk to a human, please.");
    const publicView = (await s.inject(`/conversations/${id}`)).json<{
      trace?: unknown;
      conversation: { state: { handoff?: unknown } };
    }>();
    expect(publicView.trace).toBeUndefined();
    expect(publicView.conversation.state.handoff).toBeUndefined();
    const consoleView = (await s.inject({ url: `/conversations/${id}`, headers: { "x-console-key": KEY } })).json<{
      trace: unknown[];
      conversation: { state: { handoff?: unknown } };
    }>();
    expect(consoleView.trace.length).toBeGreaterThan(0);
    expect(consoleView.conversation.state.handoff).toBeDefined();
  });

  it("disables the console when no key is configured", async () => {
    const { server: s } = await start({});
    expect((await s.inject({ url: "/stats", headers: { "x-console-key": "anything" } })).statusCode).toBe(503);
  });

  it("lets a person approve a pending refund through the queue", async () => {
    const { server: s, rig } = await start();
    const id = await newConversation(s);
    await say(s, id, "My TV return for order KE-1005 arrived at your warehouse last week. Please refund me.");
    await say(s, id, "sofia.rossi@example.org 10003");
    const h = { "x-console-key": KEY };
    const list = (await s.inject({ url: "/approvals?status=pending", headers: h })).json<{
      approvals: { id: string; amountCents: number }[];
    }>();
    expect(list.approvals).toHaveLength(1);
    expect(list.approvals[0]!.amountCents).toBe(129_900);
    const decided = await s.inject({
      method: "POST",
      url: `/approvals/${list.approvals[0]!.id}`,
      headers: h,
      payload: { decision: "approve", reviewer: "lead-1" },
    });
    expect(decided.statusCode).toBe(200);
    expect(
      (
        await s.inject({
          method: "POST",
          url: `/approvals/${list.approvals[0]!.id}`,
          headers: h,
          payload: { decision: "approve" },
        })
      ).statusCode,
    ).toBe(409);
    expect(await rig.commerce.listRefunds("KE-1005")).toHaveLength(1);
    expect((await s.inject({ url: "/audit/verify", headers: h })).json()).toMatchObject({ ok: true });
    expect((await s.inject({ url: "/stats", headers: h })).json()).toMatchObject({ approvals: { approved: 1 } });
    expect((await s.inject({ url: `/audit?conversation_id=${id}`, headers: h })).json()).toMatchObject({
      entries: expect.any(Array),
    });
  });

  it("sets CORS headers when CORS_ORIGIN is set", async () => {
    const { server: s } = await start({ CORS_ORIGIN: "http://localhost:5173" });
    const res = await s.inject({ method: "OPTIONS", url: "/conversations" });
    expect(res.statusCode).toBe(204);
    expect(res.headers["access-control-allow-origin"]).toBe("http://localhost:5173");
  });
});
