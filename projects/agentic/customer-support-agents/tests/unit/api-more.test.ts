// Tests for the API paths the other API tests leave out: readiness failures, metrics gauges with and
// without store stats, the conversation list, the live event stream, a duplicate and a failed SSE
// turn, evaluation runs, and INGEST_MODE=kafka (202 replies and SSE fed by the workers' events).
//
// Author: Animesh Kumar Dubey

import { request } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { FastifyInstance } from "fastify";
import { buildServer, type ServerOptions } from "../../src/api/server.js";
import type { App } from "../../src/app.js";
import { makeRig, type TestRig } from "../helpers.js";

const KEY = "test-console-key";
const H = { "x-console-key": KEY };
let server: FastifyInstance | undefined;
afterEach(async () => {
  await server?.close();
  server = undefined;
});

async function start(
  env: Record<string, string> = {},
  opts: ServerOptions = {},
): Promise<{ s: FastifyInstance; rig: TestRig }> {
  const rig = await makeRig({ env: { CONSOLE_API_KEYS: KEY, ...env } });
  const app: App = { service: rig.service, settings: rig.settings, close: async () => undefined };
  server = buildServer(app, opts);
  return { s: server, rig };
}

async function newConversation(s: FastifyInstance): Promise<string> {
  return (await s.inject({ method: "POST", url: "/conversations", payload: { channel: "web" } })).json<{ id: string }>()
    .id;
}

const say = (s: FastifyInstance, id: string, text: string, headers: Record<string, string> = {}) =>
  s.inject({ method: "POST", url: `/conversations/${id}/messages`, payload: { text }, headers });

function events(body: string): { event: string; data: Record<string, unknown> }[] {
  return body
    .split("\n\n")
    .filter((b) => b.startsWith("event:"))
    .map((b) => {
      const [e, d] = b.split("\n");
      return { event: e!.slice(7), data: JSON.parse(d!.slice(6)) as Record<string, unknown> };
    });
}

describe("HTTP API, remaining paths", () => {
  it("reports not ready with the failing checks", async () => {
    const { s, rig } = await start();
    vi.spyOn(rig.store, "ping").mockRejectedValue(new Error("db down"));
    vi.spyOn(rig.platform, "ping").mockRejectedValue(new Error("redis down"));
    const res = await s.inject("/readyz");
    expect(res.statusCode).toBe(503);
    expect(res.json()).toEqual({ status: "not ready", checks: { store: "db down", platform: "redis down" } });
  });

  it("exports gauges from the store stats and still answers when they fail", async () => {
    const { s, rig } = await start();
    const id = await newConversation(s);
    await say(s, id, "My TV return for order KE-1005 arrived at your warehouse last week. Please refund me.");
    await say(s, id, "sofia.rossi@example.org 10003");
    const body = (await s.inject("/metrics")).body;
    expect(body).toMatch(/support_conversations\{status="\w+"\} 1/);
    expect(body).toMatch(/support_approvals\{status="pending"\} 1/);
    expect(body).toContain("support_turns_total");
    vi.spyOn(rig.store, "stats").mockRejectedValue(new Error("db down"));
    const degraded = await s.inject("/metrics");
    expect(degraded.statusCode).toBe(200);
    expect(degraded.body).not.toContain("support_conversations{");
  });

  it("lists conversations for the console", async () => {
    const { s } = await start();
    const id = await newConversation(s);
    await say(s, id, "What payment methods do you accept?");
    const list = (await s.inject({ url: "/conversations?limit=10", headers: H })).json<{
      conversations: { id: string }[];
    }>();
    expect(list.conversations.map((c) => c.id)).toContain(id);
    expect((await s.inject({ url: "/approvals?status=everything", headers: H })).json()).toEqual({ approvals: [] });
  });

  it("replays a duplicate message over SSE and reports a failed turn as an error event", async () => {
    const { s, rig } = await start();
    const id = await newConversation(s);
    const sse = { accept: "text/event-stream", "idempotency-key": "same" };
    await say(s, id, "What payment methods do you accept?", sse);
    const again = events((await say(s, id, "What payment methods do you accept?", sse)).body);
    expect(again.map((e) => e.event)).toEqual(expect.arrayContaining(["reply", "done"]));
    expect(again.find((e) => e.event === "reply")?.data.text).toMatch(/PayPal/);

    vi.spyOn(rig.service, "handleMessage").mockRejectedValue(new Error("model exploded"));
    const failed = events((await say(s, id, "And gift cards?", { accept: "text/event-stream" })).body);
    expect(failed.at(-1)).toEqual({
      event: "error",
      data: { type: "error", message: "the turn failed; please try again" },
    });
  });

  it("runs an evaluation from the console and serves the latest run", async () => {
    const { s } = await start();
    const none = await s.inject({ url: "/eval/runs/latest", headers: H });
    expect(none.statusCode).toBe(404);
    expect(none.json<{ error: string }>().error).toMatch(/no evaluation run yet/);
    const created = await s.inject({ method: "POST", url: "/eval/runs", headers: H });
    expect(created.statusCode).toBe(201);
    const run = created.json<{ id: string; report: { gate: { passed: boolean } } }>();
    expect(run.report.gate.passed).toBe(true);
    expect((await s.inject({ url: "/eval/runs/latest", headers: H })).json<{ id: string }>().id).toBe(run.id);
  }, 60_000);

  it("streams a conversation's live events until the client leaves", async () => {
    const { s, rig } = await start();
    const id = await newConversation(s);
    expect((await s.inject(`/conversations/conv_missing/events`)).statusCode).toBe(404);
    await s.listen({ port: 0, host: "127.0.0.1" });
    const { port } = s.server.address() as AddressInfo;
    const received = await new Promise<string>((resolve, reject) => {
      const req = request({ host: "127.0.0.1", port, path: `/conversations/${id}/events` }, (res) => {
        expect(res.headers["content-type"]).toMatch(/text\/event-stream/);
        let text = "";
        res.on("data", (chunk: Buffer) => {
          text += chunk.toString();
          if (text.includes("event: typing")) {
            req.destroy();
            resolve(text);
          }
        });
      });
      req.on("error", (e) => (e.message.includes("socket hang up") ? undefined : reject(e)));
      req.end();
      // publish once the stream is open
      setTimeout(() => void rig.platform.publish(id, { type: "typing", agent: "orders" }), 100);
    });
    expect(events(received)[0]).toEqual({ event: "typing", data: { type: "typing", agent: "orders" } });
  });
});

describe("INGEST_MODE=kafka", () => {
  const env = { INGEST_MODE: "kafka", KAFKA_BOOTSTRAP_SERVERS: "broker.test:9092" };

  it("publishes the message for the workers and answers 202", async () => {
    const { s, rig } = await start(env);
    const id = await newConversation(s);
    const res = await say(s, id, "Where is my order KE-1001?", { "idempotency-key": "k1" });
    expect(res.statusCode).toBe(202);
    expect(res.json()).toMatchObject({ turn: 1, duplicate: false, mode: "kafka" });
    const again = await say(s, id, "Where is my order KE-1001?", { "idempotency-key": "k1" });
    expect(again.json()).toMatchObject({ duplicate: true });
    expect(rig.bus.published).toHaveLength(1); // the duplicate is not published again
    const event = rig.bus.published[0]!;
    expect(event.topic).toBe("support.message.received");
    expect(event.value).toMatchObject({ event_type: "support.message.received", conversation_id: id, channel: "web" });
  });

  it("streams the events a worker publishes until the turn is done", async () => {
    const { s, rig } = await start(env);
    const id = await newConversation(s);
    const pending = say(s, id, "Where is my order KE-1001?", { accept: "text/event-stream" });
    setTimeout(() => {
      void rig.platform.publish(id, { type: "reply", agent: "orders", text: "On its way.", status: "resolved" });
      void rig.platform.publish(id, { type: "done", status: "open", turn: 1 });
      void rig.platform.publish(id, { type: "reply", agent: "orders", text: "late", status: "resolved" });
    }, 100);
    const got = events((await pending).body);
    expect(got.map((e) => e.event)).toEqual(["typing", "reply", "done"]);
  });

  it("tells the client when no worker answered in time", async () => {
    const { s } = await start(env, { kafkaReplyTimeoutMs: 50 });
    const id = await newConversation(s);
    const got = events((await say(s, id, "Where is my order KE-1001?", { accept: "text/event-stream" })).body);
    expect(got.at(-1)?.event).toBe("error");
    expect(got.at(-1)?.data.message).toMatch(/no reply yet/);
  });
});
