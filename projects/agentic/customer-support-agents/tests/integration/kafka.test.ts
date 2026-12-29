// Integration tests for Kafka ingest, the worker, published events and dead-
// letter handling.
//
// Author: Animesh Kumar Dubey

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type pg from "pg";
import { Kafka, logLevel, type Admin, type Consumer, type KafkaMessage } from "kafkajs";
import { buildApp, type App } from "../../src/app.js";
import { buildServer } from "../../src/api/server.js";
import { ensureTopics, kafkaConfig } from "../../src/events/kafka.js";
import { startWorker, type RunningWorker } from "../../src/events/worker.js";
import { StandInModel } from "../../src/llm/standin.js";
import { SequentialIds } from "../../src/util/ids.js";
import { RUN, cleanRedis, integrationSettings, prepareDatabase } from "./env.js";

const settings = integrationSettings({ INGEST_MODE: "kafka", CONSOLE_API_KEYS: "it-key" });
const prefix = settings.kafka.topicPrefix;
const kafka = new Kafka({ ...kafkaConfig(settings.kafka), clientId: `it-${RUN}`, logLevel: logLevel.NOTHING });
let pool: pg.Pool;
let admin: Admin;
let app: App;
let worker: RunningWorker;
const consumers: Consumer[] = [];

/** Reads every record of a topic from the beginning with a fresh group until `count` arrive. */
async function readTopic(topic: string, count: number, timeoutMs = 20_000): Promise<KafkaMessage[]> {
  const consumer = kafka.consumer({ groupId: `it-${RUN}-reader-${topic}-${consumers.length}` });
  consumers.push(consumer);
  const got: KafkaMessage[] = [];
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  await consumer.run({ eachMessage: async ({ message }) => void got.push(message) });
  const deadline = Date.now() + timeoutMs;
  while (got.length < count && Date.now() < deadline) await new Promise((r) => setTimeout(r, 200));
  await consumer.stop();
  return got;
}

async function committed(topic: string, group: string): Promise<number> {
  const [offsets] = await admin.fetchOffsets({ groupId: group, topics: [topic] });
  return offsets!.partitions.reduce((n, p) => n + Math.max(0, Number(p.offset)), 0);
}

beforeAll(async () => {
  pool = await prepareDatabase();
  admin = kafka.admin();
  await admin.connect();
  app = await buildApp(settings, { ids: new SequentialIds(`k${RUN}_`) });
  worker = await startWorker(app, { group: settings.kafka.group });
});
afterAll(async () => {
  await worker?.stop();
  for (const c of consumers) await c.disconnect().catch(() => undefined);
  await app?.close();
  const ours = (await admin.listTopics()).filter((t) => t.startsWith(prefix));
  if (ours.length) await admin.deleteTopics({ topics: ours }).catch(() => undefined);
  await admin.disconnect();
  await pool.end();
  await cleanRedis(settings.redisKeyPrefix);
});

describe("Kafka ingest, worker and events", () => {
  it("creates the topics explicitly, with the dead-letter topic", async () => {
    expect(await ensureTopics(settings.kafka)).toEqual([]);
    const meta = await admin.fetchTopicMetadata({
      topics: [`${prefix}message.received`, `${prefix}message.received.dlt`],
    });
    const partitions = Object.fromEntries(meta.topics.map((t) => [t.name, t.partitions.length]));
    expect(partitions).toEqual({ [`${prefix}message.received`]: 3, [`${prefix}message.received.dlt`]: 1 });
  });

  it("processes messages through the worker in order per conversation and commits after the database write", async () => {
    const server = buildServer(app);
    const h = { "x-console-key": "it-key" };
    const convs: string[] = [];
    for (let i = 0; i < 3; i++)
      convs.push(
        (await server.inject({ method: "POST", url: "/conversations", payload: {} })).json<{ id: string }>().id,
      );
    for (const id of convs) {
      for (const text of ["What payment methods do you accept?", "How long do refunds take?"]) {
        const res = await server.inject({ method: "POST", url: `/conversations/${id}/messages`, payload: { text } });
        expect(res.statusCode).toBe(202);
      }
    }
    await expect
      .poll(
        async () =>
          (await Promise.all(convs.map((id) => app.service.d.store.listMessages(id))))
            .flat()
            .filter((m) => m.role === "agent").length,
        { timeout: 30_000, interval: 250 },
      )
      .toBe(6);
    for (const id of convs) {
      const view = (await server.inject({ url: `/conversations/${id}`, headers: h })).json<{
        messages: { role: string; turn: number }[];
      }>();
      // Both customer messages are stored before the worker answers; the answers come in turn order.
      expect(view.messages.filter((m) => m.role === "customer").map((m) => m.turn)).toEqual([1, 2]);
      expect(view.messages.filter((m) => m.role === "agent").map((m) => m.turn)).toEqual([1, 2]);
    }
    await expect.poll(() => committed(`${prefix}message.received`, settings.kafka.group), { timeout: 10_000 }).toBe(6);
    await server.close();
  });

  it("publishes action.executed and conversation.resolved with schema headers", async () => {
    const conv = await app.service.createConversation();
    await app.service.chat(conv.id, "I was charged twice for order KE-1008", { emit: () => undefined });
    const r = await app.service.chat(conv.id, "lucas.martin@example.net 98101", { emit: () => undefined });
    expect(r.outcome).toBe("resolved");
    const actions = await readTopic(`${prefix}action.executed`, 1);
    const mine = actions.find((m) => m.key?.toString() === conv.id)!;
    expect(JSON.parse(mine.value!.toString())).toMatchObject({ tool: "issue_refund", conversation_id: conv.id });
    expect(mine.headers?.["event-type"]?.toString()).toBe("support.action.executed");
    const resolved = await readTopic(`${prefix}conversation.resolved`, 1);
    expect(resolved.some((m) => m.key?.toString() === conv.id)).toBe(true);
  });

  it("keeps a slow turn on its worker, answers it once and goes on consuming", async () => {
    // A model that needs longer for one call than the group's session timeout.
    const slow = new StandInModel();
    const complete = slow.complete.bind(slow);
    let calls = 0;
    slow.complete = async (req) => {
      calls += 1;
      if (calls === 1) await new Promise((r) => setTimeout(r, 9_000));
      return complete(req);
    };
    const k = {
      ...settings.kafka,
      topicPrefix: `${prefix}slow.`,
      group: `${settings.kafka.group}-slow`,
      partitions: 1,
    };
    const slowSettings = { ...settings, kafka: k };
    const one = await buildApp(slowSettings, { ids: new SequentialIds(`s${RUN}_`), model: slow });
    const two = await buildApp(slowSettings, { ids: new SequentialIds(`t${RUN}_`), model: slow });
    const crashed: string[] = [];
    const start = (a: App) => startWorker(a, { sessionTimeoutMs: 6_000, onFatal: (e) => crashed.push(e.message) });
    const workers = [await start(one), await start(two)];
    try {
      const server = buildServer(one);
      const post = async (text: string) => {
        const { id } = (await server.inject({ method: "POST", url: "/conversations", payload: {} })).json<{
          id: string;
        }>();
        await server.inject({ method: "POST", url: `/conversations/${id}/messages`, payload: { text } });
        return id;
      };
      const ids = [await post("What payment methods do you accept?")];
      for (let i = 0; i < 4; i++) ids.push(await post("How long do refunds take?"));
      const answers = async () =>
        (await Promise.all(ids.map((id) => one.service.d.store.listMessages(id))))
          .flat()
          .filter((m) => m.role === "agent").length;
      await expect.poll(answers, { timeout: 40_000, interval: 250 }).toBe(5);
      expect(crashed).toEqual([]);
      // Counted a moment after the answer is stored.
      await expect.poll(() => workers.reduce((n, w) => n + w.stats.processed, 0), { timeout: 5_000 }).toBe(5);
      const trace = await one.service.d.store.listTrace(ids[0]!);
      expect(trace.filter((t) => t.type === "turn.started" || t.type === "turn.resumed")).toHaveLength(1);
      await server.close();
    } finally {
      for (const w of workers) await w.stop();
      await one.close();
      await two.close();
    }
  }, 90_000);

  it("sends poison records and records for missing messages to the dead-letter topic and moves on", async () => {
    const producer = kafka.producer();
    await producer.connect();
    const topic = `${prefix}message.received`;
    const before = await committed(topic, settings.kafka.group);
    await producer.send({ topic, messages: [{ key: "conv_poison", value: "{not json" }] });
    await producer.send({
      topic,
      messages: [
        {
          key: "conv_missing",
          value: JSON.stringify({
            event_type: "support.message.received",
            schema_version: 1,
            event_id: "evt_x",
            conversation_id: "conv_missing",
            message_id: "msg_missing",
            turn: 1,
            channel: "web",
            received_at: "2026-12-01T12:00:00.000Z",
          }),
        },
      ],
    });
    await producer.disconnect();
    const dead = await readTopic(`${topic}.dlt`, 2);
    expect(dead.map((m) => m.headers?.["dlt-poison"]?.toString())).toEqual(["true", "true"]);
    expect(dead[0]!.headers?.["dlt-reason"]?.toString()).toBe("not JSON");
    expect(dead[0]!.headers?.["dlt-source-topic"]?.toString()).toBe(topic);
    await expect.poll(() => committed(topic, settings.kafka.group), { timeout: 10_000 }).toBe(before + 2);
    expect(worker.stats.deadLettered).toBe(2);
  });
});
