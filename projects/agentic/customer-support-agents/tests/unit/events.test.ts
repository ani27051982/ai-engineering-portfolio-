// Tests for event schemas, Kafka topics and config, and the worker's retry and
// dead-letter handling.
//
// Author: Animesh Kumar Dubey

import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import { EVENT_SCHEMAS, allTopics, topicName } from "../../src/events/schemas.js";
import { MemoryBus, prepare } from "../../src/events/bus.js";
import { backoffMs, decodeRecord, processRecord } from "../../src/events/worker.js";
import { kafkaConfig } from "../../src/events/kafka.js";
import { loadKafkaSettings } from "../../src/config.js";
import { makeRig } from "../helpers.js";

const received = (over: Record<string, unknown> = {}) => ({
  event_type: "support.message.received",
  schema_version: 1,
  event_id: "evt_1",
  conversation_id: "conv_000001",
  message_id: "msg_000002",
  turn: 1,
  channel: "web",
  received_at: "2026-12-01T12:00:00.000Z",
  ...over,
});
const fast = { maxAttempts: 3, retryBackoffMs: 1, retryBackoffMaxMs: 4 };

describe("event schemas and topics", () => {
  it("names the topics with the prefix and adds a dead-letter topic", () => {
    expect(topicName("support.", "message.received")).toBe("support.message.received");
    expect(allTopics("support.", 3)).toEqual([
      { topic: "support.message.received", numPartitions: 3 },
      { topic: "support.message.received.dlt", numPartitions: 1 },
      { topic: "support.action.executed", numPartitions: 3 },
      { topic: "support.conversation.resolved", numPartitions: 3 },
    ]);
  });
  it("validates before publishing and sets headers", async () => {
    const e = prepare("support.", "message.received", "conv_1", received(), "conv_1");
    expect(e.headers).toMatchObject({
      "event-type": "support.message.received",
      "schema-version": "1",
      "correlation-id": "conv_1",
    });
    const bus = new MemoryBus();
    await expect(bus.publish("message.received", "k", received({ turn: 0 }))).rejects.toThrow();
    await expect(bus.publish("action.executed", "k", { event_type: "support.action.executed" })).rejects.toThrow();
    expect(bus.published).toHaveLength(0);
  });
  it("keeps the committed JSON Schemas in step with the zod schemas", () => {
    for (const [name, schema] of Object.entries(EVENT_SCHEMAS)) {
      const file = JSON.parse(
        readFileSync(join(import.meta.dirname, "..", "..", "schemas", `support.${name}.v1.json`), "utf8"),
      ) as Record<string, unknown>;
      const generated = z.toJSONSchema(schema, { io: "output" }) as Record<string, unknown>;
      expect(file.properties).toEqual(generated.properties);
      expect(file.required).toEqual(generated.required);
      expect(file.additionalProperties).toBe(false);
    }
  });
  it("builds the kafkajs config with TLS and SASL", () => {
    const k = loadKafkaSettings({
      KAFKA_BOOTSTRAP_SERVERS: "ns.servicebus.windows.net:9093",
      KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
      KAFKA_SASL_USERNAME: "$ConnectionString",
      KAFKA_SASL_PASSWORD: "secret",
    });
    expect(kafkaConfig(k)).toMatchObject({
      brokers: ["ns.servicebus.windows.net:9093"],
      ssl: true,
      sasl: { mechanism: "plain", username: "$ConnectionString" },
    });
  });
});

describe("worker record handling", () => {
  it("dead-letters records that are not JSON or break the schema, without retries", async () => {
    expect(decodeRecord(Buffer.from("{nope"))).toEqual({ ok: false, reason: "not JSON" });
    expect(decodeRecord(JSON.stringify(received({ extra: true }))).ok).toBe(false);
    const { service } = await makeRig();
    const dead: string[] = [];
    const out = await processRecord(service, "{nope", fast, async (reason) => void dead.push(reason));
    expect(out).toMatchObject({ kind: "dead_letter", poison: true, attempts: 0 });
    expect(dead).toEqual(["not JSON"]);
  });
  it("runs the turn for a valid record, and a redelivery changes nothing", async () => {
    const { service, store } = await makeRig();
    const conv = await service.createConversation();
    const { message } = await service.receiveMessage(conv.id, "What payment methods do you accept?");
    const record = JSON.stringify(received({ conversation_id: conv.id, message_id: message.id }));
    const dead: string[] = [];
    expect(await processRecord(service, record, fast, async (r) => void dead.push(r))).toEqual({
      kind: "processed",
      attempts: 1,
    });
    expect(await processRecord(service, record, fast, async (r) => void dead.push(r))).toEqual({
      kind: "processed",
      attempts: 1,
    });
    expect((await store.listMessages(conv.id)).filter((m) => m.role === "agent")).toHaveLength(1);
    expect(dead).toEqual([]);
  });
  it("retries a failing turn with backoff, then dead-letters it", async () => {
    const { service } = await makeRig();
    const conv = await service.createConversation();
    const { message } = await service.receiveMessage(conv.id, "hello");
    service.handleMessage = async () => {
      throw new Error("database is down");
    };
    const waits: number[] = [];
    const dead: { reason: string; poison: boolean }[] = [];
    const out = await processRecord(
      service,
      JSON.stringify(received({ conversation_id: conv.id, message_id: message.id })),
      fast,
      async (reason, _a, poison) => void dead.push({ reason, poison }),
      async (ms) => void waits.push(ms),
    );
    expect(out).toMatchObject({ kind: "dead_letter", attempts: 3, poison: false });
    expect(waits).toEqual([1, 2]);
    expect(dead).toEqual([{ reason: "database is down", poison: false }]);
  });
  it("dead-letters a record whose message does not exist", async () => {
    const { service } = await makeRig();
    const out = await processRecord(service, JSON.stringify(received()), fast, async () => undefined);
    expect(out).toMatchObject({ kind: "dead_letter", poison: true });
  });
  it("caps the backoff", () => {
    expect([1, 2, 3, 4, 5, 6].map((a) => backoffMs(a, { retryBackoffMs: 200, retryBackoffMaxMs: 5_000 }))).toEqual([
      200, 400, 800, 1_600, 3_200, 5_000,
    ]);
  });
});
