// Tests for the broker: delivery, visibility timeout, backoff, dead letters,
// replay and duplicates.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from "vitest";
import { DEFAULT_BROKER } from "../src/config.js";
import { ManualClock } from "../src/db.js";
import { Broker, seededRandom, type Message } from "../src/messaging/broker.js";
import { SqliteStore } from "../src/store/sqlite.js";

function setup(settings = {}, faults = {}) {
  const clock = new ManualClock();
  const broker = new Broker(SqliteStore.open(":memory:"), clock, { ...DEFAULT_BROKER, ...settings }, faults);
  return { clock, broker };
}

const msg = (id = "m-1"): Message => ({ messageId: id, topic: "t", type: "Ping", payload: { n: 1 }, headers: { orderId: "o-1" } });

describe("broker", () => {
  it("delivers a published message once it is received and removes it on ack", async () => {
    const { broker } = setup();
    await broker.publish(msg());
    const d = (await broker.receive("t"))!;
    expect(d).toMatchObject({ messageId: "m-1", type: "Ping", payload: { n: 1 }, attempts: 1 });
    expect(await broker.receive("t")).toBeNull(); // leased
    await broker.ack(d);
    expect(await broker.depth()).toBe(0);
  });

  it("redelivers an unacked message after the visibility timeout, not before", async () => {
    const { broker, clock } = setup({ visibilityTimeoutMs: 1000 });
    await broker.publish(msg());
    await broker.receive("t");
    clock.advance(999);
    expect(await broker.receive("t")).toBeNull();
    clock.advance(1);
    const again = (await broker.receive("t"))!;
    expect(again.messageId).toBe("m-1");
    expect(again.attempts).toBe(2);
  });

  it("uses exponential backoff with jitter between half and the full delay, capped", async () => {
    const { broker } = setup({ backoffBaseMs: 100, backoffMaxMs: 1000 }, { random: seededRandom(7) });
    for (let attempt = 1; attempt <= 6; attempt++) {
      const full = Math.min(1000, 100 * 2 ** (attempt - 1));
      for (let i = 0; i < 20; i++) {
        const delay = broker.backoffMs(attempt);
        expect(delay).toBeGreaterThanOrEqual(full / 2);
        expect(delay).toBeLessThanOrEqual(full);
      }
    }
  });

  it("schedules a nacked message for retry after its backoff", async () => {
    const { broker, clock } = setup({ backoffBaseMs: 100 }, { random: () => 0 });
    await broker.publish(msg());
    const d = (await broker.receive("t"))!;
    expect(await broker.nack(d, "boom")).toBe("retry");
    expect(await broker.receive("t")).toBeNull();
    clock.advance(50); // attempt 1: delay 100, equal jitter with random 0 gives 50
    expect((await broker.receive("t"))?.attempts).toBe(2);
  });

  it("moves a message to dead letters after max attempts and runs the dead-letter hook in the same transaction", async () => {
    const { broker, clock } = setup({ maxAttempts: 3 });
    broker.onDeadLetter((delivery, error) => ({
      messageId: `dl-${delivery.messageId}`,
      topic: "saga",
      type: "StepDeadLettered",
      payload: { error },
      headers: {},
    }));
    await broker.publish(msg());
    for (let i = 1; i <= 3; i++) {
      const d = (await broker.receive("t"))!;
      expect(d.attempts).toBe(i);
      expect(await broker.nack(d, `failure ${i}`)).toBe(i < 3 ? "retry" : "dead");
      clock.advance(60_000);
    }
    expect(await broker.depth("t")).toBe(0);
    const [letter] = await broker.deadLetters();
    expect(letter).toMatchObject({ messageId: "m-1", attempts: 3, lastError: "failure 3", replayedAt: null });
    expect((await broker.receive("saga"))?.type).toBe("StepDeadLettered");
  });

  it("replays a dead letter once with a fresh attempt count", async () => {
    const { broker } = setup({ maxAttempts: 1 });
    await broker.publish(msg());
    await broker.nack((await broker.receive("t"))!, "boom");
    const id = (await broker.deadLetters())[0]!.id;
    expect(await broker.replayDeadLetter(id)).toBe(true);
    expect(await broker.replayDeadLetter(id)).toBe(false);
    expect(await broker.receive("t")).toMatchObject({ messageId: "m-1", attempts: 1 });
  });

  it("duplicate injection enqueues the same message id twice", async () => {
    const { broker } = setup({}, { duplicateRate: 1 });
    await broker.publish(msg());
    const a = (await broker.receive("t"))!;
    const b = (await broker.receive("t"))!;
    expect(a.messageId).toBe(b.messageId);
    expect(a.deliveryId).not.toBe(b.deliveryId);
  });
});
