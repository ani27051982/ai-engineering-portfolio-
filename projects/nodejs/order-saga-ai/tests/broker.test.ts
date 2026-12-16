import { describe, expect, it } from "vitest";
import { DEFAULT_BROKER } from "../src/config.js";
import { ManualClock, openDb } from "../src/db.js";
import { Broker, seededRandom, type Message } from "../src/messaging/broker.js";

function setup(settings = {}, faults = {}) {
  const clock = new ManualClock();
  const broker = new Broker(openDb(":memory:"), clock, { ...DEFAULT_BROKER, ...settings }, faults);
  return { clock, broker };
}

const msg = (id = "m-1"): Message => ({ messageId: id, topic: "t", type: "Ping", payload: { n: 1 }, headers: { orderId: "o-1" } });

describe("broker", () => {
  it("delivers a published message once it is received and removes it on ack", () => {
    const { broker } = setup();
    broker.publish(msg());
    const d = broker.receive("t")!;
    expect(d).toMatchObject({ messageId: "m-1", type: "Ping", payload: { n: 1 }, attempts: 1 });
    expect(broker.receive("t")).toBeNull(); // leased
    broker.ack(d);
    expect(broker.depth()).toBe(0);
  });

  it("redelivers an unacked message after the visibility timeout, not before", () => {
    const { broker, clock } = setup({ visibilityTimeoutMs: 1000 });
    broker.publish(msg());
    broker.receive("t");
    clock.advance(999);
    expect(broker.receive("t")).toBeNull();
    clock.advance(1);
    const again = broker.receive("t")!;
    expect(again.messageId).toBe("m-1");
    expect(again.attempts).toBe(2);
  });

  it("uses exponential backoff with jitter between half and the full delay, capped", () => {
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

  it("schedules a nacked message for retry after its backoff", () => {
    const { broker, clock } = setup({ backoffBaseMs: 100 }, { random: () => 0 });
    broker.publish(msg());
    const d = broker.receive("t")!;
    expect(broker.nack(d, "boom")).toBe("retry");
    expect(broker.receive("t")).toBeNull();
    clock.advance(50); // attempt 1: delay 100, equal jitter with random 0 gives 50
    expect(broker.receive("t")?.attempts).toBe(2);
  });

  it("moves a message to dead letters after max attempts and runs the dead-letter hook in the same transaction", () => {
    const { broker, clock } = setup({ maxAttempts: 3 });
    broker.onDeadLetter((delivery, error) => ({
      messageId: `dl-${delivery.messageId}`,
      topic: "saga",
      type: "StepDeadLettered",
      payload: { error },
      headers: {},
    }));
    broker.publish(msg());
    for (let i = 1; i <= 3; i++) {
      const d = broker.receive("t")!;
      expect(d.attempts).toBe(i);
      expect(broker.nack(d, `failure ${i}`)).toBe(i < 3 ? "retry" : "dead");
      clock.advance(60_000);
    }
    expect(broker.depth("t")).toBe(0);
    const [letter] = broker.deadLetters();
    expect(letter).toMatchObject({ messageId: "m-1", attempts: 3, lastError: "failure 3", replayedAt: null });
    expect(broker.receive("saga")?.type).toBe("StepDeadLettered");
  });

  it("replays a dead letter once with a fresh attempt count", () => {
    const { broker } = setup({ maxAttempts: 1 });
    broker.publish(msg());
    broker.nack(broker.receive("t")!, "boom");
    const id = broker.deadLetters()[0]!.id;
    expect(broker.replayDeadLetter(id)).toBe(true);
    expect(broker.replayDeadLetter(id)).toBe(false);
    expect(broker.receive("t")).toMatchObject({ messageId: "m-1", attempts: 1 });
  });

  it("duplicate injection enqueues the same message id twice", () => {
    const { broker } = setup({}, { duplicateRate: 1 });
    broker.publish(msg());
    const a = broker.receive("t")!;
    const b = broker.receive("t")!;
    expect(a.messageId).toBe(b.messageId);
    expect(a.deliveryId).not.toBe(b.deliveryId);
  });
});
