// The rule every cancelled order must meet (no live authorization, no
// reservation, no shipment), as scenarios shared by both transports and stores.
//
// Author: Animesh Kumar Dubey

import { expect, it } from "vitest";
import { TOPICS } from "../src/contracts.js";
import type { Handler } from "../src/messaging/consumer.js";
import type { OrderSystem } from "../src/system.js";
import { ADDRESS, place, view } from "./helpers.js";

/** Builds a system with maxAttempts deliveries per message, on the transport and store under test. */
export type Build = (options: { maxAttempts: number }) => Promise<OrderSystem>;

/** The commands with an effect that a cancelled order must not keep, and who runs them. */
export const EFFECT_COMMANDS = [
  { command: "ReserveInventory", consumer: "inventory", reply: "InventoryReserved" },
  { command: "AuthorizePayment", consumer: "payments", reply: "PaymentAuthorized" },
  { command: "CreateShipment", consumer: "shipping", reply: "ShipmentCreated" },
] as const;

/** The commands that undo them; each can be dead-lettered itself. */
const UNDO_COMMANDS = [
  { command: "ReleaseInventory", consumer: "inventory" },
  { command: "VoidPayment", consumer: "payments" },
  { command: "CancelShipment", consumer: "shipping" },
] as const;

const consumer = (system: OrderSystem, name: string) => system.consumers.find((c) => c.name === name)!;

/** Wraps a consumer's handler; returns a function that switches this wrapper off again. */
export function intercept(system: OrderSystem, name: string, wrap: (original: Handler) => Handler): () => void {
  const holder = consumer(system, name) as unknown as { handler: Handler };
  const original = holder.handler;
  const wrapped = wrap(original);
  let active = true;
  holder.handler = (delivery, hc) => (active ? wrapped : original)(delivery, hc);
  return () => {
    active = false;
  };
}

/** Makes every delivery of one message type fail until the returned function is called. */
export function failing(system: OrderSystem, name: string, type: string): () => void {
  return intercept(system, name, (original) => async (delivery, hc) => {
    if (delivery.type === type) throw new Error(`${type} is failing`);
    return original(delivery, hc);
  });
}

/** Puts a dead letter back on its topic without asking the saga, like a redelivery nobody controls. */
export async function force(system: OrderSystem, id: number): Promise<void> {
  if (system.transportName === "kafka") await (await system.kafka()).replay(id);
  else await system.broker.replayDeadLetter(id);
}

export async function letterOf(system: OrderSystem, type: string) {
  const letter = (await system.broker.deadLetters()).find((d) => d.type === type && d.replayedAt === null);
  if (!letter) throw new Error(`no dead letter for ${type}`);
  return letter;
}

/** Lets the saga read its messages until the condition holds, also from inside another consumer's handler. */
async function sagaReaches(system: OrderSystem, orderId: string, states: string[]): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (!states.includes((await system.saga.load(orderId))!.state)) {
    if (Date.now() > deadline) throw new Error(`saga of ${orderId} did not reach ${states.join(" or ")}`);
    if (system.transportName === "kafka") await new Promise((r) => setTimeout(r, 5));
    else {
      await system.relay.runOnce();
      await consumer(system, "saga").processOne();
    }
  }
}

/** Sends the saga the notice that a command was dead-lettered, as the dead-letter recorder does. */
async function notice(system: OrderSystem, orderId: string, commandType: string, messageId: string): Promise<void> {
  const { writeOutbox } = await import("../src/messaging/outbox.js");
  await system.store.transaction((tx) =>
    writeOutbox(tx, system.clock, {
      topic: TOPICS.saga,
      type: "StepDeadLettered",
      payload: { orderId, commandType, messageId, error: "gave up" },
      headers: { orderId },
    }),
  );
}

/** What the order still holds in the other services. */
export async function held(system: OrderSystem, orderId: string) {
  return {
    authorized: (await system.payments.authorizations(orderId)).filter((a) => a.status === "authorized").length,
    reserved: await system.inventory.reservedFor(orderId),
    shipment: (await system.shipping.shipment(orderId)) !== null,
  };
}

export const NOTHING = { authorized: 0, reserved: [], shipment: false };

const status = async (system: OrderSystem, orderId: string) => {
  const order = await view(system, orderId);
  return `${order.status} ${order.saga.state}`;
};

export function compensationScenarios(build: Build): void {
  for (const { command, consumer: name, reply } of EFFECT_COMMANDS) {
    it(`${command} that runs after it was dead-lettered and the order cancelled is undone, and an operator cannot replay it`, async () => {
      const system = await build({ maxAttempts: 2 });
      const restore = failing(system, name, command);
      const orderId = await place(system);
      await system.drain();
      expect(await status(system, orderId)).toBe("cancelled CANCELLED");
      restore();
      const letter = await letterOf(system, command);
      expect(await system.replayDeadLetter(letter.id)).toEqual({
        ok: false,
        status: 409,
        error: `not replayed: order ${orderId} no longer waits for ${command} (its saga is CANCELLED)`,
      });
      await force(system, letter.id);
      await system.drain();
      expect(await held(system, orderId)).toEqual(NOTHING);
      expect(await status(system, orderId)).toBe("cancelled CANCELLED");
      expect((await view(system, orderId)).timeline.filter((t) => t.type === reply)).toMatchObject([{ direction: "in" }]);
    });

    it(`${command}: the dead-letter notice before the reply cancels the order and undoes the effect`, async () => {
      const system = await build({ maxAttempts: 2 });
      let orderId = "";
      let runs = 0;
      intercept(system, name, (original) => async (delivery, hc) => {
        if (delivery.type === command && runs++ === 0) {
          await notice(system, orderId, command, delivery.messageId);
          await sagaReaches(system, orderId, ["COMPENSATING", "CANCELLED"]);
        }
        return original(delivery, hc);
      });
      orderId = await place(system);
      await system.drain();
      expect(await held(system, orderId)).toEqual(NOTHING);
      expect(await status(system, orderId)).toBe("cancelled CANCELLED");
    });

    it(`${command}: the reply before the dead-letter notice leaves the order alone`, async () => {
      const system = await build({ maxAttempts: 2 });
      const next = { ReserveInventory: "AUTHORIZING_PAYMENT", AuthorizePayment: "CREATING_SHIPMENT", CreateShipment: "COMPLETED" }[command];
      let orderId = "";
      let runs = 0;
      intercept(system, name, (original) => async (delivery, hc) => {
        await original(delivery, hc);
        if (delivery.type === command && runs++ === 0) {
          await sagaReaches(system, orderId, [next, "COMPLETED", "CREATING_SHIPMENT"]);
          await notice(system, orderId, command, delivery.messageId);
        }
      });
      orderId = await place(system);
      await system.drain();
      expect(await status(system, orderId)).toBe("completed COMPLETED");
      expect(await held(system, orderId)).toEqual({ authorized: 1, reserved: [{ sku: "TENT-2P", quantity: 1 }], shipment: true });
      expect((await view(system, orderId)).timeline.find((t) => t.type === "StepDeadLettered")).toMatchObject({ direction: "ignored" });
    });

    it(`${reply} that was dead-lettered itself is adopted when it is replayed`, async () => {
      const system = await build({ maxAttempts: 1 });
      const restore = failing(system, "saga", reply);
      const orderId = await place(system);
      await system.drain();
      expect((await view(system, orderId)).status).toBe("processing");
      restore();
      expect(await system.replayDeadLetter((await letterOf(system, reply)).id)).toEqual({ ok: true });
      await system.drain();
      expect(await status(system, orderId)).toBe("completed COMPLETED");
    });

    it(`${reply} for a cancelled order, dead-lettered and then replayed, still leads to the undo`, async () => {
      const system = await build({ maxAttempts: 1 });
      const repair = failing(system, name, command);
      const orderId = await place(system);
      await system.drain();
      repair();
      const restore = failing(system, "saga", reply);
      await force(system, (await letterOf(system, command)).id);
      await system.drain();
      restore();
      expect(await system.replayDeadLetter((await letterOf(system, reply)).id)).toEqual({ ok: true });
      await system.drain();
      expect(await held(system, orderId)).toEqual(NOTHING);
      expect(await status(system, orderId)).toBe("cancelled CANCELLED");
    });
  }

  for (const { command, consumer: name } of UNDO_COMMANDS) {
    it(`${command} that is dead-lettered puts the order on hold until it is replayed`, async () => {
      const system = await build({ maxAttempts: 1 });
      const repairShipping = failing(system, "shipping", "CreateShipment");
      const restore = failing(system, name, command);
      const orderId = await place(system);
      await system.drain();
      repairShipping();
      if (command === "CancelShipment") {
        await force(system, (await letterOf(system, "CreateShipment")).id);
        await system.drain();
      }
      expect(await status(system, orderId)).toBe("on_hold COMPENSATING");
      expect(await held(system, orderId)).not.toEqual(NOTHING);
      restore();
      expect(await system.replayDeadLetter((await letterOf(system, command)).id)).toEqual({ ok: true });
      await system.drain();
      expect(await status(system, orderId)).toBe("cancelled CANCELLED");
      expect(await held(system, orderId)).toEqual(NOTHING);
    });
  }

  it("ResolveIssue that is dead-lettered cancels the order; it cannot be replayed, and a late decision changes nothing", async () => {
    const system = await build({ maxAttempts: 1 });
    const restore = failing(system, "issue-agent", "ResolveIssue");
    const orderId = await place(system, { note: "Please leave it at the gate" });
    await system.drain();
    expect(await status(system, orderId)).toBe("cancelled CANCELLED");
    restore();
    const letter = await letterOf(system, "ResolveIssue");
    expect(await system.replayDeadLetter(letter.id)).toMatchObject({ ok: false, status: 409 });
    await force(system, letter.id);
    await system.drain();
    expect(await status(system, orderId)).toBe("cancelled CANCELLED");
    expect(await held(system, orderId)).toEqual(NOTHING);
    expect((await view(system, orderId)).timeline.at(-1)).toMatchObject({ type: "IssueDecided", direction: "ignored" });
  });
}

/**
 * Random failures, duplicates and replays that ignore the saga's state, then a repair phase without
 * faults in which every remaining dead letter goes back once. Checks the rule for every order.
 */
export async function chaosRun(system: OrderSystem, faults: { on: boolean }, random: () => number, orders = 6): Promise<string[]> {
  const inputs = [
    {},
    { lines: [{ sku: "BAG-20F", quantity: 1 }], paymentToken: "tok_processor_flaky" },
    { lines: [{ sku: "STOVE-MINI", quantity: 3 }] },
    { note: "Please leave the parcel at the side door" },
    { shippingAddress: { ...ADDRESS, postalCode: "00000" } },
    { lines: [{ sku: "LAMP-150", quantity: 1 }, { sku: "LAMP-300", quantity: 1 }] },
  ];
  const ids: string[] = [];
  for (let i = 0; i < orders; i++) ids.push(await place(system, inputs[i % inputs.length]!));
  for (let round = 0; round < 4; round++) {
    await system.drain();
    for (const d of await system.broker.deadLetters()) if (d.replayedAt === null && random() < 0.5) await force(system, d.id);
  }
  faults.on = false;
  // A replay may bring up the next dead letter, but the chain is short.
  for (let round = 0; round < 10; round++) {
    await system.drain();
    const letters = (await system.broker.deadLetters()).filter((d) => d.replayedAt === null && !d.lastError?.startsWith("carrier"));
    for (const d of letters) await force(system, d.id);
  }
  const states: string[] = [];
  for (const id of ids) {
    const { state } = (await view(system, id)).saga;
    states.push(state);
    if (state === "CANCELLED") expect(await held(system, id), id).toEqual(NOTHING);
    else {
      expect(state, id).toBe("COMPLETED");
      const { authorized, reserved, shipment } = await held(system, id);
      expect({ authorized, reserved: reserved.length > 0, shipment }, id).toEqual({ authorized: 1, reserved: true, shipment: true });
    }
  }
  return states;
}
