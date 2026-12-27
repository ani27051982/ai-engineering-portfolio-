// Tests for a database that cannot be reached: no message loses an attempt,
// nothing spins, and a shutdown is not held up.
//
// Author: Animesh Kumar Dubey

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it, vi } from "vitest";
import { DEFAULT_BROKER } from "../src/config.js";
import { InMemoryKafka } from "../src/messaging/kafka/memory.js";
import { connectionError } from "../src/store/postgres.js";
import { SqliteStore } from "../src/store/sqlite.js";
import { StoreUnavailable } from "../src/store/types.js";
import type { OrderSystem } from "../src/system.js";
import { intercept } from "./compensation.scenarios.js";
import { breakable, makeKafkaSystem, makeSystem, place, sagaState } from "./helpers.js";

const systems: OrderSystem[] = [];
afterEach(async () => {
  while (systems.length) await systems.pop()!.stop();
  vi.restoreAllMocks();
});

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const total = (system: OrderSystem, field: "retried" | "deadLettered" | "poison") => system.consumers.reduce((n, c) => n + c.stats[field], 0);

describe("the database cannot be reached: Kafka transport", () => {
  it("two seconds without a database cost no order in flight anything, with the default settings", async () => {
    const { control, store } = breakable();
    const { system, client } = await makeKafkaSystem({ store, broker: DEFAULT_BROKER });
    systems.push(system);
    const ids: string[] = [];
    for (let i = 0; i < 5; i++) ids.push(await place(system, { lines: [{ sku: "BOTTLE-1L", quantity: 1 }] }));
    let seen = 0;
    intercept(system, "inventory", (original) => async (delivery, hc) => {
      if (++seen === 2) {
        control.down = true;
        setTimeout(() => (control.down = false), 2000);
      }
      return original(delivery, hc);
    });
    await system.start();
    while (seen < 2 || control.down) await sleep(5);
    // The held record, the other consumers and the relay ask with backoff, not in a tight loop.
    expect(control.refused).toBeGreaterThan(0);
    expect(control.refused).toBeLessThan(60);
    await system.drain();
    for (const id of ids) expect(await sagaState(system, id)).toBe("COMPLETED");
    expect(await system.broker.deadLetters()).toEqual([]);
    expect({ retried: total(system, "retried"), deadLettered: total(system, "deadLettered") }).toEqual({ retried: 0, deadLettered: 0 });
    expect((client as InMemoryKafka).records("inventory.retry")).toHaveLength(0);
  }, 20_000);

  it("the dead-letter recorder holds its record too", async () => {
    const { control, store } = breakable();
    const { system } = await makeKafkaSystem({ store, broker: { maxAttempts: 1 } });
    systems.push(system);
    const kafka = await system.kafka();
    intercept(system, "inventory", () => async () => {
      control.down = true;
      setTimeout(() => (control.down = false), 300);
      throw new Error("a failure of its own");
    });
    const orderId = await place(system);
    await system.drain();
    expect(await sagaState(system, orderId)).toBe("CANCELLED");
    expect(kafka.recorderStats).toEqual({ recorded: 1, duplicates: 0 });
    expect(await system.broker.deadLetters()).toMatchObject([{ type: "ReserveInventory", attempts: 1, lastError: "a failure of its own" }]);
  });

  it("stops at once while it is down, and the next start finishes the order", async () => {
    const { control, store } = breakable();
    const client = new InMemoryKafka();
    // A backoff far longer than anybody waits for a shutdown.
    const { system } = await makeKafkaSystem({ client, store, broker: { maxAttempts: 1, backoffBaseMs: 60_000, backoffMaxMs: 60_000 } });
    let entered = 0;
    intercept(system, "inventory", (original) => async (delivery, hc) => {
      entered++;
      control.down = true;
      return original(delivery, hc);
    });
    const orderId = await place(system);
    await system.start();
    while (entered === 0) await sleep(5);
    await sleep(50);
    const started = Date.now();
    await system.stop();
    expect(Date.now() - started).toBeLessThan(1500);
    expect(entered).toBe(1);

    control.down = false;
    const { system: next } = await makeKafkaSystem({ client, store, broker: { maxAttempts: 1 } });
    systems.push(next);
    await next.drain();
    expect(await sagaState(next, orderId)).toBe("COMPLETED");
    expect(await next.broker.deadLetters()).toEqual([]);
  }, 20_000);
});

describe("the database cannot be reached: database queue", () => {
  it("hands the received message back with its attempt, so a real failure after three outages is still the first", async () => {
    const { control, store } = breakable();
    const { system } = await makeSystem({ store, broker: { maxAttempts: 2 } });
    systems.push(system);
    let runs = 0;
    intercept(system, "inventory", (original) => async (delivery, hc) => {
      runs++;
      control.down = runs <= 3;
      if (runs === 4) throw new Error("a failure of its own");
      return original(delivery, hc);
    });
    const orderId = await place(system);
    for (let i = 0; i < 3; i++) {
      await expect(system.drain()).rejects.toThrow(StoreUnavailable);
      await expect(system.tick()).rejects.toThrow(StoreUnavailable); // still down
      control.down = false;
    }
    await system.drain();
    expect(await sagaState(system, orderId)).toBe("COMPLETED");
    expect(await system.broker.deadLetters()).toEqual([]);
    expect(total(system, "retried")).toBe(1);
  });

  it("does not shorten another consumer's lease when it hands back a message whose own lease ran out", async () => {
    const { system, clock } = await makeSystem({ broker: { visibilityTimeoutMs: 1000 } });
    systems.push(system);
    await system.broker.publish({ messageId: "m-1", topic: "t", type: "Ping", payload: {}, headers: {} });
    const mine = (await system.broker.receive("t"))!;
    clock.advance(1000);
    const theirs = (await system.broker.receive("t"))!;
    expect(theirs.attempts).toBe(2);
    await system.broker.release(mine);
    expect(await system.broker.receive("t")).toBeNull();
    clock.advance(1000);
    expect(await system.broker.receive("t")).toMatchObject({ messageId: "m-1", attempts: 2 });
  });

  it("the worker loop backs off and stops at once", async () => {
    const errors = vi.spyOn(console, "error").mockImplementation(() => {});
    const { control, store } = breakable();
    const { system } = await makeSystem({ store });
    control.down = true;
    await system.start(5);
    await sleep(1000);
    // 100, 200, 400, 800 ms (half of it random): five tries at most in a second, not two hundred.
    expect(errors.mock.calls.length).toBeGreaterThan(1);
    expect(errors.mock.calls.length).toBeLessThanOrEqual(6);
    const started = Date.now();
    await system.stop();
    expect(Date.now() - started).toBeLessThan(200);
  });
});

describe("telling an unreachable database from a failed statement", () => {
  const error = (message: string, code?: string) => Object.assign(new Error(message), code ? { code } : {});

  it("Postgres: socket errors, a stopping or read-only server and a lost connection; never a statement's own error", () => {
    for (const err of [
      error("connect ECONNREFUSED 127.0.0.1:5432", "ECONNREFUSED"),
      error("read ECONNRESET", "ECONNRESET"),
      error("terminating connection due to administrator command", "57P01"),
      error("the database system is starting up", "57P03"),
      error("cannot execute UPDATE in a read-only transaction", "25006"),
      error("sorry, too many clients already", "53300"),
      error("Connection terminated unexpectedly"),
      error("timeout exceeded when trying to connect"),
      error("Query read timeout"),
      error("Client has encountered a connection error and is not queryable"),
    ]) {
      expect(connectionError(err), err.message).toBeInstanceOf(StoreUnavailable);
      expect((connectionError(err) as Error).message).toBe(err.message);
    }
    for (const err of [
      error("duplicate key value violates unique constraint", "23505"),
      error("deadlock detected", "40P01"),
      error('relation "x" does not exist', "42P01"),
      error("no saga for order ord-1"),
    ]) {
      expect(connectionError(err)).toBe(err);
    }
    const several = Object.assign(new AggregateError([error("connect ECONNREFUSED ::1:5432")]), { code: "ECONNREFUSED" });
    expect((connectionError(several) as Error).message).toBe("connect ECONNREFUSED ::1:5432");
  });

  it("SQLite: a file another process keeps locked", async () => {
    const dir = mkdtempSync(join(tmpdir(), "order-saga-"));
    const file = join(dir, "orders.db");
    const store = SqliteStore.open(file);
    store.db.exec("PRAGMA busy_timeout = 0");
    const other = new DatabaseSync(file);
    other.exec("BEGIN IMMEDIATE");
    await expect(store.transaction(async () => 1)).rejects.toThrow(StoreUnavailable);
    await expect(store.processed.mark("c", "m", 1)).rejects.toThrow(StoreUnavailable);
    other.exec("COMMIT");
    await store.processed.mark("c", "m", 1);
    const second = await store.processed.mark("c", "m", 1).catch((err: unknown) => err);
    expect(second).toBeInstanceOf(Error);
    expect(second).not.toBeInstanceOf(StoreUnavailable);
    other.close();
    await store.close();
    rmSync(dir, { recursive: true });
  });
});
