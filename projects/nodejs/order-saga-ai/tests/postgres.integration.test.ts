// Author: Animesh Kumar Dubey

/**
 * Runs the saga with Postgres as the system of record. Skipped unless DATABASE_URL is set:
 *
 *   DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/order_saga npm run test:integration
 *
 * The migration runs once in beforeAll (node-pg-migrate, idempotent) and every test starts from
 * empty tables (TRUNCATE ... RESTART IDENTITY), so runs do not see each other's rows. The files
 * run one at a time (vitest --no-file-parallelism) because they share the database.
 */
import { ROOT_CONTEXT } from "@opentelemetry/api";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { readPem } from "../src/config.js";
import { ManualClock } from "../src/db.js";
import { PostgresStore, runMigrations } from "../src/store/postgres.js";
import type { OutboxRow } from "../src/store/types.js";
import type { OrderSystem } from "../src/system.js";
import { ADDRESS, makeSystem, orderInput, place, view } from "./helpers.js";

const DATABASE_URL = process.env.DATABASE_URL;
/** Optional, so the same tests run against a server with a private CA (sslmode=verify-full). */
const DATABASE_CA_CERT = readPem("DATABASE_CA_CERT", process.env.DATABASE_CA_CERT);

describe.skipIf(!DATABASE_URL)("Postgres as the system of record", { timeout: 60_000 }, () => {
  let store: PostgresStore;
  const systems: OrderSystem[] = [];

  beforeAll(async () => {
    store = await PostgresStore.open({ databaseUrl: DATABASE_URL!, ...(DATABASE_CA_CERT ? { caCert: DATABASE_CA_CERT } : {}), poolMax: 10, migrate: true });
  });

  beforeEach(async () => {
    await store.truncateAll();
  });

  afterEach(async () => {
    // stop() leaves the shared store open; it is closed once in afterAll.
    while (systems.length) await systems.pop()!.stop();
  });

  afterAll(async () => {
    await store?.close();
  });

  async function system(options: Parameters<typeof makeSystem>[0] = {}) {
    const made = await makeSystem({ ...options, store });
    systems.push(made.system);
    return made;
  }

  const rows = async <T = Record<string, unknown>>(sql: string, params: unknown[] = []) => (await store.pool.query(sql, params)).rows as T[];

  it("honours sslmode in DATABASE_URL: disable is plaintext, require is TLS or refused by a server without TLS", async () => {
    const sslInUse = async (mode: string): Promise<boolean> => {
      const url = new URL(DATABASE_URL!);
      url.searchParams.set("sslmode", mode);
      const probe = new PostgresStore({ databaseUrl: url.toString(), ...(DATABASE_CA_CERT ? { caCert: DATABASE_CA_CERT } : {}), poolMax: 1 });
      try {
        const { rows } = await probe.pool.query<{ ssl: boolean }>("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()");
        return rows[0]!.ssl;
      } finally {
        await probe.close();
      }
    };
    expect(await sslInUse("disable")).toBe(false);
    const required = await sslInUse("require").catch((err: unknown) => err);
    if (required instanceof Error) expect(required.message).toMatch(/does not support SSL/);
    else expect(required).toBe(true);
  });

  it("has applied the migration once, into per-service schemas, and a second run applies nothing", async () => {
    expect(await runMigrations(DATABASE_URL!, undefined, DATABASE_CA_CERT)).toEqual([]);
    const applied = await rows<{ name: string }>(`SELECT name FROM public.pgmigrations ORDER BY id`);
    expect(applied.map((r) => r.name)).toEqual(["001_initial-schema"]);
    const tables = await rows<{ schema: string; count: string }>(
      `SELECT table_schema AS schema, COUNT(*) AS count FROM information_schema.tables
        WHERE table_schema IN ('orders', 'inventory', 'payments', 'shipping', 'agent', 'messaging')
        GROUP BY table_schema ORDER BY table_schema`,
    );
    expect(Object.fromEntries(tables.map((t) => [t.schema, Number(t.count)]))).toEqual({
      agent: 3,
      inventory: 2,
      messaging: 4,
      orders: 5,
      payments: 2,
      shipping: 1,
    });
  });

  it("runs seven orders to the same final states as SQLite and leaves consistent rows in every schema", async () => {
    const { system: pg } = await system();
    const scenarios = [
      { lines: [{ sku: "TENT-2P", quantity: 1 }] },
      { lines: [{ sku: "BAG-20F", quantity: 1 }], paymentToken: "tok_processor_down" },
      { lines: [{ sku: "STOVE-MINI", quantity: 3 }] },
      { lines: [{ sku: "LAMP-150", quantity: 2 }] },
      { lines: [{ sku: "JACKET-M", quantity: 1 }], shippingAddress: { ...ADDRESS, postalCode: "9720" } },
      { lines: [{ sku: "BOTTLE-1L", quantity: 1 }], note: "Please leave the parcel at the side door" },
      { lines: [{ sku: "TENT-2P", quantity: 1 }], paymentToken: "tok_processor_flaky" },
    ];
    const ids: string[] = [];
    for (const [i, s] of scenarios.entries()) ids.push(await place(pg, s, `pg-${i}`));
    await pg.drain();

    const states: string[] = [];
    for (const id of ids) states.push((await view(pg, id)).saga.state);
    expect(states).toEqual(["COMPLETED", "CANCELLED", "COMPLETED", "COMPLETED", "AWAITING_CUSTOMER", "COMPLETED", "COMPLETED"]);

    const orders = await rows<{ id: string; status: string }>(`SELECT id, status FROM orders.orders ORDER BY created_at, id`);
    expect(orders).toHaveLength(7);
    expect(Object.fromEntries(orders.map((o) => [o.id, o.status]))[ids[1]!]).toBe("cancelled");
    expect(await rows(`SELECT 1 FROM orders.idempotency_keys`)).toHaveLength(7);
    // Every outbox row was relayed, and every consumer recorded what it processed.
    expect(await rows(`SELECT id FROM messaging.outbox WHERE published_at IS NULL`)).toHaveLength(0);
    expect(Number((await rows<{ n: string }>(`SELECT COUNT(*) AS n FROM messaging.processed_messages`))[0]!.n)).toBeGreaterThan(20);
    expect(await rows(`SELECT 1 FROM messaging.queue_messages`)).toHaveLength(0);
    // The declined order: two guarded agent decisions and its stock given back.
    const decisions = await rows<{ order_id: string; outcome: string }>(
      `SELECT order_id, decision->>'outcome' AS outcome FROM agent.decisions ORDER BY created_at, issue_id`,
    );
    expect(decisions.filter((d) => d.order_id === ids[1]).map((d) => d.outcome)).toEqual(["accepted", "accepted"]);
    expect(await rows(`SELECT 1 FROM inventory.reservations WHERE order_id = $1`, [ids[1]])).toHaveLength(0);
    // The stock check constraint holds: reserved never exceeds on hand.
    expect(await rows(`SELECT sku FROM inventory.stock WHERE reserved > on_hand OR reserved < 0`)).toHaveLength(0);
    const shipped = await rows<{ order_id: string }>(`SELECT order_id FROM shipping.shipments ORDER BY order_id`);
    expect(shipped.map((s) => s.order_id).sort()).toEqual([ids[0], ids[2], ids[3], ids[5], ids[6]].sort());
    const log = await rows<{ n: string }>(`SELECT COUNT(*) AS n FROM orders.saga_log WHERE order_id = $1`, [ids[0]]);
    expect(Number(log[0]!.n)).toBeGreaterThan(0);
  });

  it("lists orders and agent decisions newest first, with the same filters as SQLite (read-only UI endpoints)", async () => {
    const { system: pg, clock } = await system({ policy: { confidenceThreshold: 0.95 } });
    const first = await place(pg, { lines: [{ sku: "TENT-2P", quantity: 1 }] }, "pg-list-1");
    clock.advance(1000);
    const second = await place(pg, { lines: [{ sku: "STOVE-MINI", quantity: 3 }] }, "pg-list-2");
    await pg.drain();

    const all = await store.orders.list({ limit: 50 });
    expect(all.map((o) => o.id)).toEqual([second, first]);
    expect(all[1]).toMatchObject({ status: "completed", sagaState: "COMPLETED", totalCents: 18900, customerId: "cust-001" });
    expect(all[0]).toMatchObject({ status: "on_hold", sagaState: "AWAITING_HUMAN" });
    expect((await store.orders.list({ status: "completed", limit: 50 })).map((o) => o.id)).toEqual([first]);
    expect(await store.orders.list({ limit: 1 })).toHaveLength(1);

    const decisions = await store.agent.decisions<{ outcome: string; reasons: string[] }>({ limit: 50 });
    expect(decisions).toHaveLength(1);
    expect(decisions[0]).toMatchObject({ orderId: second, decision: { outcome: "escalated", reasons: ["low_confidence"] } });
    expect(await store.agent.decisions({ outcome: "escalated", limit: 50 })).toHaveLength(1);
    expect(await store.agent.decisions({ outcome: "accepted", limit: 50 })).toHaveLength(0);
  });

  it("two concurrent requests with one Idempotency-Key create one order; the loser replays it", async () => {
    const { system: pg } = await system();
    const input = orderInput({ lines: [{ sku: "LAMP-150", quantity: 1 }] });
    const results = await Promise.all(Array.from({ length: 4 }, () => pg.orders.createOrder(input, "same-key", ROOT_CONTEXT)));
    const ids = new Set(results.map((r) => (r.kind === "created" || r.kind === "replayed" ? r.orderId : r.kind)));
    expect(ids.size).toBe(1);
    expect(results.filter((r) => r.kind === "created")).toHaveLength(1);
    expect(results.filter((r) => r.kind === "replayed")).toHaveLength(3);
    expect(await rows(`SELECT 1 FROM orders.orders`)).toHaveLength(1);
    expect(await rows(`SELECT 1 FROM messaging.outbox`)).toHaveLength(1);
  });

  it("outbox relays running side by side publish each row exactly once (FOR UPDATE SKIP LOCKED)", async () => {
    const { system: pg } = await system();
    for (let i = 0; i < 24; i++) await place(pg, { lines: [{ sku: "BOTTLE-1L", quantity: 1 }] }, `relay-${i}`);
    const clock = new ManualClock();
    const published: { relay: number; id: number }[] = [];
    const relay = async (n: number) => {
      for (;;) {
        const count = await store.relayOutbox(5, clock, async (batch: OutboxRow[]) => {
          for (const row of batch) published.push({ relay: n, id: row.id });
          await new Promise((r) => setTimeout(r, 20)); // hold the row locks while "sending"
        });
        if (count === 0) return;
      }
    };
    await Promise.all([relay(1), relay(2), relay(3)]);
    const ids = published.map((p) => p.id);
    expect(ids).toHaveLength(24);
    expect(new Set(ids).size).toBe(24);
    expect(new Set(published.map((p) => p.relay)).size).toBeGreaterThan(1);
    expect(await rows(`SELECT 1 FROM messaging.outbox WHERE published_at IS NULL`)).toHaveLength(0);
  });

  it("row locks on stock stop concurrent reservations from overselling the last units", async () => {
    await system({ stockOverrides: { "LAMP-300": 3 } });
    const attempts = await Promise.all(
      Array.from({ length: 8 }, (_, i) =>
        store.transaction(async (tx) => {
          const free = await tx.inventory.lockStock(["LAMP-300"]);
          if ((free.get("LAMP-300") ?? 0) < 1) return false;
          await tx.inventory.reserve(`race-${i}`, "LAMP-300", 1);
          return true;
        }),
      ),
    );
    expect(attempts.filter(Boolean)).toHaveLength(3);
    const [stock] = await rows<{ on_hand: number; reserved: number }>(`SELECT on_hand, reserved FROM inventory.stock WHERE sku = 'LAMP-300'`);
    expect(stock).toEqual({ on_hand: 3, reserved: 3 });
  });

  it("delivers duplicates and transient failures and still applies every effect once", async () => {
    let seed = 7;
    const random = () => ((seed = (seed * 16807) % 2147483647) / 2147483647);
    const { system: pg } = await system({
      faults: { duplicateRate: 0.3, transientFailureRate: 0.2, random },
      stockOverrides: { "STOVE-MINI": 10 },
    });
    const ids: string[] = [];
    for (let i = 0; i < 5; i++) ids.push(await place(pg, { lines: [{ sku: "STOVE-MINI", quantity: 1 }] }, `dup-${i}`));
    await pg.drain();
    for (const id of ids) expect((await view(pg, id)).saga.state).toBe("COMPLETED");
    const auths = await rows<{ order_id: string; n: string }>(`SELECT order_id, COUNT(*) AS n FROM payments.authorizations GROUP BY order_id`);
    expect(auths.map((a) => Number(a.n))).toEqual([1, 1, 1, 1, 1]);
    expect(await rows(`SELECT 1 FROM shipping.shipments`)).toHaveLength(5);
    const [stock] = await rows<{ reserved: number }>(`SELECT reserved FROM inventory.stock WHERE sku = 'STOVE-MINI'`);
    expect(stock!.reserved).toBe(5);
    const stats = pg.consumers.reduce((n, c) => n + c.stats.duplicates, 0);
    expect(stats).toBeGreaterThan(0);
  });
});
