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
import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { DEFAULT_BROKER, readPem } from "../src/config.js";
import { ManualClock } from "../src/db.js";
import { seededRandom } from "../src/messaging/broker.js";
import { H } from "../src/messaging/kafka/codec.js";
import type { InMemoryKafka } from "../src/messaging/kafka/memory.js";
import { PostgresStore, runMigrations } from "../src/store/postgres.js";
import { StoreUnavailable, type OutboxRow } from "../src/store/types.js";
import type { OrderSystem } from "../src/system.js";
import { chaosRun, compensationScenarios, intercept } from "./compensation.scenarios.js";
import { ADDRESS, makeKafkaSystem, makeSystem, orderInput, place, view } from "./helpers.js";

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

  async function kafkaSystem(options: Parameters<typeof makeKafkaSystem>[0] = {}) {
    const made = await makeKafkaSystem({ ...options, store });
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
    expect(applied.map((r) => r.name)).toEqual(["001_initial-schema", "002_who-did-it"]);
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

  it("keeps who placed, decided and replayed, and lists one account's orders, like SQLite", async () => {
    const { system: pg } = await system({ broker: { maxAttempts: 1 } });
    const placer = { id: "id-shop", name: "demo-shop" };
    const placed = await pg.orders.createOrder(orderInput({ paymentToken: "tok_suspected_fraud" }), "k", ROOT_CONTEXT, placer);
    const other = await place(pg, {}, "k");
    await pg.drain();
    const id = (placed as { orderId: string }).orderId;
    expect((await store.orders.get(id))!.placedBy).toEqual(placer);
    expect((await store.orders.get(other))!.placedBy).toBeNull();
    expect((await store.orders.list({ placedBy: "id-shop", limit: 9 })).map((o) => o.id)).toEqual([id]);
    expect(await store.orders.list({ placedBy: "id-shop", status: "completed", limit: 9 })).toEqual([]);
    expect(await store.orders.list({ limit: 9 })).toHaveLength(2);
    expect(await store.orders.placedBy("id-shop", [id, other])).toEqual(new Set([id]));
    const [review] = await pg.agent.listReviews("open");
    await pg.agent.resolveReview(review!.id, { action: "cancel_and_refund", reviewer: "rita", reviewerId: "id-rita" }, ROOT_CONTEXT);
    expect(await rows(`SELECT reviewer, reviewer_id FROM agent.reviews`)).toEqual([{ reviewer: "rita", reviewer_id: "id-rita" }]);
    const letter = await store.deadLetters.insert({ messageId: "m", topic: "saga.replies", type: "X", payload: {}, headers: {}, attempts: 1, lastError: null, deadAt: 1 });
    expect(await store.deadLetters.markReplayed(letter, 2, "oscar")).toBe(true);
    expect(await store.deadLetters.get(letter)).toMatchObject({ replayedAt: 2, replayedBy: "oscar" });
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

  it("a release and a reservation over the same SKUs wait for each other instead of deadlocking", async () => {
    await system();
    // The order's reservation rows are written TENT-2P first; stock is locked BAG-20F first.
    await store.transaction(async (tx) => {
      await tx.inventory.reserve("ord-a", "TENT-2P", 1);
      await tx.inventory.reserve("ord-a", "BAG-20F", 1);
    });
    // Slows every stock update down, so the two transactions are sure to overlap.
    await store.pool.query(`CREATE OR REPLACE FUNCTION inventory.slow() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_sleep(0.3); RETURN NEW; END'`);
    await store.pool.query(`CREATE TRIGGER slow BEFORE UPDATE ON inventory.stock FOR EACH ROW EXECUTE FUNCTION inventory.slow()`);
    try {
      const release = store.transaction((tx) => tx.inventory.releaseAll("ord-a"));
      await new Promise((r) => setTimeout(r, 100));
      const reserve = store.transaction(async (tx) => {
        await tx.inventory.lockStock(["TENT-2P", "BAG-20F"]);
        await tx.inventory.reserve("ord-b", "BAG-20F", 1);
        await tx.inventory.reserve("ord-b", "TENT-2P", 1);
      });
      expect(await Promise.allSettled([release, reserve])).toMatchObject([{ status: "fulfilled" }, { status: "fulfilled" }]);
    } finally {
      await store.pool.query(`DROP TRIGGER slow ON inventory.stock`);
      await store.pool.query(`DROP FUNCTION inventory.slow()`);
    }
    expect(await store.inventory.reservationsFor("ord-a")).toEqual([]);
    expect(await store.inventory.available("TENT-2P")).toBe(9);
    expect(await store.inventory.available("BAG-20F")).toBe(7);
  });

  it("stores a dead letter whose text Postgres cannot keep, and replays it unchanged", async () => {
    const { system: pg, client } = await kafkaSystem();
    const memory = client as InMemoryKafka;
    const value = '{"orderId":"ord-1\\u0000","half":"\\ud83d"}';
    const headers = { [H.messageId]: "nul-1\u0000", [H.type]: "InventoryReserved", [H.orderId]: "ord-1", [H.schemaVersion]: "1" };
    await (await pg.kafka()).send([{ topic: "saga.replies", messages: [{ key: "ord-1", value, headers }] }]);
    await pg.drain();
    const [letter] = await store.deadLetters.list(10);
    expect(letter).toMatchObject({ messageId: "nul-1\uFFFD", type: "InventoryReserved" });
    expect(await pg.replayDeadLetter(letter!.id)).toEqual({ ok: true });
    expect(memory.records("saga.replies").map((r) => r.value)).toEqual([value, value]);
  });

  it("stores a dead letter whose attempt count or time does not fit its column", async () => {
    const { system: pg } = await kafkaSystem();
    const bad = ["1.5", "99999999999", "Infinity", "-1", "many"];
    const headers = (id: string) => ({ [H.messageId]: id, [H.type]: "InventoryReserved" });
    await (await pg.kafka()).send([
      { topic: "saga.replies", messages: bad.map((n) => ({ key: "k", value: "{not json", headers: { ...headers(`poison ${n}`), [H.attempt]: n } })) },
      { topic: "dead-letters", messages: bad.map((n) => ({ key: "k", value: "{}", headers: { ...headers(`direct ${n}`), [H.originalTopic]: "saga.replies", [H.attempts]: n, [H.deadLetteredAt]: n === "99999999999" ? "9".repeat(17) : n } })) },
    ]);
    await pg.start();
    await expect.poll(() => store.deadLetters.countNotReplayed(), { timeout: 5000 }).toBe(10);
    await pg.drain();
    const attempts = Object.fromEntries((await store.deadLetters.list(20)).map((d) => [d.messageId, d.attempts]));
    expect(attempts).toEqual(Object.fromEntries(bad.flatMap((n) => [[`poison ${n}`, 1], [`direct ${n}`, 0]])));
  });

  it("limits and counts the work lists like SQLite, and takes back an attempt", async () => {
    const { system: pg } = await system();
    const context = { trigger: "payment_declined", order: { lines: [] }, failure: {} } as never;
    for (let i = 1; i <= 4; i++) {
      await store.deadLetters.insert({ messageId: `m-${i}`, topic: "t", type: "X", payload: {}, headers: {}, attempts: 1, lastError: null, deadAt: i });
      await store.agent.insertDecision(`i-${i}`, `ord-${i}`, { outcome: "accepted" }, i);
      await store.agent.insertReview({ id: `rev-${i}`, issueId: `i-${i}`, orderId: "o", trigger: "payment_declined", category: null, proposedAction: null, reasons: [], context, createdAt: i });
    }
    await store.deadLetters.markReplayed(2, 1);
    for (const id of ["rev-1", "rev-2"]) await store.agent.resolveReview(id, { action: "cancel_and_refund", reviewer: "sam", note: null }, 5);
    expect((await store.deadLetters.list(3)).map((d) => d.messageId)).toEqual(["m-4", "m-3", "m-2"]);
    expect(await store.deadLetters.countNotReplayed()).toBe(3);
    expect((await store.agent.reviews({ status: "open", limit: 1 })).map((r) => r.id)).toEqual(["rev-3"]);
    expect((await store.agent.reviews({ status: "resolved", limit: 1 })).map((r) => r.id)).toEqual(["rev-2"]);
    expect((await store.agent.reviews({ limit: 2 })).map((r) => r.id)).toEqual(["rev-4", "rev-3"]);
    expect(await store.agent.countOpenReviews()).toBe(2);
    expect((await store.agent.decisions({ orderId: "ord-1", limit: 5 })).map((d) => d.issueId)).toEqual(["i-1"]);

    await pg.broker.publish({ messageId: "q-1", topic: "t", type: "Ping", payload: {}, headers: {} });
    const received = (await pg.broker.receive("t"))!;
    await pg.broker.release(received);
    const again = (await pg.broker.receive("t"))!;
    expect([received.attempts, again.attempts]).toEqual([1, 1]);
  });

  describe("a cancelled order keeps nothing (database queue)", () => {
    compensationScenarios(async ({ maxAttempts }) => (await system({ broker: { maxAttempts } })).system);

    it("holds under random failures, duplicates and replays (5 seeded runs)", async () => {
      for (let seed = 1; seed <= 5; seed++) {
        await store.truncateAll();
        const random = seededRandom(seed);
        const faults = { on: true };
        const { system: pg } = await system({
          broker: { maxAttempts: 2 },
          faults: {
            random,
            get duplicateRate() {
              return faults.on ? 0.3 : 0;
            },
            get transientFailureRate() {
              return faults.on ? 0.35 : 0;
            },
          },
        });
        await chaosRun(pg, faults, random);
      }
    });
  });

  describe("a cancelled order keeps nothing (Kafka transport on the in-memory client)", () => {
    compensationScenarios(async ({ maxAttempts }) => (await kafkaSystem({ broker: { maxAttempts } })).system);
  });

  describe("the server goes away", () => {
    /**
     * A TCP proxy in front of the server: cut() ends every connection and refuses new ones until restore();
     * silence() leaves the open ones open but never answers on them again, as when the host is lost.
     */
    async function proxied(options: { queryTimeoutMs?: number } = {}) {
      const target = new URL(DATABASE_URL!);
      const sockets = new Set<Socket>();
      const pairs: [Socket, Socket][] = [];
      const silent = new Set<Socket>();
      let up = true;
      const server = createServer((socket) => {
        if (!up) return void socket.destroy();
        const upstream = connect(Number(target.port || 5432), target.hostname);
        for (const s of [socket, upstream]) {
          sockets.add(s);
          s.on("error", () => {});
          s.on("close", () => {
            sockets.delete(s);
            if (s === upstream && silent.has(socket)) return;
            socket.destroy();
            upstream.destroy();
          });
        }
        pairs.push([socket, upstream]);
        socket.pipe(upstream).pipe(socket);
      });
      await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
      const url = new URL(DATABASE_URL!);
      url.hostname = "127.0.0.1";
      url.port = String((server.address() as AddressInfo).port);
      const behind = new PostgresStore({ databaseUrl: url.toString(), poolMax: 10, ...options });
      return {
        store: behind,
        cut: () => {
          up = false;
          for (const s of sockets) s.destroy();
        },
        silence: () => {
          for (const [socket, upstream] of pairs) {
            silent.add(socket);
            socket.unpipe(upstream);
            socket.resume();
            upstream.destroy();
          }
        },
        refuse: () => {
          up = false;
        },
        restore: () => {
          up = true;
        },
        close: async () => {
          await behind.close();
          for (const s of sockets) s.destroy();
          await new Promise((r) => server.close(r));
        },
      };
    }

    it("for two seconds: every order in flight completes, with no retry and no dead letter", async () => {
      const db = await proxied();
      const errors = vi.spyOn(console, "error").mockImplementation(() => {});
      const { system: pg } = await makeKafkaSystem({ store: db.store, broker: DEFAULT_BROKER });
      try {
        const ids: string[] = [];
        for (let i = 0; i < 5; i++) ids.push(await place(pg, { lines: [{ sku: "BOTTLE-1L", quantity: 1 }] }, `cut-${i}`));
        let seen = 0;
        intercept(pg, "inventory", (original) => async (delivery, hc) => {
          if (++seen === 2) {
            db.cut();
            setTimeout(db.restore, 2000);
          }
          return original(delivery, hc);
        });
        await pg.start();
        await pg.drain();
        for (const id of ids) expect((await view(pg, id)).saga.state).toBe("COMPLETED");
        expect(await store.deadLetters.list(10)).toEqual([]);
        expect(pg.consumers.reduce((n, c) => n + c.stats.retried, 0)).toBe(0);
      } finally {
        await pg.stop();
        await db.close();
        errors.mockRestore();
      }
    });

    it("without closing its connections: every order in flight completes, with no retry and no dead letter", async () => {
      const db = await proxied({ queryTimeoutMs: 1000 });
      const errors = vi.spyOn(console, "error").mockImplementation(() => {});
      const { system: pg } = await makeKafkaSystem({ store: db.store });
      try {
        const ids: string[] = [];
        for (let i = 0; i < 5; i++) ids.push(await place(pg, { lines: [{ sku: "BOTTLE-1L", quantity: 1 }] }, `silent-${i}`));
        let seen = 0;
        intercept(pg, "inventory", (original) => async (delivery, hc) => {
          if (++seen === 2) db.silence();
          return original(delivery, hc);
        });
        await pg.start();
        const states = async () => Promise.all(ids.map(async (id) => (await store.saga.load(id))!.state));
        await expect.poll(states, { timeout: 15_000 }).toEqual(ids.map(() => "COMPLETED"));
        expect(await store.deadLetters.list(10)).toEqual([]);
        expect(pg.consumers.reduce((n, c) => n + c.stats.retried, 0)).toBe(0);
      } finally {
        await Promise.race([pg.stop(), new Promise((r) => setTimeout(r, 5000))]);
        await Promise.race([db.close(), new Promise((r) => setTimeout(r, 5000))]);
        errors.mockRestore();
      }
    });

    it("without closing its connections: a shutdown waits for the query timeout, not for the operating system", async () => {
      const db = await proxied({ queryTimeoutMs: 1000 });
      const errors = vi.spyOn(console, "error").mockImplementation(() => {});
      const { system: pg } = await makeKafkaSystem({ store: db.store });
      try {
        await place(pg);
        let lost = false;
        intercept(pg, "inventory", (original) => async (delivery, hc) => {
          db.silence();
          db.refuse();
          lost = true;
          return original(delivery, hc);
        });
        await pg.start();
        while (!lost) await new Promise((r) => setTimeout(r, 5));
        const stopped = pg.stop().then(() => "stopped");
        expect(await Promise.race([stopped, new Promise((r) => setTimeout(() => r("still stopping"), 4000))])).toBe("stopped");
        expect((await store.saga.timeline((await store.orders.list({ limit: 1 }))[0]!.id)).map((e) => e.type)).toEqual(["ReserveInventory"]);
      } finally {
        await Promise.race([db.close(), new Promise((r) => setTimeout(r, 5000))]);
        errors.mockRestore();
      }
    });

    it("between two statements of a transaction: the transaction fails and the process lives on", async () => {
      const db = await proxied();
      const errors = vi.spyOn(console, "error").mockImplementation(() => {});
      try {
        const lost = db.store.transaction(async (tx) => {
          await tx.processed.mark("c", "m-1", 1);
          db.cut();
          await new Promise((r) => setTimeout(r, 200)); // nothing is running on the connection when it breaks
          await tx.processed.mark("c", "m-2", 1);
        });
        await expect(lost).rejects.toThrow(StoreUnavailable);
        await expect(db.store.processed.count()).rejects.toThrow(StoreUnavailable);
        db.restore();
        expect(await db.store.processed.count()).toBe(0);
      } finally {
        await db.close();
        errors.mockRestore();
      }
    });
  });
});
