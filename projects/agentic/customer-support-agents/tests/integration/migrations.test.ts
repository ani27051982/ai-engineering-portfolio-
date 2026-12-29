// Integration test for the migrations on a database that the previous version filled: what it wrote
// stays readable, limits count it, and the newest migrations can be undone.
//
// Author: Animesh Kumar Dubey

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type pg from "pg";
import { PostgresCommerceStore, seedCommerce } from "../../src/commerce/postgres.js";
import { generateDataset } from "../../src/commerce/dataset.js";
import { createPool } from "../../src/db/pool.js";
import { migrate } from "../../src/db/migrate.js";
import { PostgresSupportStore } from "../../src/store/postgres.js";
import { BUSINESS_DATE } from "../helpers.js";
import { DATABASE_URL, RUN } from "./env.js";

const name = `supportagents_it_${RUN}`;
const url = Object.assign(new URL(DATABASE_URL), { pathname: `/${name}` }).toString();
const at = "2026-12-01T12:00:00.000Z";
let admin: pg.Pool;
let pool: pg.Pool;

beforeAll(async () => {
  admin = createPool(DATABASE_URL, { max: 1 });
  await admin.query(`CREATE DATABASE ${name}`);
  pool = createPool(url, { max: 4 });
});
afterAll(async () => {
  await pool?.end();
  await admin.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
  await admin.end();
});

describe("migrations", () => {
  it("carry over the credits, actions and approvals of the previous version", async () => {
    await migrate(url, { count: 3 });
    const d = generateDataset({ businessDate: BUSINESS_DATE });
    for (const c of d.customers.slice(0, 10))
      await pool.query("INSERT INTO commerce.customers VALUES ($1, $2, $3, $4, '', $5, false, 0, 'en', $6)", [
        c.id,
        c.name,
        c.email,
        c.postcode,
        c.tier,
        at,
      ]);
    await pool.query("INSERT INTO conversations VALUES ('c1', 'open', 'web', NULL, NULL, '{}', $1, $1)", [at]);
    const action = (id: string, tool: string, args: object, status: string, result: object | null) =>
      pool.query(
        `INSERT INTO actions (id, conversation_id, turn, agent, tool, args, idempotency_key, status, rules, reasons, result, created_at, executed_at)
         VALUES ($1, 'c1', 1, 'orders', $2, $3, 'key-' || $1, $4, '{}', '{}', $5, $6, $7)`,
        [id, tool, args, status, result, at, result ? at : null],
      );
    await action("a1", "apply_store_credit", { order_id: "KE-1011", reason: "delay" }, "executed", { ok: true });
    await action("a2", "issue_refund", { order_id: "KE-1005" }, "executed", { ok: true });
    await action("a3", "issue_refund", { order_id: "KE-1015" }, "pending_approval", null);
    await pool.query(
      `INSERT INTO commerce.store_credits VALUES ('crd_1', 'cus_0009', 1000, 'delay', 'key-a1', $1, NULL)`,
      [at],
    );
    for (const [id, action_id] of [
      ["p2", "a2"],
      ["p3", "a3"],
    ])
      await pool.query(
        `INSERT INTO approvals (id, conversation_id, action_id, tool, args, amount_cents, reasons, requested_by, status, created_at, decided_at, reviewer)
         VALUES ($1, 'c1', $2, 'issue_refund', '{}', 1, '{}', 'returns', 'approved', $3, $3, 'lead-1')`,
        [id, action_id, at],
      );

    // Two units for 89.00 that cost 79.00 now: the difference was paid for both, then one came back.
    await pool.query("INSERT INTO commerce.products VALUES ('KE-AUD-200', 'Buds', 'audio', 7900, 30, false, 12)");
    await pool.query(`INSERT INTO commerce.orders VALUES ('KE-8001', 'cus_0009', 'delivered', $1, $1, $2, 17800)`, [
      at,
      JSON.stringify([{ sku: "KE-AUD-200", name: "Buds", qty: 2, unitPriceCents: 8_900 }]),
    ]);
    await pool.query("INSERT INTO commerce.payments VALUES ('pay_8001', 'KE-8001', 'card', NULL, 17800, 0, 2000, $1)", [
      at,
    ]);
    await pool.query(
      "INSERT INTO commerce.refunds VALUES ('rfd_8001', 'KE-8001', 2000, 'price_adjustment', 'key-8001', $1, NULL)",
      [at],
    );
    await pool.query(
      "INSERT INTO commerce.returns VALUES ('ret_8001_1', 'KE-8001', 'cus_0009', 'KE-AUD-200', 1, 'damaged', 'received', $1)",
      [at],
    );

    expect((await migrate(url)).length).toBeGreaterThanOrEqual(7);
    expect(await migrate(url)).toEqual([]);
    const commerce = new PostgresCommerceStore(pool);
    expect((await commerce.loadFacts("cus_0009")).credits).toEqual([expect.objectContaining({ orderId: "KE-1011" })]);
    const pay = (amountCents: number) =>
      commerce.issueRefund(
        { orderId: "KE-8001", amountCents, reason: "return", idempotencyKey: `r${amountCents}` },
        at,
      );
    await expect(pay(8_900)).rejects.toThrow(/79.00 USD/);
    await pay(7_900);
    expect(await commerce.listReturns({ orderId: "KE-8001" })).toEqual([
      expect.objectContaining({ status: "refunded", adjustedCents: 1_000 }),
    ]);
    // The refund that was approved but never paid is found; the finished one is left alone.
    const store = new PostgresSupportStore(pool);
    expect((await store.listUnsettledApprovals()).map((a) => a.id)).toEqual(["p3"]);
    expect(await store.listUnfinishedActions()).toEqual([]);
  });

  it("can be undone and applied again", async () => {
    await pool.query("DELETE FROM approvals");
    await pool.query("DELETE FROM actions");
    expect(await migrate(url, { direction: "down", count: 7 })).toHaveLength(7);
    expect(await migrate(url)).toHaveLength(7);
    await seedCommerce(pool, generateDataset({ businessDate: BUSINESS_DATE }));
  });
});
