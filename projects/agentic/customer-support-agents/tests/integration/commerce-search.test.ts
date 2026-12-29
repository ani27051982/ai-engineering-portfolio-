// Integration tests for the Postgres commerce store and the pgvector help
// centre search.
//
// Author: Animesh Kumar Dubey

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type pg from "pg";
import { PostgresCommerceStore, seedCommerce } from "../../src/commerce/postgres.js";
import { PostgresHelpCenter } from "../../src/helpcenter/postgres.js";
import { MemoryHelpCenter } from "../../src/helpcenter/search.js";
import { PostgresCustomerMemory } from "../../src/agents/memory.js";
import { commerceContract } from "../commerce-contract.js";
import { moneyDataset } from "../helpers.js";
import { RUN, embedder, postgresWorld, prepareDatabase } from "./env.js";

let pool: pg.Pool;
let commerce: PostgresCommerceStore;
const at = "2026-12-01T12:00:00.000Z";

beforeAll(async () => {
  pool = await prepareDatabase();
  commerce = new PostgresCommerceStore(pool);
});
afterAll(async () => {
  await pool.query("DELETE FROM customer_memory WHERE customer_id LIKE $1", [`cus_it${RUN}%`]);
  await pool.end();
});

describe("Postgres commerce store", () => {
  it("serves the seeded customers, orders, shipments and payments", async () => {
    const sofia = await commerce.findCustomerByEmail("SOFIA.ROSSI@example.org");
    expect(sofia).toMatchObject({ id: "cus_0003", tier: "vip", postcode: "10003" });
    expect((await commerce.listOrders("cus_0003")).map((o) => o.id)).toContain("KE-1005");
    expect(await commerce.getShipment("KE-1007")).toMatchObject({ status: "lost" });
    expect((await commerce.getPayment("KE-1008"))?.duplicateChargeCents).toBeGreaterThan(0);
    expect(await commerce.listReturns({ orderId: "KE-1005" })).toEqual([
      expect.objectContaining({ status: "received" }),
    ]);
  });

  it("creates a return once per idempotency key, even when two requests race", async () => {
    const input = {
      orderId: "KE-1010",
      customerId: "cus_0008",
      sku: "KE-AUD-200",
      qty: 1,
      reason: "changed_mind" as const,
    };
    const [a, b] = await Promise.all([
      commerce.createReturn(input, `it${RUN}-ret`, at),
      commerce.createReturn(input, `it${RUN}-ret`, at),
    ]);
    expect(a.value.id).toBe(b.value.id);
    expect([a.replayed, b.replayed].sort()).toEqual([false, true]);
    expect((await commerce.listReturns({ orderId: "KE-1010" })).filter((r) => r.status !== "received")).toHaveLength(1);
  });

  it("refunds a duplicate charge once and reduces the duplicate amount", async () => {
    const before = (await commerce.getPayment("KE-1008"))!.duplicateChargeCents;
    const input = {
      orderId: "KE-1008",
      amountCents: before,
      reason: "duplicate_charge" as const,
      idempotencyKey: `it${RUN}-dup`,
    };
    const results = await Promise.all([1, 2, 3].map(() => commerce.issueRefund(input, at)));
    expect(new Set(results.map((r) => r.value.id)).size).toBe(1);
    expect(results.filter((r) => !r.replayed)).toHaveLength(1);
    expect((await commerce.getPayment("KE-1008"))!.duplicateChargeCents).toBe(0);
    expect(await commerce.listRefunds("KE-1008")).toHaveLength(1);
  });

  it("applies store credit to the balance once", async () => {
    const before = (await commerce.getCustomer("cus_0002"))!.storeCreditCents;
    const input = {
      customerId: "cus_0002",
      amountCents: 1_500,
      reason: "delay" as const,
      idempotencyKey: `it${RUN}-credit`,
    };
    await commerce.applyStoreCredit(input, at);
    expect((await commerce.applyStoreCredit(input, at)).replayed).toBe(true);
    expect((await commerce.getCustomer("cus_0002"))!.storeCreditCents).toBe(before + 1_500);
  });
});

describe("Postgres commerce store, money rules", () => {
  commerceContract(async () => {
    await seedCommerce(pool, moneyDataset());
    return { store: commerce, world: postgresWorld(pool) };
  });

  it("makes a second connection wait for the customer's lock, then decides on what the first one wrote", async () => {
    await seedCommerce(pool, moneyDataset());
    const other = await pool.connect();
    try {
      await other.query("BEGIN");
      await other.query("SELECT 1 FROM commerce.customers WHERE id = 'cus_0006' FOR NO KEY UPDATE");
      let settled = false;
      const refund = commerce
        .issueRefund({ orderId: "KE-1008", amountCents: 5_999, reason: "duplicate_charge", idempotencyKey: "late" }, at)
        .finally(() => (settled = true));
      const outcome = expect(refund).rejects.toThrow(/no duplicate capture/);
      await new Promise((r) => setTimeout(r, 200));
      expect(settled).toBe(false);
      await other.query("UPDATE commerce.payments SET duplicate_charge_cents = 0 WHERE order_id = 'KE-1008'");
      await other.query("COMMIT");
      await outcome;
    } finally {
      other.release();
    }
    expect(await commerce.listRefunds("KE-1008")).toHaveLength(0);
  });

  it("splits a price adjustment of the previous version over the items when it reads it", async () => {
    await seedCommerce(pool, moneyDataset());
    await pool.query(
      `INSERT INTO commerce.refunds (id, order_id, amount_cents, reason, idempotency_key, created_at)
       VALUES ('rfd_old', 'KE-9003', 2000, 'price_adjustment', 'old', $1)`,
      [at],
    );
    await pool.query(
      `INSERT INTO commerce.returns (id, order_id, customer_id, sku, qty, reason, status, created_at)
       VALUES ('ret_old', 'KE-9003', 'cus_0022', 'KE-AUD-100', 1, 'changed_mind', 'received', $1)`,
      [at],
    );
    const pay = (amountCents: number) =>
      commerce.issueRefund(
        { orderId: "KE-9003", amountCents, reason: "return", idempotencyKey: `p${amountCents}` },
        at,
      );
    await expect(pay(16_900)).rejects.toThrow(/ret_old: 149.00 USD/);
    expect((await pay(14_900)).replayed).toBe(false);
  });
});

describe("pgvector help centre", () => {
  it.each([
    ["My Strata 14 laptop will not charge", "man-ke-lap-100"],
    ["Does the Hearth thermostat need a C wire?", "man-ke-sh-100"],
    ["I was charged twice", "hc-duplicate-charges"],
    ["how long do refunds take to show up", "hc-refund-timing"],
  ])("finds the right article for %s", async (query, prefix) => {
    const hits = await new PostgresHelpCenter(pool, embedder).search(query, 4);
    expect(hits.some((h) => h.articleId.startsWith(prefix))).toBe(true);
    expect(hits[0]).toMatchObject({ score: expect.any(Number) });
  });

  it("indexes every chunk and agrees with the in-memory index on the top article", async () => {
    const pg = new PostgresHelpCenter(pool, embedder);
    const mem = await MemoryHelpCenter.build(embedder);
    expect(await pg.size()).toBe(await mem.size());
    const q = "Lumen TV says no signal on HDMI";
    expect((await pg.search(q, 1))[0]?.articleId).toBe((await mem.search(q, 1))[0]?.articleId);
    const { rows } = await pool.query<{ n: string }>(
      "SELECT count(*) n FROM pg_indexes WHERE tablename = 'help_chunks' AND (indexdef LIKE '%hnsw%' OR indexdef LIKE '%gin%')",
    );
    expect(Number(rows[0]!.n)).toBe(2);
  });

  it("recalls long-term customer memory by similarity, per customer", async () => {
    const memory = new PostgresCustomerMemory(pool, embedder);
    const id = `cus_it${RUN}`;
    await memory.remember({
      customerId: id,
      kind: "preference",
      text: "Prefers store credit over card refunds",
      createdAt: at,
    });
    await memory.remember({
      customerId: id,
      kind: "prior_issue",
      text: "Laptop charger failed in October",
      createdAt: at,
    });
    await memory.remember({
      customerId: `${id}x`,
      kind: "prior_issue",
      text: "Laptop charger failed too",
      createdAt: at,
    });
    const notes = await memory.recall(id, "laptop charger problem", 1);
    expect(notes).toEqual([expect.objectContaining({ customerId: id, kind: "prior_issue" })]);
    expect(await memory.recall(id, "anything", 5)).toHaveLength(2);
  });
});
