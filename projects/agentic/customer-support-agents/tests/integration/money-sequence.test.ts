// Random sequences of returns, refunds, adjustments, credits and approvals on Postgres, with two services
// on their own connection pools as two replicas (see tests/money-sequence.ts). Uses its own database.
//
// Author: Animesh Kumar Dubey

import { afterAll, beforeAll, expect, it } from "vitest";
import type pg from "pg";
import { PostgresCommerceStore, seedCommerce } from "../../src/commerce/postgres.js";
import { createPool } from "../../src/db/pool.js";
import { migrate } from "../../src/db/migrate.js";
import { MemoryBus } from "../../src/events/bus.js";
import { PostgresSupportStore } from "../../src/store/postgres.js";
import { runMoneySequence } from "../money-sequence.js";
import { sequenceRig } from "../sequence-rig.js";
import { DATABASE_URL, postgresWorld, RUN } from "./env.js";

const name = `supportagents_seq_${RUN}`;
const url = Object.assign(new URL(DATABASE_URL), { pathname: `/${name}` }).toString();
let admin: pg.Pool;
let pools: [pg.Pool, pg.Pool];

beforeAll(async () => {
  admin = createPool(DATABASE_URL, { max: 1 });
  await admin.query(`CREATE DATABASE ${name}`);
  await migrate(url);
  pools = [createPool(url, { max: 4 }), createPool(url, { max: 4 })];
});
afterAll(async () => {
  await Promise.all((pools ?? []).map((p) => p.end()));
  await admin.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
  await admin.end();
});

it("pays what is owed, once, in random sequences", async () => {
  const seeds = Number(process.env.MONEY_SEQUENCES ?? 5);
  let refunds = 0;
  for (let seed = 1; seed <= seeds; seed++) {
    await pools[0].query("TRUNCATE conversations, audit_log, outbox CASCADE");
    await pools[0].query("UPDATE audit_head SET seq = 0, hash = $1", ["0".repeat(64)]);
    const rig = await sequenceRig(seed, async (dataset) => {
      await seedCommerce(pools[0], dataset);
      const deps = (p: pg.Pool) => ({ commerce: new PostgresCommerceStore(p), store: new PostgresSupportStore(p) });
      return { deps: [deps(pools[0]), deps(pools[1])], world: postgresWorld(pools[0]), bus: new MemoryBus("t.") };
    });
    refunds += (await runMoneySequence(seed, rig)).refunds;
    expect(await rig.store.verifyAudit()).toMatchObject({ ok: true });
  }
  expect(refunds).toBeGreaterThan(seeds);
}, 3_600_000);
