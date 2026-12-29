// Author: Animesh Kumar Dubey

/**
 * What every commerce store must hold to about money, run against the in-memory store (unit tests) and
 * the Postgres store (integration tests). `make` returns a store loaded with moneyDataset(), and the
 * hands of the warehouse and the price list.
 */
import { beforeEach, expect, it } from "vitest";
import type { CommerceStore, RefundInput } from "../src/commerce/types.js";
import type { OutsideWorld } from "./helpers.js";

const at = "2026-12-01T12:00:00.000Z";

export function commerceContract(make: () => Promise<{ store: CommerceStore; world: OutsideWorld }>): void {
  let store: CommerceStore;
  let world: OutsideWorld;
  let n = 0;
  beforeEach(async () => {
    ({ store, world } = await make());
  });
  const refund = (orderId: string, amountCents: number, reason: RefundInput["reason"], returnId?: string) =>
    store.issueRefund(
      { orderId, amountCents, reason, idempotencyKey: `contract-${++n}`, ...(returnId ? { returnId } : {}) },
      at,
    );
  const total = async (orderId: string) => (await store.listRefunds(orderId)).reduce((s, r) => s + r.amountCents, 0);
  const fulfilled = (all: PromiseSettledResult<unknown>[]) => all.filter((r) => r.status === "fulfilled").length;

  it("pays one duplicate charge once, however many conversations ask at the same time", async () => {
    const results = await Promise.allSettled([1, 2, 3].map(() => refund("KE-1008", 5_999, "duplicate_charge")));
    expect(fulfilled(results)).toBe(1);
    expect(await store.listRefunds("KE-1008")).toHaveLength(1);
    expect((await store.getPayment("KE-1008"))?.duplicateChargeCents).toBe(0);
  });

  it("answers a repeated key with the first refund", async () => {
    const input: RefundInput = {
      orderId: "KE-1008",
      amountCents: 5_999,
      reason: "duplicate_charge",
      idempotencyKey: "same",
    };
    const all = await Promise.all([1, 2, 3].map(() => store.issueRefund(input, at)));
    expect(new Set(all.map((r) => r.value.id)).size).toBe(1);
    expect(all.filter((r) => !r.replayed)).toHaveLength(1);
    expect(await store.findRefundByKey("same")).toMatchObject({ id: all[0]!.value.id });
    expect(await store.findRefundByKey("other")).toBeUndefined();
  });

  it("pays a price difference once, also when asked at the same time", async () => {
    const results = await Promise.allSettled([1, 2, 3].map(() => refund("KE-1020", 10_000, "price_adjustment")));
    expect(fulfilled(results)).toBe(1);
    await expect(refund("KE-1020", 1, "price_adjustment")).rejects.toThrow(/already refunded/);
    expect(await total("KE-1020")).toBe(10_000);
  });

  it("never refunds more than the order cost", async () => {
    await refund("KE-1024", 5_000, "goodwill");
    await expect(refund("KE-1024", 5_000, "goodwill")).rejects.toThrow(/only 39.00 USD/);
    expect((await store.getPayment("KE-1024"))?.refundedCents).toBe(5_000);
  });

  it("creates one return for one item, also when two conversations ask at the same time", async () => {
    const ask = (key: string) =>
      store.createReturn(
        { orderId: "KE-1001", customerId: "cus_0001", sku: "KE-AUD-100", qty: 1, reason: "changed_mind" },
        key,
        at,
      );
    const results = await Promise.allSettled([ask("a"), ask("b")]);
    expect(fulfilled(results)).toBe(1);
    expect(await store.listReturns({ orderId: "KE-1001" })).toHaveLength(1);
    expect((await store.findReturnByKey("a")) ?? (await store.findReturnByKey("b"))).toBeDefined();
  });

  it("lets a customer return each unit they bought, and no more", async () => {
    const ask = (key: string, qty = 1) =>
      store.createReturn(
        { orderId: "KE-9002", customerId: "cus_0022", sku: "KE-AUD-200", qty, reason: "changed_mind" },
        key,
        at,
      );
    await ask("u1");
    await expect(ask("u2", 2)).rejects.toThrow(/only 1 of KE-AUD-200/);
    await ask("u2");
    await expect(ask("u3")).rejects.toThrow(/already exists/);
    expect(await store.listReturns({ orderId: "KE-9002" })).toHaveLength(2);
  });

  it("closes both returns when one refund pays for both", async () => {
    await refund("KE-9001", 20_899, "return");
    await expect(refund("KE-9001", 5_999, "return")).rejects.toThrow(/no return for this order/);
    expect(await total("KE-9001")).toBe(20_899);
  });

  it("closes the return that a refund pays for, not the oldest one", async () => {
    await refund("KE-9001", 5_999, "return");
    const open = (await store.listReturns({ orderId: "KE-9001" })).filter((r) => r.status === "received");
    expect(open.map((r) => r.sku)).toEqual(["KE-AUD-100"]);
    await refund("KE-9001", 14_900, "return", open[0]!.id);
    expect(await total("KE-9001")).toBe(20_899);
  });

  it("asks which return an ambiguous amount is for", async () => {
    await expect(refund("KE-9001", 1_000, "return")).rejects.toThrow(/return_id/);
    await expect(refund("KE-9001", 5_999, "return", "ret_1005_1")).rejects.toThrow(/not a received return/);
    await expect(refund("KE-9001", 1_000, "return", "ret_9001_2")).rejects.toThrow(/in full.*ret_9001_2: 59.99 USD/);
    await refund("KE-9001", 5_999, "return", "ret_9001_2");
    expect(await store.listReturns({ orderId: "KE-9001" })).toContainEqual(
      expect.objectContaining({ id: "ret_9001_2", status: "refunded" }),
    );
  });

  it("refunds a return in full or not at all, so none is paid twice and none is left unpaid", async () => {
    await refund("KE-9001", 5_999, "return");
    // The same request again is not for the return that is still open, and a part does not close that one.
    await expect(refund("KE-9001", 5_999, "return")).rejects.toThrow(/in full.*ret_9001_1: 149.00 USD/);
    await expect(refund("KE-9001", 5_999, "return", "ret_9001_1")).rejects.toThrow(/in full/);
    await refund("KE-9001", 14_900, "return", "ret_9001_1");
    expect(await total("KE-9001")).toBe(20_899);
  });

  it("refunds a return with what is left of the order when that is less", async () => {
    await refund("KE-9001", 10_000, "goodwill");
    await refund("KE-9001", 14_900, "return", "ret_9001_1");
    await expect(refund("KE-9001", 5_999, "return")).rejects.toThrow(/ret_9001_2: 48.99 USD/);
    await refund("KE-9001", 4_899, "return", "ret_9001_2");
    expect(await total("KE-9001")).toBe(29_799);
    await expect(refund("KE-9001", 1, "return")).rejects.toThrow(/no return for this order/);
  });

  /** Units of KE-9004: three for 89.00 each, one of them in a return that has no recorded share. */
  const sendBack = async (qty: number, key: string) => {
    const { value } = await store.createReturn(
      { orderId: "KE-9004", customerId: "cus_0022", sku: "KE-AUD-200", qty, reason: "changed_mind" },
      key,
      at,
    );
    await world.setReturn(value.id, "received");
    return value.id;
  };

  it("takes a price adjustment off the units it was paid for, whatever was returned before", async () => {
    await world.setPrice("KE-AUD-200", 5_900);
    // The first return came before the adjustment: its unit got nothing and is worth its full price.
    await refund("KE-9004", 6_000, "price_adjustment");
    await expect(refund("KE-9004", 6_900, "return", "ret_9004_1")).rejects.toThrow(/ret_9004_1: 89.00 USD/);
    await refund("KE-9004", 8_900, "return", "ret_9004_1");
    const second = await sendBack(1, "s2");
    await expect(refund("KE-9004", 8_900, "return", second)).rejects.toThrow(/59.00 USD/);
    await refund("KE-9004", 5_900, "return", second);
    await refund("KE-9004", 5_900, "return", await sendBack(1, "s3"));
    expect(await total("KE-9004")).toBe(3 * 8_900);
  });

  it("still pays the unit that was kept when the price falls again after a return", async () => {
    await refund("KE-9004", 8_900, "return", "ret_9004_1");
    await world.setPrice("KE-AUD-200", 7_900);
    await refund("KE-9004", 2_000, "price_adjustment");
    await refund("KE-9004", 7_900, "return", await sendBack(1, "s2"));
    await world.setPrice("KE-AUD-200", 6_900);
    await expect(refund("KE-9004", 1_001, "price_adjustment")).rejects.toThrow(/price difference is 10.00 USD/);
    await refund("KE-9004", 1_000, "price_adjustment");
    expect(await total("KE-9004")).toBe(2 * 8_900 + 2_000);
  });

  it("gives a rejected return's units back what they had", async () => {
    await world.setPrice("KE-AUD-200", 7_900);
    await refund("KE-9004", 2_000, "price_adjustment");
    await world.setReturn(await sendBack(2, "s2"), "rejected");
    await expect(refund("KE-9004", 1, "price_adjustment")).rejects.toThrow(/already refunded/);
    await world.setReturn("ret_9004_1", "rejected");
    await refund("KE-9004", 1_000, "price_adjustment");
    await refund("KE-9004", 3 * 7_900, "return", await sendBack(3, "s3"));
    expect(await total("KE-9004")).toBe(3 * 8_900);
  });

  it("gives no price adjustment for a final-sale item", async () => {
    await expect(refund("KE-9003", 5_000, "price_adjustment")).rejects.toThrow(/price difference is 20.00 USD/);
    expect((await refund("KE-9003", 2_000, "price_adjustment")).value.items).toEqual({ "KE-AUD-100": 2_000 });
  });

  it("refunds a returned item at the price that was left after a price adjustment", async () => {
    await refund("KE-9003", 2_000, "price_adjustment");
    const facts = await store.loadFacts("cus_0022", "KE-9003");
    expect(facts.refunds).toEqual([expect.objectContaining({ items: { "KE-AUD-100": 2_000 } })]);
    const { value } = await store.createReturn(
      { orderId: "KE-9003", customerId: "cus_0022", sku: "KE-AUD-100", qty: 1, reason: "changed_mind" },
      "r1",
      at,
    );
    // Nothing more to adjust for a unit that goes back.
    await expect(refund("KE-9003", 1, "price_adjustment")).rejects.toThrow(/already refunded/);
    await expect(refund("KE-9003", 14_900, "return", value.id)).rejects.toThrow(/received/);
  });

  it("gives one credit for the delay of an order", async () => {
    const credit = (key: string, reason: "delay" | "goodwill" = "delay") =>
      store.applyStoreCredit(
        { customerId: "cus_0009", orderId: "KE-1011", amountCents: 1_000, reason, idempotencyKey: key },
        at,
      );
    const results = await Promise.allSettled([credit("d1"), credit("d2"), credit("d3")]);
    expect(fulfilled(results)).toBe(1);
    expect((await store.getCustomer("cus_0009"))?.storeCreditCents).toBe(1_000);
    await credit("g1", "goodwill");
    const facts = await store.loadFacts("cus_0009");
    expect(facts.credits.map((c) => c.reason).sort()).toEqual(["delay", "goodwill"]);
    expect(facts.credits.every((c) => c.orderId === "KE-1011")).toBe(true);
    expect(await store.findCreditByKey("g1")).toMatchObject({ amountCents: 1_000 });
  });

  it("writes nothing when the caller's own check refuses, with the facts under the lock", async () => {
    let seen: number | undefined;
    await expect(
      store.issueRefund(
        { orderId: "KE-1008", amountCents: 5_999, reason: "duplicate_charge", idempotencyKey: "guarded" },
        at,
        (facts) => {
          seen = facts.payment?.duplicateChargeCents;
          throw new Error("not today");
        },
      ),
    ).rejects.toThrow("not today");
    expect(seen).toBe(5_999);
    expect(await store.listRefunds("KE-1008")).toHaveLength(0);
    expect((await store.getPayment("KE-1008"))?.duplicateChargeCents).toBe(5_999);
  });
}
