// Author: Animesh Kumar Dubey

/**
 * Random sequences of everything that moves money: returns of several units, refunds, price
 * adjustments, duplicate charges, lost parcels and credits, asked for in parallel conversations on two
 * services that share one store, with rejected and late approvals, repeated requests, price changes
 * and calls that fail before or after they were written. At the end everything still owed is asked
 * for. Then the amounts must match a bill that this file works out by itself, without the rules in
 * src/commerce/ledger.ts: never more than that (overpaid), and never less (refused what was owed).
 */
import { nullSink } from "../src/agents/events.js";
import type { CommerceStore, Customer, Dataset, Order, Product, ReturnRecord } from "../src/commerce/types.js";
import { receivedReturns } from "../src/commerce/ledger.js";
import type { ChatModel, ModelRequest, ModelResponse, ToolCall } from "../src/llm/types.js";
import type { SupportService } from "../src/service.js";
import type { SupportStore } from "../src/store/types.js";
import type { ManualClock } from "../src/util/clock.js";
import { Prng } from "../src/util/prng.js";
import { BUSINESS_DATE, type OutsideWorld } from "./helpers.js";

const DAY = 86_400_000;
const daysAgo = (n: number) => new Date(Date.parse(BUSINESS_DATE) - n * DAY).toISOString();

/** Two customers, each with a delivered order of several units, a lost parcel and a delayed one. */
export function sequenceDataset(rng: Prng): Dataset {
  const d: Dataset = {
    businessDate: BUSINESS_DATE,
    customers: [],
    products: [],
    orders: [],
    shipments: [],
    payments: [],
    returns: [],
    refunds: [],
  };
  for (let i = 1; i <= 4; i++)
    d.products.push({
      sku: `KE-SEQ-00${i}`,
      name: `Item ${i}`,
      category: "accessory",
      priceCents: rng.int(500, 30_000),
      returnWindowDays: 60,
      finalSale: i === 4,
      warrantyMonths: 12,
    });
  for (let c = 1; c <= 2; c++) {
    d.customers.push({
      id: `cus_seq${c}`,
      name: `Customer ${c}`,
      email: `seq${c}@example.com`,
      postcode: "12345",
      phone: "+1 555 0100",
      tier: rng.pick(["standard", "plus", "vip"] as const),
      fraudFlag: false,
      storeCreditCents: 0,
      preferredLanguage: "en",
      createdAt: daysAgo(100),
    });
    for (const kind of ["delivered", "lost", "delayed"] as const) {
      const id = `KE-7${c}${["delivered", "lost", "delayed"].indexOf(kind)}0`;
      const skus = d.products.filter(() => rng.chance(0.6));
      const items = (skus.length ? skus : [d.products[0]!]).map((p) => ({
        sku: p.sku,
        name: p.name,
        qty: kind === "delivered" ? rng.int(1, 4) : 1,
        unitPriceCents: p.priceCents,
      }));
      const totalCents = items.reduce((s, i) => s + i.qty * i.unitPriceCents, 0);
      d.orders.push({
        id,
        customerId: `cus_seq${c}`,
        status: kind === "delivered" ? "delivered" : "shipped",
        placedAt: daysAgo(3),
        ...(kind === "delivered" ? { deliveredAt: daysAgo(1) } : {}),
        items,
        totalCents,
      });
      d.payments.push({
        id: `pay_${id}`,
        orderId: id,
        method: "card",
        amountCents: totalCents,
        duplicateChargeCents: rng.chance(0.4) ? totalCents : 0,
        refundedCents: 0,
        capturedAt: daysAgo(3),
      });
      d.shipments.push({
        id: `shp_${id}`,
        orderId: id,
        carrier: "Carrier",
        trackingNumber: id,
        status: kind,
        events: [],
      });
      // As the version before this one left it: a return without a recorded share of adjustments.
      if (kind === "delivered" && !d.products.find((p) => p.sku === items[0]!.sku)!.finalSale && rng.chance(0.5))
        d.returns.push({
          id: `ret_${id.slice(3)}_seed`,
          orderId: id,
          customerId: `cus_seq${c}`,
          sku: items[0]!.sku,
          qty: 1,
          reason: "changed_mind",
          status: "received",
          createdAt: daysAgo(1),
        });
    }
  }
  return d;
}

/** Proposes exactly the tool call written in the customer's message, after verifying the customer. */
export class PlanModel implements ChatModel {
  readonly provider = "plan";
  readonly model = "plan";
  readonly isStandIn = true;
  async complete(req: ModelRequest): Promise<ModelResponse> {
    const usage = { inputTokens: 1, outputTokens: 1 };
    const say = (value: unknown): ModelResponse => ({ text: JSON.stringify(value), toolCalls: [], usage });
    if (req.agent === "supervisor") {
      const { customer_message } = JSON.parse((req.messages[0] as { content: string }).content) as Record<
        string,
        string
      >;
      const route = customer_message!.includes('"create_return"') ? "returns" : "billing";
      return say({ intent: "billing", route, language: "en", sentiment: "neutral", confidence: 1 });
    }
    if (req.messages.some((m) => m.role === "tool")) return say({ reply: "Done.", status: "resolved" });
    const asked = req.messages.filter((m) => m.role === "user").at(-1)!.content;
    const text = JSON.parse(asked.split("\n")[1]!) as string;
    const [email, tool, args] = JSON.parse(text) as [string, string, unknown];
    const toolCalls: ToolCall[] = [
      { id: "v", name: "verify_customer", arguments: { email, postcode: "12345" } },
      { id: "a", name: tool, arguments: args },
    ];
    return { toolCalls, usage };
  }
}

/** Makes calls of a store fail: before they ran, or after they were written. */
export function faulty<T extends object>(target: T, faults: { rate: number; rng: Prng }, methods: string[]): T {
  return new Proxy(target, {
    get(t, name) {
      const f = (t as Record<string | symbol, unknown>)[name];
      if (typeof f !== "function") return f;
      const call = f.bind(t) as (...args: unknown[]) => Promise<unknown>;
      if (!methods.includes(String(name))) return call;
      return async (...args: unknown[]) => {
        const roll = faults.rng.next();
        if (roll < faults.rate / 2) throw new Error("connection terminated before the call");
        const out = await call(...args);
        if (roll < faults.rate) throw new Error("connection terminated after the call");
        return out;
      };
    },
  });
}
export const FAULTY_COMMERCE = ["createReturn", "issueRefund", "applyStoreCredit", "findRefundByKey"];
export const FAULTY_STORE = [
  "recordAction",
  "updateAction",
  "completeAction",
  "createApproval",
  "settleApproval",
  "saveCheckpoint",
  "addMessage",
  "saveConversation",
];

export interface SequenceRig {
  dataset: Dataset;
  /** Two services on the same stores, as two replicas. */
  services: [SupportService, SupportService];
  commerce: CommerceStore;
  store: SupportStore;
  world: OutsideWorld;
  clock: ManualClock;
  faults: { rate: number; rng: Prng };
}

type Request = { customer: Customer; tool: string; args: Record<string, unknown> };

export interface SequenceSummary {
  refunds: number;
  returned: number;
  adjusted: number;
  approvals: number;
  interrupted: number;
}

export async function runMoneySequence(seed: number, rig: SequenceRig, steps = 14): Promise<SequenceSummary> {
  const rng = new Prng(seed);
  const { dataset, commerce, store, world, clock, services, faults } = rig;
  const falling = rng.chance(0.6); // prices only fall: then the bill is exact
  const price = new Map(dataset.products.map((p) => [p.sku, p.priceCents]));
  const mostDrop = new Map<string, number>(); // order and sku -> largest price drop so far
  const delivered = dataset.orders.filter((o) => o.status === "delivered");
  const product = (sku: string): Product => dataset.products.find((p) => p.sku === sku)!;
  const customerOf = (o: Order) => dataset.customers.find((c) => c.id === o.customerId)!;
  const drop = (o: Order, sku: string) =>
    product(sku).finalSale ? 0 : Math.max(o.items.find((i) => i.sku === sku)!.unitPriceCents - price.get(sku)!, 0);
  const history: Request[] = [];
  const open: { conversation: string; message: string }[] = [];
  let interrupted = 0;
  const service = () => rng.pick(services);
  const fail = (what: string): never => {
    throw new Error(`seed ${seed}: ${what}`);
  };

  /** One customer message in a new conversation. */
  async function ask(r: Request): Promise<string> {
    history.push(r);
    const s = service();
    const conv = await services[0].createConversation();
    const { message } = await s.receiveMessage(conv.id, JSON.stringify([r.customer.email, r.tool, r.args]));
    const crash = faults.rate > 0 && rng.chance(0.15) ? { crashAfterCheckpoints: rng.int(1, 6) } : {};
    await s.handleMessage(conv.id, message.id, nullSink, crash).catch(() => {
      interrupted += 1;
      open.push({ conversation: conv.id, message: message.id });
    });
    return conv.id;
  }

  async function proposal(): Promise<Request | undefined> {
    const o = rng.chance(0.75) ? rng.pick(delivered) : rng.pick(dataset.orders);
    const customer = customerOf(o);
    const refund = (amount: number, reason: string, more: object = {}): Request | undefined =>
      amount > 0
        ? { customer, tool: "issue_refund", args: { order_id: o.id, amount_cents: amount, reason, ...more } }
        : undefined;
    const roll = rng.next();
    if (roll < 0.1 && history.length) return rng.pick(history);
    if (roll < 0.35) {
      const i = rng.pick(o.items);
      return {
        customer,
        tool: "create_return",
        args: { order_id: o.id, sku: i.sku, qty: rng.int(1, i.qty), reason: "changed_mind" },
      };
    }
    const facts = await commerce.loadFacts(customer.id, o.id);
    if (roll < 0.6) {
      const due = receivedReturns({ ...facts, order: facts.order! });
      const all = due.reduce((s, r) => s + r.valueCents, 0);
      const one = due.length ? rng.pick(due) : undefined;
      const amount = rng.pick([one?.valueCents ?? 1, one?.valueCents ?? 1, all, Math.ceil(all / 2), all + 1]);
      return refund(amount, "return", one && rng.chance(0.6) ? { return_id: one.record.id } : {});
    }
    if (roll < 0.8) {
      const i = rng.pick(o.items);
      const units = rng.int(1, i.qty);
      return refund(rng.pick([units * drop(o, i.sku), Math.floor(drop(o, i.sku) / 3)]), "price_adjustment");
    }
    if (roll < 0.86) return refund(rng.pick([facts.payment!.amountCents, rng.int(1, 9_000)]), "duplicate_charge");
    if (roll < 0.92) return refund(rng.pick([facts.payment!.amountCents, rng.int(1, 9_000)]), "lost_package");
    if (roll < 0.95) return refund(rng.int(1, 1_500), "goodwill");
    const reason = rng.pick(["delay", "goodwill", "service_failure"]);
    const amount_cents = reason === "delay" ? rng.pick([1_000, 30_000]) : rng.int(1, 1_500);
    return { customer, tool: "apply_store_credit", args: { order_id: o.id, amount_cents, reason } };
  }

  async function outside(): Promise<void> {
    for (const o of dataset.orders)
      for (const i of o.items) {
        const key = `${o.id} ${i.sku}`;
        mostDrop.set(key, Math.max(mostDrop.get(key) ?? 0, drop(o, i.sku)));
      }
    if (rng.chance(0.4)) {
      const p = rng.pick(dataset.products);
      const now = price.get(p.sku)!;
      const next = falling ? now - rng.int(0, Math.floor(now / 4)) : rng.int(400, 32_000);
      price.set(p.sku, next);
      await world.setPrice(p.sku, next);
    }
    for (const o of dataset.orders)
      for (const i of o.items) {
        const key = `${o.id} ${i.sku}`;
        mostDrop.set(key, Math.max(mostDrop.get(key) ?? 0, drop(o, i.sku)));
      }
    for (const o of delivered)
      for (const r of await commerce.listReturns({ orderId: o.id }))
        if (r.status === "label_sent" && rng.chance(0.6))
          await world.setReturn(r.id, rng.chance(0.75) ? "received" : "rejected");
    clock.advance(rng.int(0, 120) * 60_000);
  }

  async function decide(): Promise<void> {
    const pending = await store.listApprovals({ status: "pending" });
    if (!pending.length) return;
    const a = rng.pick(pending);
    const decision = rng.chance(0.75) ? "approve" : "reject";
    const twice = rng.chance(0.3) ? 2 : 1;
    await Promise.allSettled(
      Array.from({ length: twice }, (_, i) => services[i]!.decideApproval(a.id, decision, "lead-1")),
    );
  }

  for (let step = 0; step < steps; step++) {
    await outside();
    const batch: (() => Promise<unknown>)[] = [];
    for (let i = rng.int(1, 4); i > 0; i--) {
      const roll = rng.next();
      if (roll < 0.72) {
        const r = await proposal();
        if (!r) continue;
        batch.push(() => ask(r));
        if (rng.chance(0.25)) batch.push(() => ask(r)); // the same request, at the same time
      } else if (roll < 0.9) batch.push(decide);
      else if (roll < 0.95) batch.push(() => service().maintain());
      else if (open.length) {
        const m = rng.pick(open); // delivered again
        batch.push(() => service().handleMessage(m.conversation, m.message, nullSink));
      }
    }
    await Promise.allSettled(batch.map((start) => start()));
  }

  // Everything heals, and what was interrupted is finished.
  faults.rate = 0;
  for (const s of services) await s.resumeInterrupted(nullSink);
  for (const s of services) await s.maintain();
  /** Asks, approves if needed, and returns the reasons of a refusal. */
  async function settle(r: Request): Promise<string | undefined> {
    const conversationId = await ask(r);
    for (const a of await store.listApprovals({ conversationId, status: "pending" })) {
      const { approval } = await services[1].decideApproval(a.id, "approve", "lead-1");
      if (approval.failure) return approval.failure;
    }
    const [action] = await store.listActions({ conversationId });
    return action!.status === "executed" ? undefined : action!.reasons.join("; ");
  }
  for (const a of await store.listApprovals({ status: "pending" })) {
    await services[0].decideApproval(a.id, "approve", "lead-1");
  }
  const priceDifference = (reason = "") => {
    const m = /price difference is (\d+)\.(\d\d) USD/.exec(reason);
    return m ? Number(m[1]) * 100 + Number(m[2]) : 0;
  };
  for (const o of dataset.orders) {
    const customer = customerOf(o);
    const refund = (amount: number, reason: string, more: object = {}): Request => ({
      customer,
      tool: "issue_refund",
      args: { order_id: o.id, amount_cents: amount, reason, ...more },
    });
    const left = async () => {
      const p = (await commerce.getPayment(o.id))!;
      return { order: p.amountCents - p.refundedCents, duplicate: p.duplicateChargeCents };
    };
    for (const r of await commerce.listReturns({ orderId: o.id }))
      if (r.status === "label_sent") await world.setReturn(r.id, "received");
    if (!o.id.endsWith("10")) {
      // The customer asks for the highest amount; the refusal names what is owed.
      const why = await settle(refund(o.totalCents * 10, "price_adjustment"));
      const owed = Math.min(priceDifference(why), (await left()).order);
      if (owed > 0) {
        const refused = await settle(refund(owed, "price_adjustment"));
        if (refused) fail(`${o.id}: adjustment of ${owed} refused: ${refused}`);
      }
      for (const { id, status } of await commerce.listReturns({ orderId: o.id })) {
        if (status !== "received") continue;
        // What list_returns offers for it.
        const facts = await commerce.loadFacts(customer.id, o.id);
        const offer = receivedReturns({ ...facts, order: facts.order! }).find((r) => r.record.id === id);
        const due = Math.min(offer?.valueCents ?? 0, (await left()).order);
        const refused = due > 0 ? await settle(refund(due, "return", { return_id: id })) : undefined;
        if (refused) fail(`${o.id}: return ${id} of ${due} refused: ${refused}`);
      }
    }
    if (o.id.endsWith("10") && (await left()).order > 0) {
      const refused = await settle(refund((await left()).order, "lost_package"));
      if (refused) fail(`${o.id}: lost parcel refused: ${refused}`);
    }
    if ((await left()).duplicate > 0) {
      const refused = await settle(refund((await left()).duplicate, "duplicate_charge"));
      if (refused) fail(`${o.id}: duplicate charge refused: ${refused}`);
    }
    if (o.id.endsWith("20"))
      await settle({
        customer,
        tool: "apply_store_credit",
        args: { order_id: o.id, amount_cents: 1_000, reason: "delay" },
      });
  }

  await check();
  return summary();

  /** The bill, from the orders and prices alone, against what was paid. */
  async function check(): Promise<void> {
    for (const o of dataset.orders) {
      const refunds = await commerce.listRefunds(o.id);
      const sum = (reason: (r: string) => boolean) =>
        refunds.filter((r) => reason(r.reason)).reduce((s, r) => s + r.amountCents, 0);
      const payment = (await commerce.getPayment(o.id))!;
      const paid = sum((r) => r !== "duplicate_charge");
      const start = dataset.payments.find((p) => p.orderId === o.id)!;
      if (paid !== payment.refundedCents) fail(`${o.id}: balance ${payment.refundedCents}, refunds ${paid}`);
      if (sum((r) => r === "duplicate_charge") !== start.duplicateChargeCents)
        fail(`${o.id}: duplicate of ${start.duplicateChargeCents} paid ${sum((r) => r === "duplicate_charge")}`);
      const cap = services[0].d.settings.policy.refundCapCents[customerOf(o).tier];
      const alone = refunds.filter((r) => !r.approvedBy).reduce((s, r) => s + r.amountCents, 0);
      if (alone > cap) fail(`${o.id}: ${alone} refunded without approval, the cap is ${cap}`);
      const returns = await commerce.listReturns({ orderId: o.id });
      let least = sum((r) => r === "goodwill");
      let most = least;
      if (o.id.endsWith("10")) least = most = o.totalCents;
      for (const i of o.id.endsWith("10") ? [] : o.items) {
        const units = (status: (r: ReturnRecord) => boolean) =>
          returns.filter((r) => r.sku === i.sku && status(r)).reduce((n, r) => n + r.qty, 0);
        const back = units((r) => r.status === "refunded" || r.status === "received");
        if (back > i.qty) fail(`${o.id}: ${back} of ${i.qty} ${i.sku} returned`);
        const kept = i.qty - back;
        least += back * i.unitPriceCents + kept * drop(o, i.sku);
        most += back * i.unitPriceCents + kept * mostDrop.get(`${o.id} ${i.sku}`)!;
      }
      least = Math.min(least, o.totalCents);
      most = Math.min(most, o.totalCents);
      if (falling && least !== most) fail("the test's own bill is not exact");
      if (paid > most) fail(`${o.id}: overpaid, ${paid} of ${most}`);
      if (paid < least) fail(`${o.id}: ${paid} paid, ${least} owed`);
      if (paid < o.totalCents && returns.some((r) => r.status === "received"))
        fail(`${o.id}: a received return is still unpaid`);
    }
    for (const c of dataset.customers) {
      const { credits, goodwillRefunds, customer } = await commerce.loadFacts(c.id);
      const total = (list: { amountCents: number }[]) => list.reduce((s, x) => s + x.amountCents, 0);
      if (total(credits) !== customer!.storeCreditCents) fail(`${c.id}: credit balance`);
      const goodwill = total(credits.filter((x) => x.reason !== "delay")) + total(goodwillRefunds);
      if (goodwill > services[0].d.settings.policy.goodwillMaxCents) fail(`${c.id}: goodwill of ${goodwill}`);
      const late = dataset.orders.find((o) => o.customerId === c.id && o.id.endsWith("20"))!;
      const delays = credits.filter((x) => x.reason === "delay" && x.orderId === late.id);
      if (delays.length !== 1) fail(`${late.id}: ${delays.length} credits for one delay`);
    }
    // Every payment has one executed action, one audit entry, and nothing is left half done.
    const written = new Set<string>();
    for (const o of dataset.orders) for (const r of await commerce.listRefunds(o.id)) written.add(r.idempotencyKey);
    for (const c of dataset.customers)
      for (const x of (await commerce.loadFacts(c.id)).credits) written.add(x.idempotencyKey);
    const actions = (await store.listActions({ limit: 100_000 })).filter((a) => a.tool !== "create_return");
    const executed = actions.filter((a) => a.status === "executed");
    const audited = (await store.listAudit({ limit: 1_000_000 })).filter((e) => e.event === "action.executed");
    for (const a of executed) {
      if (!written.delete(a.idempotencyKey)) fail(`${a.id} is executed, but nothing was paid`);
      const n = audited.filter((e) => e.data.action_id === a.id).length;
      if (n !== 1) fail(`${a.id} has ${n} audit entries`);
    }
    if (written.size) fail(`paid without a record: ${[...written].join()}`);
    if ((await store.listUnfinishedActions()).length) fail("an action is unfinished");
    if ((await store.listUnsettledApprovals()).length) fail("an approval is unsettled");
  }

  async function summary(): Promise<SequenceSummary> {
    const refunds = (await Promise.all(dataset.orders.map((o) => commerce.listRefunds(o.id)))).flat();
    return {
      refunds: refunds.length,
      returned: refunds.filter((r) => r.reason === "return").length,
      adjusted: refunds.filter((r) => r.reason === "price_adjustment").length,
      approvals: (await store.listApprovals({ limit: 100_000 })).length,
      interrupted,
    };
  }
}
