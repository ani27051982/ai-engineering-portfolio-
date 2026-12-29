// In-memory commerce store for customers, orders, shipments, returns, refunds
// and store credit.
//
// Author: Animesh Kumar Dubey

import {
  ActionRefusedError,
  adjustmentItems,
  coveredReturns,
  creditRefusals,
  newReturnShare,
  refundRefusals,
  returnRefusals,
  unrecordedShares,
  type Refusal,
} from "./ledger.js";
import type {
  ActionGuard,
  CommerceFacts,
  CommerceStore,
  CreditInput,
  Customer,
  Dataset,
  Idempotent,
  Order,
  Payment,
  Product,
  Refund,
  RefundInput,
  ReturnInput,
  ReturnRecord,
  Shipment,
  StoreCredit,
} from "./types.js";

const clone = <T>(v: T): T => structuredClone(v);

function refuse(refusals: Refusal[]): void {
  if (refusals.length) throw new ActionRefusedError(refusals);
}

/**
 * The commerce backend in memory: the offline default and what every evaluation scenario runs on. An
 * action decides and writes without awaiting anything, which is this store's "transaction".
 */
export class MemoryCommerceStore implements CommerceStore {
  readonly kind = "memory" as const;
  private readonly customers = new Map<string, Customer>();
  private readonly products = new Map<string, Product>();
  private readonly orders = new Map<string, Order>();
  private readonly shipments = new Map<string, Shipment>();
  private readonly payments = new Map<string, Payment>();
  private readonly returns: ReturnRecord[] = [];
  private readonly refunds: Refund[] = [];
  private readonly credits: StoreCredit[] = [];
  private readonly returnKeys = new Map<string, ReturnRecord>();
  private seq = 0;

  constructor(dataset: Dataset) {
    for (const c of dataset.customers) this.customers.set(c.id, clone(c));
    for (const p of dataset.products) this.products.set(p.sku, clone(p));
    for (const o of dataset.orders) this.orders.set(o.id, clone(o));
    for (const s of dataset.shipments) this.shipments.set(s.orderId, clone(s));
    for (const p of dataset.payments) this.payments.set(p.orderId, clone(p));
    this.returns.push(...dataset.returns.map(clone));
    this.refunds.push(...dataset.refunds.map(clone));
  }

  async findCustomerByEmail(email: string): Promise<Customer | undefined> {
    const needle = email.trim().toLowerCase();
    for (const c of this.customers.values()) if (c.email.toLowerCase() === needle) return clone(c);
    return undefined;
  }

  async getCustomer(id: string): Promise<Customer | undefined> {
    const c = this.customers.get(id);
    return c && clone(c);
  }

  async getProduct(sku: string): Promise<Product | undefined> {
    const p = this.products.get(sku);
    return p && clone(p);
  }

  async getOrder(id: string): Promise<Order | undefined> {
    const o = this.orders.get(id.toUpperCase());
    return o && clone(o);
  }

  async listOrders(customerId: string): Promise<Order[]> {
    return [...this.orders.values()]
      .filter((o) => o.customerId === customerId)
      .sort((a, b) => b.placedAt.localeCompare(a.placedAt))
      .map(clone);
  }

  async getShipment(orderId: string): Promise<Shipment | undefined> {
    const s = this.shipments.get(orderId.toUpperCase());
    return s && clone(s);
  }

  async getPayment(orderId: string): Promise<Payment | undefined> {
    const p = this.payments.get(orderId.toUpperCase());
    return p && clone(p);
  }

  async listReturns(filter: { customerId?: string; orderId?: string }): Promise<ReturnRecord[]> {
    return this.returns
      .filter(
        (r) =>
          (!filter.customerId || r.customerId === filter.customerId) &&
          (!filter.orderId || r.orderId === filter.orderId),
      )
      .map(clone);
  }

  async listRefunds(orderId: string): Promise<Refund[]> {
    return this.refunds.filter((r) => r.orderId === orderId).map(clone);
  }

  /** Copies, so a guard cannot change the records. */
  private facts(customerId?: string, orderId?: string): CommerceFacts {
    const customer = customerId ? this.customers.get(customerId) : undefined;
    const order = orderId ? this.orders.get(orderId.toUpperCase()) : undefined;
    const payment = order && this.payments.get(order.id);
    const shipment = order && this.shipments.get(order.id);
    const products = new Map<string, Product>();
    for (const i of order?.items ?? []) {
      const p = this.products.get(i.sku);
      if (p) products.set(i.sku, p);
    }
    return clone({
      ...(customer ? { customer } : {}),
      ...(order ? { order } : {}),
      ...(payment ? { payment } : {}),
      ...(shipment ? { shipment } : {}),
      returns: order ? this.returns.filter((r) => r.orderId === order.id) : [],
      refunds: order ? this.refunds.filter((r) => r.orderId === order.id) : [],
      products,
      credits: customer ? this.credits.filter((c) => c.customerId === customer.id) : [],
      goodwillRefunds: customer
        ? this.refunds.filter((r) => r.reason === "goodwill" && this.orders.get(r.orderId)?.customerId === customer.id)
        : [],
    });
  }

  async loadFacts(customerId?: string, orderId?: string): Promise<CommerceFacts> {
    return this.facts(customerId, orderId);
  }

  async findReturnByKey(key: string): Promise<ReturnRecord | undefined> {
    const r = this.returnKeys.get(key);
    return r && clone(r);
  }

  async findRefundByKey(key: string): Promise<Refund | undefined> {
    const r = this.refunds.find((x) => x.idempotencyKey === key);
    return r && clone(r);
  }

  async findCreditByKey(key: string): Promise<StoreCredit | undefined> {
    const c = this.credits.find((x) => x.idempotencyKey === key);
    return c && clone(c);
  }

  /** Fixes the adjustment share of returns that have none yet, before the order's history changes. */
  private recordShares(history: Parameters<typeof unrecordedShares>[0]): void {
    for (const s of unrecordedShares(history)) {
      const record = this.returns.find((r) => r.id === s.returnId);
      if (record) record.adjustedCents = s.adjustedCents;
    }
  }

  async createReturn(
    input: ReturnInput,
    idempotencyKey: string,
    at: string,
    guard?: ActionGuard,
  ): Promise<Idempotent<ReturnRecord>> {
    const existing = this.returnKeys.get(idempotencyKey);
    if (existing) return { value: clone(existing), replayed: true };
    const facts = this.facts(input.customerId, input.orderId);
    guard?.(facts);
    if (!facts.order) throw new Error(`no order ${input.orderId}`);
    refuse(returnRefusals(facts.order, facts.returns, input));
    const history = { ...facts, order: facts.order };
    this.recordShares(history);
    const record: ReturnRecord = {
      ...input,
      id: `ret_${input.orderId.slice(3)}_m${++this.seq}`,
      status: "label_sent",
      createdAt: at,
      labelUrl: `https://returns.kestrel.example/label/${input.orderId}`,
      adjustedCents: newReturnShare(history, input),
    };
    this.returns.push(record);
    this.returnKeys.set(idempotencyKey, record);
    return { value: clone(record), replayed: false };
  }

  async issueRefund(input: RefundInput, at: string, guard?: ActionGuard): Promise<Idempotent<Refund>> {
    const existing = this.refunds.find((r) => r.idempotencyKey === input.idempotencyKey);
    if (existing) return { value: clone(existing), replayed: true };
    const facts = this.facts(this.orders.get(input.orderId)?.customerId, input.orderId);
    guard?.(facts);
    const payment = this.payments.get(input.orderId);
    if (!facts.order || !payment) throw new Error(`no payment for order ${input.orderId}`);
    const history = { ...facts, order: facts.order, payment };
    refuse(refundRefusals(history, input));
    this.recordShares(history);
    const { returnId, ...rest } = input;
    const refund: Refund = {
      ...rest,
      id: `rfd_${input.orderId.slice(3)}_m${++this.seq}`,
      createdAt: at,
      ...(input.reason === "price_adjustment" ? { items: adjustmentItems(history, input.amountCents) } : {}),
    };
    if (input.reason === "return") {
      const covered = coveredReturns(history, input.amountCents, returnId) as ReturnRecord[];
      for (const r of this.returns) if (covered.some((c) => c.id === r.id)) r.status = "refunded";
    }
    this.refunds.push(refund);
    // A duplicate capture is refunded on its own; every other refund counts against the order total.
    if (input.reason === "duplicate_charge") payment.duplicateChargeCents -= input.amountCents;
    else payment.refundedCents += input.amountCents;
    return { value: clone(refund), replayed: false };
  }

  async applyStoreCredit(input: CreditInput, at: string, guard?: ActionGuard): Promise<Idempotent<StoreCredit>> {
    const existing = this.credits.find((c) => c.idempotencyKey === input.idempotencyKey);
    if (existing) return { value: clone(existing), replayed: true };
    const facts = this.facts(input.customerId, input.orderId);
    guard?.(facts);
    const customer = this.customers.get(input.customerId);
    if (!customer) throw new Error(`no customer ${input.customerId}`);
    refuse(creditRefusals(facts.credits, input));
    const credit: StoreCredit = { ...input, id: `crd_m${++this.seq}`, createdAt: at };
    this.credits.push(credit);
    customer.storeCreditCents += input.amountCents;
    return { value: clone(credit), replayed: false };
  }
}
