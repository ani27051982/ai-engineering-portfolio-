// In-memory commerce store for customers, orders, shipments, returns, refunds
// and store credit.
//
// Author: Animesh Kumar Dubey

import type {
  CommerceStore,
  Customer,
  Dataset,
  Idempotent,
  Order,
  Payment,
  Product,
  Refund,
  ReturnRecord,
  Shipment,
  StoreCredit,
} from "./types.js";

const clone = <T>(v: T): T => structuredClone(v);

/** The commerce backend in memory: the offline default and what every evaluation scenario runs on. */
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

  async createReturn(
    input: Omit<ReturnRecord, "id" | "status" | "createdAt" | "labelUrl">,
    idempotencyKey: string,
    at: string,
  ): Promise<Idempotent<ReturnRecord>> {
    const existing = this.returnKeys.get(idempotencyKey);
    if (existing) return { value: clone(existing), replayed: true };
    const record: ReturnRecord = {
      ...input,
      id: `ret_${input.orderId.slice(3)}_m${++this.seq}`,
      status: "label_sent",
      createdAt: at,
      labelUrl: `https://returns.kestrel.example/label/${input.orderId}`,
    };
    this.returns.push(record);
    this.returnKeys.set(idempotencyKey, record);
    return { value: clone(record), replayed: false };
  }

  async issueRefund(input: Omit<Refund, "id" | "createdAt">, at: string): Promise<Idempotent<Refund>> {
    const existing = this.refunds.find((r) => r.idempotencyKey === input.idempotencyKey);
    if (existing) return { value: clone(existing), replayed: true };
    const payment = this.payments.get(input.orderId);
    if (!payment) throw new Error(`no payment for order ${input.orderId}`);
    const refund: Refund = { ...input, id: `rfd_${input.orderId.slice(3)}_m${++this.seq}`, createdAt: at };
    this.refunds.push(refund);
    // A duplicate capture is refunded on its own; every other refund counts against the order total.
    if (input.reason === "duplicate_charge") {
      payment.duplicateChargeCents = Math.max(payment.duplicateChargeCents - input.amountCents, 0);
    } else {
      payment.refundedCents += input.amountCents;
    }
    if (input.reason === "return") {
      const ret = this.returns.find((r) => r.orderId === input.orderId && r.status === "received");
      if (ret) ret.status = "refunded";
    }
    return { value: clone(refund), replayed: false };
  }

  async applyStoreCredit(input: Omit<StoreCredit, "id" | "createdAt">, at: string): Promise<Idempotent<StoreCredit>> {
    const existing = this.credits.find((c) => c.idempotencyKey === input.idempotencyKey);
    if (existing) return { value: clone(existing), replayed: true };
    const customer = this.customers.get(input.customerId);
    if (!customer) throw new Error(`no customer ${input.customerId}`);
    const credit: StoreCredit = { ...input, id: `crd_m${++this.seq}`, createdAt: at };
    this.credits.push(credit);
    customer.storeCreditCents += input.amountCents;
    return { value: clone(credit), replayed: false };
  }
}
