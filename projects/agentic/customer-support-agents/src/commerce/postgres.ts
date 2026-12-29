// Postgres commerce store with seeding, and idempotent transactions for
// returns, refunds and credit.
//
// Author: Animesh Kumar Dubey

import type pg from "pg";
import { inTransaction, iso, isoOpt } from "../db/pool.js";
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

type Row = Record<string, unknown>;

const toCustomer = (r: Row): Customer => ({
  id: String(r.id),
  name: String(r.name),
  email: String(r.email),
  postcode: String(r.postcode),
  phone: String(r.phone),
  tier: r.tier as Customer["tier"],
  fraudFlag: Boolean(r.fraud_flag),
  storeCreditCents: Number(r.store_credit_cents),
  preferredLanguage: String(r.preferred_language),
  createdAt: iso(r.created_at),
});

const toProduct = (r: Row): Product => ({
  sku: String(r.sku),
  name: String(r.name),
  category: r.category as Product["category"],
  priceCents: Number(r.price_cents),
  returnWindowDays: Number(r.return_window_days),
  finalSale: Boolean(r.final_sale),
  warrantyMonths: Number(r.warranty_months),
});

const toOrder = (r: Row): Order => {
  const delivered = isoOpt(r.delivered_at);
  return {
    id: String(r.id),
    customerId: String(r.customer_id),
    status: r.status as Order["status"],
    placedAt: iso(r.placed_at),
    ...(delivered ? { deliveredAt: delivered } : {}),
    items: r.items as Order["items"],
    totalCents: Number(r.total_cents),
  };
};

const toShipment = (r: Row): Shipment => {
  const eta = r.estimated_delivery ? String(r.estimated_delivery) : undefined;
  return {
    id: String(r.id),
    orderId: String(r.order_id),
    carrier: String(r.carrier),
    trackingNumber: String(r.tracking_number),
    status: r.status as Shipment["status"],
    ...(eta ? { estimatedDelivery: eta } : {}),
    events: r.events as Shipment["events"],
  };
};

const toPayment = (r: Row): Payment => ({
  id: String(r.id),
  orderId: String(r.order_id),
  method: r.method as Payment["method"],
  ...(r.card_last4 ? { cardLast4: String(r.card_last4) } : {}),
  amountCents: Number(r.amount_cents),
  duplicateChargeCents: Number(r.duplicate_charge_cents),
  refundedCents: Number(r.refunded_cents),
  capturedAt: iso(r.captured_at),
});

const toReturn = (r: Row): ReturnRecord => ({
  id: String(r.id),
  orderId: String(r.order_id),
  customerId: String(r.customer_id),
  sku: String(r.sku),
  qty: Number(r.qty),
  reason: r.reason as ReturnRecord["reason"],
  status: r.status as ReturnRecord["status"],
  createdAt: iso(r.created_at),
  ...(r.label_url ? { labelUrl: String(r.label_url) } : {}),
  ...(typeof r.adjusted_cents === "number" ? { adjustedCents: r.adjusted_cents } : {}),
});

const toRefund = (r: Row): Refund => ({
  id: String(r.id),
  orderId: String(r.order_id),
  amountCents: Number(r.amount_cents),
  reason: r.reason as Refund["reason"],
  idempotencyKey: String(r.idempotency_key),
  createdAt: iso(r.created_at),
  ...(r.approved_by ? { approvedBy: String(r.approved_by) } : {}),
  ...(r.items ? { items: r.items as Record<string, number> } : {}),
});

const toCredit = (r: Row): StoreCredit => ({
  id: String(r.id),
  customerId: String(r.customer_id),
  ...(r.order_id ? { orderId: String(r.order_id) } : {}),
  amountCents: Number(r.amount_cents),
  reason: r.reason as StoreCredit["reason"],
  idempotencyKey: String(r.idempotency_key),
  createdAt: iso(r.created_at),
  ...(r.approved_by ? { approvedBy: String(r.approved_by) } : {}),
});

/** Replaces the commerce schema's rows with a dataset (the `seed` command). */
export async function seedCommerce(pool: pg.Pool, d: Dataset): Promise<Record<string, number>> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query(
      "TRUNCATE commerce.store_credits, commerce.refunds, commerce.returns, commerce.payments, commerce.shipments, commerce.orders, commerce.products, commerce.customers",
    );
    const insert = async (table: string, cols: string[], rows: unknown[][]) => {
      for (let i = 0; i < rows.length; i += 200) {
        const batch = rows.slice(i, i + 200);
        const params: unknown[] = [];
        const values = batch.map((row) => `(${row.map((v) => `$${params.push(v)}`).join(", ")})`);
        await client.query(`INSERT INTO commerce.${table} (${cols.join(", ")}) VALUES ${values.join(", ")}`, params);
      }
    };
    await insert(
      "customers",
      [
        "id",
        "name",
        "email",
        "postcode",
        "phone",
        "tier",
        "fraud_flag",
        "store_credit_cents",
        "preferred_language",
        "created_at",
      ],
      d.customers.map((c) => [
        c.id,
        c.name,
        c.email,
        c.postcode,
        c.phone,
        c.tier,
        c.fraudFlag,
        c.storeCreditCents,
        c.preferredLanguage,
        c.createdAt,
      ]),
    );
    await insert(
      "products",
      ["sku", "name", "category", "price_cents", "return_window_days", "final_sale", "warranty_months"],
      d.products.map((p) => [
        p.sku,
        p.name,
        p.category,
        p.priceCents,
        p.returnWindowDays,
        p.finalSale,
        p.warrantyMonths,
      ]),
    );
    await insert(
      "orders",
      ["id", "customer_id", "status", "placed_at", "delivered_at", "items", "total_cents"],
      d.orders.map((o) => [
        o.id,
        o.customerId,
        o.status,
        o.placedAt,
        o.deliveredAt ?? null,
        JSON.stringify(o.items),
        o.totalCents,
      ]),
    );
    await insert(
      "shipments",
      ["id", "order_id", "carrier", "tracking_number", "status", "estimated_delivery", "events"],
      d.shipments.map((s) => [
        s.id,
        s.orderId,
        s.carrier,
        s.trackingNumber,
        s.status,
        s.estimatedDelivery ?? null,
        JSON.stringify(s.events),
      ]),
    );
    await insert(
      "payments",
      [
        "id",
        "order_id",
        "method",
        "card_last4",
        "amount_cents",
        "duplicate_charge_cents",
        "refunded_cents",
        "captured_at",
      ],
      d.payments.map((p) => [
        p.id,
        p.orderId,
        p.method,
        p.cardLast4 ?? null,
        p.amountCents,
        p.duplicateChargeCents,
        p.refundedCents,
        p.capturedAt,
      ]),
    );
    await insert(
      "returns",
      ["id", "order_id", "customer_id", "sku", "qty", "reason", "status", "created_at", "label_url"],
      d.returns.map((r) => [
        r.id,
        r.orderId,
        r.customerId,
        r.sku,
        r.qty,
        r.reason,
        r.status,
        r.createdAt,
        r.labelUrl ?? null,
      ]),
    );
    await insert(
      "refunds",
      ["id", "order_id", "amount_cents", "reason", "idempotency_key", "created_at", "approved_by"],
      d.refunds.map((r) => [
        r.id,
        r.orderId,
        r.amountCents,
        r.reason,
        r.idempotencyKey,
        r.createdAt,
        r.approvedBy ?? null,
      ]),
    );
    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
  return {
    customers: d.customers.length,
    products: d.products.length,
    orders: d.orders.length,
    shipments: d.shipments.length,
    payments: d.payments.length,
    returns: d.returns.length,
    refunds: d.refunds.length,
  };
}

function refuse(refusals: Refusal[]): void {
  if (refusals.length) throw new ActionRefusedError(refusals);
}

type Queryable = Pick<pg.PoolClient, "query">;

/** The customer, one order with its whole history, and the customer's credits, read on one connection. */
async function readFacts(q: Queryable, customerId?: string, orderId?: string): Promise<CommerceFacts> {
  const all = async <T>(sql: string, param: unknown, map: (r: Row) => T): Promise<T[]> =>
    (await q.query<Row>(sql, [param])).rows.map(map);
  const customer = customerId
    ? (await all("SELECT * FROM commerce.customers WHERE id = $1", customerId, toCustomer))[0]
    : undefined;
  const order = orderId
    ? (await all("SELECT * FROM commerce.orders WHERE id = upper($1)", orderId, toOrder))[0]
    : undefined;
  const ofOrder = <T>(sql: string, map: (r: Row) => T): Promise<T[]> =>
    order ? all(sql, order.id, map) : Promise.resolve([]);
  const [payment] = await ofOrder("SELECT * FROM commerce.payments WHERE order_id = $1", toPayment);
  const [shipment] = await ofOrder("SELECT * FROM commerce.shipments WHERE order_id = $1", toShipment);
  const products = order
    ? await all(
        "SELECT * FROM commerce.products WHERE sku = ANY($1)",
        order.items.map((i) => i.sku),
        toProduct,
      )
    : [];
  return {
    ...(customer ? { customer } : {}),
    ...(order ? { order } : {}),
    ...(payment ? { payment } : {}),
    ...(shipment ? { shipment } : {}),
    returns: await ofOrder("SELECT * FROM commerce.returns WHERE order_id = $1 ORDER BY created_at, id", toReturn),
    refunds: await ofOrder("SELECT * FROM commerce.refunds WHERE order_id = $1 ORDER BY created_at, id", toRefund),
    products: new Map(products.map((p) => [p.sku, p])),
    credits: customer
      ? await all(
          "SELECT * FROM commerce.store_credits WHERE customer_id = $1 ORDER BY created_at, id",
          customer.id,
          toCredit,
        )
      : [],
    goodwillRefunds: customer
      ? await all(
          `SELECT r.* FROM commerce.refunds r JOIN commerce.orders o ON o.id = r.order_id
           WHERE o.customer_id = $1 AND r.reason = 'goodwill' ORDER BY r.created_at, r.id`,
          customer.id,
          toRefund,
        )
      : [],
  };
}

/**
 * The commerce backend in the `commerce` schema. Each action runs in one transaction that locks the
 * customer's row first, so actions for one customer run one after the other on every replica and in
 * every conversation. It then looks the key up (a repeat changes nothing), reads the whole history,
 * decides, inserts the record and updates the balances.
 */
export class PostgresCommerceStore implements CommerceStore {
  readonly kind = "postgres" as const;
  constructor(private readonly pool: pg.Pool) {}

  private async one<T>(sql: string, params: unknown[], map: (r: Row) => T): Promise<T | undefined> {
    const { rows } = await this.pool.query<Row>(sql, params);
    return rows[0] && map(rows[0]);
  }

  findCustomerByEmail(email: string): Promise<Customer | undefined> {
    return this.one("SELECT * FROM commerce.customers WHERE lower(email) = lower($1)", [email.trim()], toCustomer);
  }
  getCustomer(id: string): Promise<Customer | undefined> {
    return this.one("SELECT * FROM commerce.customers WHERE id = $1", [id], toCustomer);
  }
  getProduct(sku: string): Promise<Product | undefined> {
    return this.one("SELECT * FROM commerce.products WHERE sku = $1", [sku], toProduct);
  }
  getOrder(id: string): Promise<Order | undefined> {
    return this.one("SELECT * FROM commerce.orders WHERE id = upper($1)", [id], toOrder);
  }
  async listOrders(customerId: string): Promise<Order[]> {
    const { rows } = await this.pool.query<Row>(
      "SELECT * FROM commerce.orders WHERE customer_id = $1 ORDER BY placed_at DESC",
      [customerId],
    );
    return rows.map(toOrder);
  }
  getShipment(orderId: string): Promise<Shipment | undefined> {
    return this.one("SELECT * FROM commerce.shipments WHERE order_id = upper($1)", [orderId], toShipment);
  }
  getPayment(orderId: string): Promise<Payment | undefined> {
    return this.one("SELECT * FROM commerce.payments WHERE order_id = upper($1)", [orderId], toPayment);
  }
  async listReturns(filter: { customerId?: string; orderId?: string }): Promise<ReturnRecord[]> {
    const { rows } = await this.pool.query<Row>(
      `SELECT * FROM commerce.returns WHERE ($1::text IS NULL OR customer_id = $1) AND ($2::text IS NULL OR order_id = $2) ORDER BY created_at, id`,
      [filter.customerId ?? null, filter.orderId ?? null],
    );
    return rows.map(toReturn);
  }
  async listRefunds(orderId: string): Promise<Refund[]> {
    const { rows } = await this.pool.query<Row>(
      "SELECT * FROM commerce.refunds WHERE order_id = $1 ORDER BY created_at, id",
      [orderId],
    );
    return rows.map(toRefund);
  }

  loadFacts(customerId?: string, orderId?: string): Promise<CommerceFacts> {
    return readFacts(this.pool, customerId, orderId);
  }
  findReturnByKey(key: string): Promise<ReturnRecord | undefined> {
    return this.one("SELECT * FROM commerce.returns WHERE idempotency_key = $1", [key], toReturn);
  }
  findRefundByKey(key: string): Promise<Refund | undefined> {
    return this.one("SELECT * FROM commerce.refunds WHERE idempotency_key = $1", [key], toRefund);
  }
  findCreditByKey(key: string): Promise<StoreCredit | undefined> {
    return this.one("SELECT * FROM commerce.store_credits WHERE idempotency_key = $1", [key], toCredit);
  }

  /**
   * One action under the customer's lock. A refund also locks the payment row, which the previous
   * version of this service updates without taking the customer's lock (rolling update).
   */
  private action<T>(
    table: "returns" | "refunds" | "store_credits",
    map: (r: Row) => T,
    target: { customerId?: string; orderId?: string; key: string },
    write: (c: pg.PoolClient, facts: CommerceFacts) => Promise<Row>,
  ): Promise<Idempotent<T>> {
    return inTransaction(this.pool, async (c) => {
      let customerId = target.customerId;
      if (!customerId && target.orderId) {
        const o = await c.query<Row>("SELECT customer_id FROM commerce.orders WHERE id = $1", [target.orderId]);
        customerId = o.rows[0] && String(o.rows[0].customer_id);
      }
      await c.query("SELECT 1 FROM commerce.customers WHERE id = $1 FOR NO KEY UPDATE", [customerId ?? null]);
      if (table === "refunds")
        await c.query("SELECT 1 FROM commerce.payments WHERE order_id = $1 FOR NO KEY UPDATE", [target.orderId]);
      const seen = await c.query<Row>(`SELECT * FROM commerce.${table} WHERE idempotency_key = $1`, [target.key]);
      if (seen.rows[0]) return { value: map(seen.rows[0]), replayed: true };
      const facts = await readFacts(c, customerId, target.orderId);
      // Fixes the adjustment share of returns that have none yet, before the order's history changes.
      if (table !== "store_credits" && facts.order)
        for (const s of unrecordedShares({ ...facts, order: facts.order }))
          await c.query("UPDATE commerce.returns SET adjusted_cents = $2 WHERE id = $1", [s.returnId, s.adjustedCents]);
      return { value: map(await write(c, facts)), replayed: false };
    });
  }

  createReturn(
    input: ReturnInput,
    idempotencyKey: string,
    at: string,
    guard?: ActionGuard,
  ): Promise<Idempotent<ReturnRecord>> {
    const target = { customerId: input.customerId, orderId: input.orderId, key: idempotencyKey };
    return this.action("returns", toReturn, target, async (c, facts) => {
      guard?.(facts);
      if (!facts.order) throw new Error(`no order ${input.orderId}`);
      refuse(returnRefusals(facts.order, facts.returns, input));
      const { rows } = await c.query<Row>(
        `INSERT INTO commerce.returns (id, order_id, customer_id, sku, qty, reason, status, created_at, label_url, idempotency_key, adjusted_cents)
         VALUES ('ret_' || substr($1, 4) || '_' || substr(md5($8), 1, 8), $1, $2, $3, $4, $5, 'label_sent', $6, $7, $8, $9)
         RETURNING *`,
        [
          input.orderId,
          input.customerId,
          input.sku,
          input.qty,
          input.reason,
          at,
          `https://returns.kestrel.example/label/${input.orderId}`,
          idempotencyKey,
          newReturnShare({ ...facts, order: facts.order }, input),
        ],
      );
      return rows[0]!;
    });
  }

  issueRefund(input: RefundInput, at: string, guard?: ActionGuard): Promise<Idempotent<Refund>> {
    const target = { orderId: input.orderId, key: input.idempotencyKey };
    return this.action("refunds", toRefund, target, async (c, facts) => {
      guard?.(facts);
      if (!facts.order || !facts.payment) throw new Error(`no payment for order ${input.orderId}`);
      const history = { ...facts, order: facts.order, payment: facts.payment };
      refuse(refundRefusals(history, input));
      const items = input.reason === "price_adjustment" ? adjustmentItems(history, input.amountCents) : undefined;
      const { rows } = await c.query<Row>(
        `INSERT INTO commerce.refunds (id, order_id, amount_cents, reason, idempotency_key, created_at, approved_by, items)
         VALUES ('rfd_' || substr($1, 4) || '_' || substr(md5($4), 1, 8), $1, $2, $3, $4, $5, $6, $7)
         RETURNING *`,
        [
          input.orderId,
          input.amountCents,
          input.reason,
          input.idempotencyKey,
          at,
          input.approvedBy ?? null,
          items ? JSON.stringify(items) : null,
        ],
      );
      // A duplicate capture is refunded on its own; every other refund counts against the order total.
      const column = input.reason === "duplicate_charge" ? "duplicate_charge_cents" : "refunded_cents";
      const sign = input.reason === "duplicate_charge" ? "-" : "+";
      await c.query(`UPDATE commerce.payments SET ${column} = ${column} ${sign} $2 WHERE order_id = $1`, [
        input.orderId,
        input.amountCents,
      ]);
      if (input.reason === "return") {
        const covered = coveredReturns(history, input.amountCents, input.returnId) as ReturnRecord[];
        await c.query("UPDATE commerce.returns SET status = 'refunded' WHERE id = ANY($1)", [covered.map((r) => r.id)]);
      }
      return rows[0]!;
    });
  }

  applyStoreCredit(input: CreditInput, at: string, guard?: ActionGuard): Promise<Idempotent<StoreCredit>> {
    const target = {
      customerId: input.customerId,
      ...(input.orderId ? { orderId: input.orderId } : {}),
      key: input.idempotencyKey,
    };
    return this.action("store_credits", toCredit, target, async (c, facts) => {
      guard?.(facts);
      if (!facts.customer) throw new Error(`no customer ${input.customerId}`);
      refuse(creditRefusals(facts.credits, input));
      const { rows } = await c.query<Row>(
        `INSERT INTO commerce.store_credits (id, customer_id, order_id, amount_cents, reason, idempotency_key, created_at, approved_by)
         VALUES ('crd_' || substr(md5($5), 1, 12), $1, $2, $3, $4, $5, $6, $7)
         RETURNING *`,
        [
          input.customerId,
          input.orderId ?? null,
          input.amountCents,
          input.reason,
          input.idempotencyKey,
          at,
          input.approvedBy ?? null,
        ],
      );
      await c.query("UPDATE commerce.customers SET store_credit_cents = store_credit_cents + $2 WHERE id = $1", [
        input.customerId,
        input.amountCents,
      ]);
      return rows[0]!;
    });
  }
}
