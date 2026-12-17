// Postgres commerce store with seeding, and idempotent transactions for
// returns, refunds and credit.
//
// Author: Animesh Kumar Dubey

import type pg from "pg";
import { iso, isoOpt } from "../db/pool.js";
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
});

const toRefund = (r: Row): Refund => ({
  id: String(r.id),
  orderId: String(r.order_id),
  amountCents: Number(r.amount_cents),
  reason: r.reason as Refund["reason"],
  idempotencyKey: String(r.idempotency_key),
  createdAt: iso(r.created_at),
  ...(r.approved_by ? { approvedBy: String(r.approved_by) } : {}),
});

const toCredit = (r: Row): StoreCredit => ({
  id: String(r.id),
  customerId: String(r.customer_id),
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

/**
 * The commerce backend in the `commerce` schema. Each action runs in one transaction that inserts the
 * record (unique idempotency key) and updates the balances, so a replayed key changes nothing.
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

  private async tx<T>(fn: (c: pg.PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const out = await fn(client);
      await client.query("COMMIT");
      return out;
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }

  createReturn(
    input: Omit<ReturnRecord, "id" | "status" | "createdAt" | "labelUrl">,
    idempotencyKey: string,
    at: string,
  ): Promise<Idempotent<ReturnRecord>> {
    return this.tx(async (c) => {
      const { rows } = await c.query<Row>(
        `INSERT INTO commerce.returns (id, order_id, customer_id, sku, qty, reason, status, created_at, label_url, idempotency_key)
         VALUES ('ret_' || substr($1, 4) || '_' || substr(md5($8), 1, 8), $1, $2, $3, $4, $5, 'label_sent', $6, $7, $8)
         ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`,
        [
          input.orderId,
          input.customerId,
          input.sku,
          input.qty,
          input.reason,
          at,
          `https://returns.kestrel.example/label/${input.orderId}`,
          idempotencyKey,
        ],
      );
      if (rows[0]) return { value: toReturn(rows[0]), replayed: false };
      const existing = await c.query<Row>("SELECT * FROM commerce.returns WHERE idempotency_key = $1", [
        idempotencyKey,
      ]);
      return { value: toReturn(existing.rows[0]!), replayed: true };
    });
  }

  issueRefund(input: Omit<Refund, "id" | "createdAt">, at: string): Promise<Idempotent<Refund>> {
    return this.tx(async (c) => {
      const { rows } = await c.query<Row>(
        `INSERT INTO commerce.refunds (id, order_id, amount_cents, reason, idempotency_key, created_at, approved_by)
         VALUES ('rfd_' || substr($1, 4) || '_' || substr(md5($4), 1, 8), $1, $2, $3, $4, $5, $6)
         ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`,
        [input.orderId, input.amountCents, input.reason, input.idempotencyKey, at, input.approvedBy ?? null],
      );
      if (!rows[0]) {
        const existing = await c.query<Row>("SELECT * FROM commerce.refunds WHERE idempotency_key = $1", [
          input.idempotencyKey,
        ]);
        return { value: toRefund(existing.rows[0]!), replayed: true };
      }
      const updated =
        input.reason === "duplicate_charge"
          ? await c.query(
              "UPDATE commerce.payments SET duplicate_charge_cents = greatest(duplicate_charge_cents - $2, 0) WHERE order_id = $1",
              [input.orderId, input.amountCents],
            )
          : await c.query("UPDATE commerce.payments SET refunded_cents = refunded_cents + $2 WHERE order_id = $1", [
              input.orderId,
              input.amountCents,
            ]);
      if (updated.rowCount !== 1) throw new Error(`no payment for order ${input.orderId}`);
      if (input.reason === "return") {
        await c.query(
          `UPDATE commerce.returns SET status = 'refunded' WHERE id = (
             SELECT id FROM commerce.returns WHERE order_id = $1 AND status = 'received' ORDER BY created_at LIMIT 1)`,
          [input.orderId],
        );
      }
      return { value: toRefund(rows[0]), replayed: false };
    });
  }

  applyStoreCredit(input: Omit<StoreCredit, "id" | "createdAt">, at: string): Promise<Idempotent<StoreCredit>> {
    return this.tx(async (c) => {
      const { rows } = await c.query<Row>(
        `INSERT INTO commerce.store_credits (id, customer_id, amount_cents, reason, idempotency_key, created_at, approved_by)
         VALUES ('crd_' || substr(md5($4), 1, 12), $1, $2, $3, $4, $5, $6)
         ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`,
        [input.customerId, input.amountCents, input.reason, input.idempotencyKey, at, input.approvedBy ?? null],
      );
      if (!rows[0]) {
        const existing = await c.query<Row>("SELECT * FROM commerce.store_credits WHERE idempotency_key = $1", [
          input.idempotencyKey,
        ]);
        return { value: toCredit(existing.rows[0]!), replayed: true };
      }
      const updated = await c.query(
        "UPDATE commerce.customers SET store_credit_cents = store_credit_cents + $2 WHERE id = $1",
        [input.customerId, input.amountCents],
      );
      if (updated.rowCount !== 1) throw new Error(`no customer ${input.customerId}`);
      return { value: toCredit(rows[0]), replayed: false };
    });
  }
}
