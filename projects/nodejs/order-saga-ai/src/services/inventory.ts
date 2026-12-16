import { CATALOG, product } from "../catalog.js";
import { TOPICS, type ReleaseInventory, type ReserveInventory, type Shortage } from "../contracts.js";
import type { Db } from "../db.js";
import type { Handler } from "../messaging/consumer.js";

/** Inventory service. Owns inv_stock and inv_reservations. Reservations are all or nothing. */
export class InventoryService {
  constructor(private readonly db: Db) {}

  seed(overrides: Record<string, number> = {}): void {
    const upsert = this.db.prepare(
      `INSERT INTO inv_stock (sku, on_hand, reserved) VALUES (?, ?, 0) ON CONFLICT(sku) DO NOTHING`,
    );
    for (const p of CATALOG) upsert.run(p.sku, overrides[p.sku] ?? p.initialStock);
  }

  available(sku: string): number {
    const row = this.db.prepare(`SELECT on_hand - reserved AS free FROM inv_stock WHERE sku = ?`).get(sku);
    return Number(row?.free ?? 0);
  }

  reservedFor(orderId: string): { sku: string; quantity: number }[] {
    return this.db
      .prepare(`SELECT sku, quantity FROM inv_reservations WHERE order_id = ? ORDER BY sku`)
      .all(orderId)
      .map((r) => ({ sku: String(r.sku), quantity: Number(r.quantity) }));
  }

  readonly handler: Handler = (delivery, hc) => {
    if (delivery.type === "ReserveInventory") {
      const cmd = delivery.payload as ReserveInventory;
      hc.transact((tx) => {
        // A reservation that already exists (the saga re-reserves after ship_partial or substitute_item) is replaced.
        this.release(cmd.orderId);
        const shortages: Shortage[] = [];
        for (const line of cmd.lines) {
          const free = this.available(line.sku);
          if (free < line.quantity) {
            shortages.push({
              sku: line.sku,
              requested: line.quantity,
              available: free,
              unitPriceCents: line.unitPriceCents,
              substitutes: product(line.sku).substitutes.map((sku) => ({
                sku,
                unitPriceCents: product(sku).priceCents,
                available: this.available(sku),
              })),
            });
          }
        }
        if (shortages.length > 0) {
          tx.emit({ topic: TOPICS.saga, type: "StockShortage", payload: { orderId: cmd.orderId, shortages } });
          return;
        }
        for (const line of cmd.lines) {
          this.db.prepare(`UPDATE inv_stock SET reserved = reserved + ? WHERE sku = ?`).run(line.quantity, line.sku);
          this.db
            .prepare(`INSERT INTO inv_reservations (order_id, sku, quantity) VALUES (?, ?, ?)`)
            .run(cmd.orderId, line.sku, line.quantity);
        }
        tx.emit({ topic: TOPICS.saga, type: "InventoryReserved", payload: { orderId: cmd.orderId } });
      });
    } else if (delivery.type === "ReleaseInventory") {
      const cmd = delivery.payload as ReleaseInventory;
      hc.transact((tx) => {
        this.release(cmd.orderId);
        tx.emit({ topic: TOPICS.saga, type: "InventoryReleased", payload: { orderId: cmd.orderId } });
      });
    } else {
      throw new Error(`inventory cannot handle ${delivery.type}`);
    }
  };

  private release(orderId: string): void {
    for (const r of this.reservedFor(orderId)) {
      this.db.prepare(`UPDATE inv_stock SET reserved = reserved - ? WHERE sku = ?`).run(r.quantity, r.sku);
    }
    this.db.prepare(`DELETE FROM inv_reservations WHERE order_id = ?`).run(orderId);
  }
}
