// Inventory service that seeds stock and handles all-or-nothing reservations
// and releases.
//
// Author: Animesh Kumar Dubey

import { CATALOG, product } from "../catalog.js";
import { TOPICS, type ReleaseInventory, type ReserveInventory, type Shortage } from "../contracts.js";
import type { Handler } from "../messaging/consumer.js";
import type { Store } from "../store/types.js";

/** Inventory service. Owns the stock and reservation tables. Reservations are all or nothing. */
export class InventoryService {
  constructor(private readonly store: Store) {}

  async seed(overrides: Record<string, number> = {}): Promise<void> {
    await this.store.inventory.seed(CATALOG.map((p) => ({ sku: p.sku, onHand: overrides[p.sku] ?? p.initialStock })));
  }

  available(sku: string): Promise<number> {
    return this.store.inventory.available(sku);
  }

  reservedFor(orderId: string): Promise<{ sku: string; quantity: number }[]> {
    return this.store.inventory.reservationsFor(orderId);
  }

  readonly handler: Handler = async (delivery, hc) => {
    if (delivery.type === "ReserveInventory") {
      const cmd = delivery.payload as ReserveInventory;
      await hc.transact(async ({ repos, emit }) => {
        const inv = repos.inventory;
        // A reservation that already exists (the saga re-reserves after ship_partial or substitute_item) is replaced.
        await inv.releaseAll(cmd.orderId);
        const substitutes = cmd.lines.flatMap((l) => product(l.sku).substitutes);
        // Locks the order's stock rows (and the substitutes shown to the agent) until commit.
        const free = await inv.lockStock([...cmd.lines.map((l) => l.sku), ...substitutes]);
        const shortages: Shortage[] = [];
        for (const line of cmd.lines) {
          const available = free.get(line.sku) ?? 0;
          if (available < line.quantity) {
            shortages.push({
              sku: line.sku,
              requested: line.quantity,
              available,
              unitPriceCents: line.unitPriceCents,
              substitutes: product(line.sku).substitutes.map((sku) => ({
                sku,
                unitPriceCents: product(sku).priceCents,
                available: free.get(sku) ?? 0,
              })),
            });
          }
        }
        if (shortages.length > 0) {
          await emit({ topic: TOPICS.saga, type: "StockShortage", payload: { orderId: cmd.orderId, shortages } });
          return;
        }
        for (const line of cmd.lines) await inv.reserve(cmd.orderId, line.sku, line.quantity);
        await emit({ topic: TOPICS.saga, type: "InventoryReserved", payload: { orderId: cmd.orderId } });
      });
    } else if (delivery.type === "ReleaseInventory") {
      const cmd = delivery.payload as ReleaseInventory;
      await hc.transact(async ({ repos, emit }) => {
        await repos.inventory.releaseAll(cmd.orderId);
        await emit({ topic: TOPICS.saga, type: "InventoryReleased", payload: { orderId: cmd.orderId } });
      });
    } else {
      throw new Error(`inventory cannot handle ${delivery.type}`);
    }
  };
}
