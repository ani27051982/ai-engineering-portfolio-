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
        // Several lines may hold one SKU; stock is checked and reserved for their sum.
        const wanted = new Map<string, { quantity: number; unitPriceCents: number }>();
        for (const { sku, quantity, unitPriceCents } of cmd.lines) {
          wanted.set(sku, { quantity: quantity + (wanted.get(sku)?.quantity ?? 0), unitPriceCents: wanted.get(sku)?.unitPriceCents ?? unitPriceCents });
        }
        const skus = [...wanted.keys(), ...[...wanted.keys()].flatMap((sku) => product(sku).substitutes)];
        // A reservation that already exists is replaced. Its rows are locked together with the new ones, in SKU order.
        const held = await inv.reservationsFor(cmd.orderId);
        if (held.length > 0) {
          await inv.lockStock([...skus, ...held.map((r) => r.sku)]);
          await inv.releaseAll(cmd.orderId);
        }
        // Locks the order's stock rows (and the substitutes shown to the agent) until commit.
        const free = await inv.lockStock(skus);
        const shortages: Shortage[] = [];
        for (const [sku, { quantity, unitPriceCents }] of wanted) {
          const available = free.get(sku) ?? 0;
          if (available < quantity) {
            shortages.push({
              sku,
              requested: quantity,
              available,
              unitPriceCents,
              substitutes: product(sku).substitutes.map((sku) => ({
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
        for (const [sku, { quantity }] of wanted) await inv.reserve(cmd.orderId, sku, quantity);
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
