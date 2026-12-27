// Shipping service with a rule-based address check and simulated shipment
// creation.
//
// Author: Animesh Kumar Dubey

import { randomUUID } from "node:crypto";
import { TOPICS, type Address, type CancelShipment, type CreateShipment } from "../contracts.js";
import type { Clock } from "../db.js";
import type { Handler } from "../messaging/consumer.js";
import type { Store } from "../store/types.js";

/** Rule-based address check standing in for a real address validation service. */
export function validateAddress(address: Address): string[] {
  const problems: string[] = [];
  if (!address.name.trim()) problems.push("recipient name is missing");
  if (!/^\d+\s+\S+/.test(address.street.trim())) problems.push("street must start with a house number");
  if (!address.city.trim()) problems.push("city is missing");
  if (address.country !== "US") problems.push("only US addresses are supported");
  if (!/^\d{5}$/.test(address.postalCode)) problems.push("postal code must be 5 digits");
  return problems;
}

export class CarrierUnavailable extends Error {}

/**
 * Shipping service. Owns the shipments table. Postal code 00000 simulates a carrier label service
 * that keeps failing, which exhausts retries and sends the command to the dead-letter queue.
 */
export class ShippingService {
  constructor(
    private readonly store: Store,
    private readonly clock: Clock,
  ) {}

  shipment(orderId: string): Promise<{ id: string; trackingNumber: string } | null> {
    return this.store.shipping.shipment(orderId);
  }

  readonly handler: Handler = async (delivery, hc) => {
    if (delivery.type === "CancelShipment") {
      const cmd = delivery.payload as CancelShipment;
      await hc.transact(async ({ repos, emit }) => {
        await repos.shipping.cancelShipment(cmd.orderId);
        await emit({ topic: TOPICS.saga, type: "ShipmentCancelled", payload: { orderId: cmd.orderId } });
      });
      return;
    }
    if (delivery.type !== "CreateShipment") throw new Error(`shipping cannot handle ${delivery.type}`);
    const cmd = delivery.payload as CreateShipment;
    const problems = validateAddress(cmd.address);
    if (problems.length === 0 && cmd.address.postalCode === "00000") {
      throw new CarrierUnavailable("carrier label service unavailable");
    }
    await hc.transact(async ({ repos, emit }) => {
      if (problems.length > 0) {
        await emit({ topic: TOPICS.saga, type: "AddressRejected", payload: { orderId: cmd.orderId, problems } });
        return;
      }
      const shipmentId = `shp-${randomUUID().slice(0, 8)}`;
      const trackingNumber = `LTS${String(this.clock.now()).slice(-6)}${shipmentId.slice(-4).toUpperCase()}`;
      await repos.shipping.insertShipment(shipmentId, cmd.orderId, trackingNumber, this.clock.now());
      await emit({ topic: TOPICS.saga, type: "ShipmentCreated", payload: { orderId: cmd.orderId, shipmentId, trackingNumber } });
    });
  };
}
