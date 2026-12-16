import { randomUUID } from "node:crypto";
import { TOPICS, type Address, type CreateShipment } from "../contracts.js";
import type { Clock, Db } from "../db.js";
import type { Handler } from "../messaging/consumer.js";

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
 * Shipping service. Owns ship_shipments. Postal code 00000 simulates a carrier label service that
 * keeps failing, which exhausts retries and sends the command to the dead-letter queue.
 */
export class ShippingService {
  constructor(
    private readonly db: Db,
    private readonly clock: Clock,
  ) {}

  shipment(orderId: string): { id: string; trackingNumber: string } | null {
    const row = this.db.prepare(`SELECT id, tracking_number FROM ship_shipments WHERE order_id = ?`).get(orderId);
    return row ? { id: String(row.id), trackingNumber: String(row.tracking_number) } : null;
  }

  readonly handler: Handler = (delivery, hc) => {
    if (delivery.type !== "CreateShipment") throw new Error(`shipping cannot handle ${delivery.type}`);
    const cmd = delivery.payload as CreateShipment;
    const problems = validateAddress(cmd.address);
    if (problems.length === 0 && cmd.address.postalCode === "00000") {
      throw new CarrierUnavailable("carrier label service unavailable");
    }
    hc.transact((tx) => {
      if (problems.length > 0) {
        tx.emit({ topic: TOPICS.saga, type: "AddressRejected", payload: { orderId: cmd.orderId, problems } });
        return;
      }
      const shipmentId = `shp-${randomUUID().slice(0, 8)}`;
      const trackingNumber = `LTS${String(this.clock.now()).slice(-6)}${shipmentId.slice(-4).toUpperCase()}`;
      this.db
        .prepare(`INSERT INTO ship_shipments (id, order_id, tracking_number, created_at) VALUES (?, ?, ?, ?)`)
        .run(shipmentId, cmd.orderId, trackingNumber, this.clock.now());
      tx.emit({ topic: TOPICS.saga, type: "ShipmentCreated", payload: { orderId: cmd.orderId, shipmentId, trackingNumber } });
    });
  };
}
