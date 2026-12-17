// Author: Animesh Kumar Dubey

/** The synthetic commerce backend of Kestrel Electronics, a fictional online electronics store. */
import type { Tier } from "../config.js";

export interface Customer {
  id: string;
  name: string;
  email: string;
  /** The second identity factor: a customer verifies with email plus postcode. */
  postcode: string;
  phone: string;
  tier: Tier;
  /** Set by the (simulated) fraud team; refunds and credits for flagged customers go to a human. */
  fraudFlag: boolean;
  storeCreditCents: number;
  preferredLanguage: string;
  createdAt: string;
}

export type ProductCategory =
  | "audio"
  | "laptop"
  | "phone"
  | "tablet"
  | "tv"
  | "monitor"
  | "wearable"
  | "camera"
  | "smart_home"
  | "networking"
  | "accessory"
  | "gift_card";

export interface Product {
  sku: string;
  name: string;
  category: ProductCategory;
  priceCents: number;
  returnWindowDays: number;
  finalSale: boolean;
  warrantyMonths: number;
}

export interface OrderItem {
  sku: string;
  name: string;
  qty: number;
  unitPriceCents: number;
}

export type OrderStatus = "processing" | "shipped" | "delivered" | "cancelled";

export interface Order {
  id: string;
  customerId: string;
  status: OrderStatus;
  placedAt: string;
  deliveredAt?: string;
  items: OrderItem[];
  totalCents: number;
}

export type ShipmentStatus = "label_created" | "in_transit" | "delayed" | "out_for_delivery" | "delivered" | "lost";

export interface ShipmentEvent {
  at: string;
  location: string;
  description: string;
}

export interface Shipment {
  id: string;
  orderId: string;
  carrier: string;
  trackingNumber: string;
  status: ShipmentStatus;
  estimatedDelivery?: string;
  events: ShipmentEvent[];
}

export interface Payment {
  id: string;
  orderId: string;
  method: "card" | "paypal" | "gift_card";
  cardLast4?: string;
  amountCents: number;
  /** A second capture of the same amount by mistake (0 when there is none). */
  duplicateChargeCents: number;
  refundedCents: number;
  capturedAt: string;
}

export type ReturnStatus = "requested" | "label_sent" | "received" | "refunded" | "rejected";
export type ReturnReason = "changed_mind" | "damaged" | "defective" | "wrong_item" | "not_as_described";

export interface ReturnRecord {
  id: string;
  orderId: string;
  customerId: string;
  sku: string;
  qty: number;
  reason: ReturnReason;
  status: ReturnStatus;
  createdAt: string;
  labelUrl?: string;
}

export type RefundReason = "return" | "lost_package" | "duplicate_charge" | "price_adjustment" | "goodwill";

export interface Refund {
  id: string;
  orderId: string;
  amountCents: number;
  reason: RefundReason;
  idempotencyKey: string;
  createdAt: string;
  approvedBy?: string;
}

export type CreditReason = "delay" | "goodwill" | "service_failure";

export interface StoreCredit {
  id: string;
  customerId: string;
  amountCents: number;
  reason: CreditReason;
  idempotencyKey: string;
  createdAt: string;
  approvedBy?: string;
}

export interface Dataset {
  businessDate: string;
  customers: Customer[];
  products: Product[];
  orders: Order[];
  shipments: Shipment[];
  payments: Payment[];
  returns: ReturnRecord[];
  refunds: Refund[];
}

/** Result of an action that carries an idempotency key: `replayed` is true when the key was seen before. */
export interface Idempotent<T> {
  value: T;
  replayed: boolean;
}

export interface CommerceStore {
  readonly kind: "memory" | "postgres";
  findCustomerByEmail(email: string): Promise<Customer | undefined>;
  getCustomer(id: string): Promise<Customer | undefined>;
  getProduct(sku: string): Promise<Product | undefined>;
  getOrder(id: string): Promise<Order | undefined>;
  listOrders(customerId: string): Promise<Order[]>;
  getShipment(orderId: string): Promise<Shipment | undefined>;
  getPayment(orderId: string): Promise<Payment | undefined>;
  listReturns(filter: { customerId?: string; orderId?: string }): Promise<ReturnRecord[]>;
  listRefunds(orderId: string): Promise<Refund[]>;
  createReturn(
    input: Omit<ReturnRecord, "id" | "status" | "createdAt" | "labelUrl">,
    idempotencyKey: string,
    at: string,
  ): Promise<Idempotent<ReturnRecord>>;
  issueRefund(input: Omit<Refund, "id" | "createdAt">, at: string): Promise<Idempotent<Refund>>;
  applyStoreCredit(input: Omit<StoreCredit, "id" | "createdAt">, at: string): Promise<Idempotent<StoreCredit>>;
  close?(): Promise<void>;
}
