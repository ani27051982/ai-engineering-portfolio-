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
  /** The part of the order's price adjustments that these units had when they went into the return. */
  adjustedCents?: number;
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
  /** Price adjustments: how much was paid back per SKU, so a later return is not refunded at the full price. */
  items?: Record<string, number>;
}

export type CreditReason = "delay" | "goodwill" | "service_failure";

export interface StoreCredit {
  id: string;
  customerId: string;
  /** The order the credit is for. Credits written before this field existed have none. */
  orderId?: string;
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

/** What a decision about a customer's money or returns is based on: the order's whole history and the credits. */
export interface CommerceFacts {
  customer?: Customer;
  order?: Order;
  payment?: Payment;
  shipment?: Shipment;
  /** Returns and refunds of the order. */
  returns: ReturnRecord[];
  refunds: Refund[];
  /** Products of the order's items, by SKU. */
  products: Map<string, Product>;
  /** Every store credit of the customer, and every goodwill refund on any of their orders. */
  credits: StoreCredit[];
  goodwillRefunds: Refund[];
}

/**
 * Called by an action inside the transaction that records it, with facts read under the customer's
 * lock. It throws (ActionRefusedError) to stop the action; nothing is written then.
 */
export type ActionGuard = (facts: CommerceFacts) => void;

export type ReturnInput = Omit<ReturnRecord, "id" | "status" | "createdAt" | "labelUrl" | "adjustedCents">;
export type RefundInput = Omit<Refund, "id" | "createdAt" | "items"> & {
  /** Reason return: the return this pays for. Needed only when the amount does not say which. */
  returnId?: string;
};
export type CreditInput = Omit<StoreCredit, "id" | "createdAt">;

/**
 * Every action takes the customer's lock, answers a repeated key with the first result, and otherwise
 * decides against the whole history (commerce/ledger.ts, then the caller's guard) before it writes.
 */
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
  loadFacts(customerId?: string, orderId?: string): Promise<CommerceFacts>;
  createReturn(
    input: ReturnInput,
    idempotencyKey: string,
    at: string,
    guard?: ActionGuard,
  ): Promise<Idempotent<ReturnRecord>>;
  issueRefund(input: RefundInput, at: string, guard?: ActionGuard): Promise<Idempotent<Refund>>;
  applyStoreCredit(input: CreditInput, at: string, guard?: ActionGuard): Promise<Idempotent<StoreCredit>>;
  /** What an action with this key wrote, if it ran. */
  findReturnByKey(key: string): Promise<ReturnRecord | undefined>;
  findRefundByKey(key: string): Promise<Refund | undefined>;
  findCreditByKey(key: string): Promise<StoreCredit | undefined>;
  close?(): Promise<void>;
}
