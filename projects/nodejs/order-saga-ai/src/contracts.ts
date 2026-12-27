// Author: Animesh Kumar Dubey

/** Topics and message payloads exchanged between services. Services share these types, never tables. */

export const TOPICS = {
  inventory: "inventory.commands",
  payments: "payments.commands",
  shipping: "shipping.commands",
  agent: "agent.commands",
  saga: "saga.replies",
} as const;

export interface Line {
  sku: string;
  quantity: number;
  unitPriceCents: number;
}

export interface Address {
  name: string;
  street: string;
  city: string;
  postalCode: string;
  country: string;
}

export type IssueTrigger = "payment_declined" | "stock_shortage" | "address_invalid" | "customer_note";

export interface Shortage {
  sku: string;
  requested: number;
  available: number;
  unitPriceCents: number;
  substitutes: { sku: string; unitPriceCents: number; available: number }[];
}

/** Everything the issue agent is shown. Built by the saga from its own state. */
export interface IssueContext {
  issueId: string;
  orderId: string;
  trigger: IssueTrigger;
  order: {
    customerId: string;
    lines: (Line & { name: string })[];
    totalCents: number;
    note: string | null;
    shippingAddress: Address;
  };
  completedSteps: string[];
  paymentAuthorized: boolean;
  paymentRetries: number;
  failure: {
    declineCode?: string;
    shortages?: Shortage[];
    addressProblems?: string[];
  };
}

// Commands
export interface ReserveInventory { orderId: string; lines: Line[] }
export interface ReleaseInventory { orderId: string }
export interface AuthorizePayment { orderId: string; amountCents: number; paymentToken: string; attempt: number }
export interface VoidPayment { orderId: string; authorizationId: string }
export interface CreateShipment { orderId: string; address: Address; lines: Line[] }
export interface CancelShipment { orderId: string }
export interface ResolveIssue { issueId: string; orderId: string; context: IssueContext }

// Replies to the saga
export interface InventoryReserved { orderId: string }
export interface StockShortage { orderId: string; shortages: Shortage[] }
export interface InventoryReleased { orderId: string }
export interface PaymentAuthorized { orderId: string; authorizationId: string; amountCents: number }
export interface PaymentDeclined { orderId: string; attempt: number; declineCode: string }
export interface PaymentVoided { orderId: string; authorizationId: string }
export interface ShipmentCreated { orderId: string; shipmentId: string; trackingNumber: string }
export interface ShipmentCancelled { orderId: string }
export interface AddressRejected { orderId: string; problems: string[] }
export interface ReviewResolved {
  issueId: string;
  orderId: string;
  reviewId: string;
  action: string;
  substituteSku?: string;
  reviewer: string;
  note?: string;
}
/** messageId is the dead command's own id; messages written before the field existed lack it. */
export interface StepDeadLettered { orderId: string; commandType: string; error: string; messageId?: string }
