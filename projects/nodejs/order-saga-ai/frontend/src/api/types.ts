// Author: Animesh Kumar Dubey

/**
 * Response shapes of the order saga API, written by hand from src/server.ts, src/services/orders.ts,
 * src/agent/service.ts, src/agent/policy.ts and src/system.ts in the backend.
 */

export type OrderStatus = 'processing' | 'on_hold' | 'completed' | 'cancelled';

export type Role = 'viewer' | 'order-desk' | 'reviewer' | 'operator';

/** Who is signed in. Without sign-in it is everybody at this computer, with every role. */
export interface Me {
  signIn: boolean;
  name: string;
  fullName: string;
  roles: Role[];
}

export type SagaState =
  | 'RESERVING_INVENTORY'
  | 'AUTHORIZING_PAYMENT'
  | 'CREATING_SHIPMENT'
  | 'RESOLVING_ISSUE'
  | 'AWAITING_HUMAN'
  | 'AWAITING_CUSTOMER'
  | 'COMPENSATING'
  | 'COMPLETED'
  | 'CANCELLED';

export interface Health {
  status: 'ok';
  transport: 'queue' | 'kafka';
  database: 'sqlite' | 'postgres';
  redis: string;
  agent: { provider: string; model: string };
  queueDepth: number | null;
  outboxPending: number;
  deadLetters: number;
  openReviews: number;
}

export interface OrderSummary {
  id: string;
  customerId: string;
  status: OrderStatus;
  sagaState: SagaState | null;
  totalCents: number;
  createdAt: number;
  updatedAt: number;
}

export interface Line {
  sku: string;
  quantity: number;
  unitPriceCents: number;
}

export interface TimelineEntry {
  at: string;
  direction: 'in' | 'out' | 'ignored';
  type: string;
  state: SagaState;
  messageId: string;
  detail: unknown;
}

export interface OrderView {
  id: string;
  customerId: string;
  status: OrderStatus;
  totalCents: number;
  lines: Line[];
  note: string | null;
  traceId: string | null;
  /** The name of the account that placed it; null without sign-in. */
  placedBy: string | null;
  saga: {
    state: SagaState;
    completedSteps: string[];
    pendingIssueId: string | null;
    paymentAttempts: number;
    paymentRetries: number;
    trackingNumber: string | null;
    cancelReason: string | null;
  };
  timeline: TimelineEntry[];
}

export interface Address {
  name: string;
  street: string;
  city: string;
  postalCode: string;
  country: string;
}

export interface CreateOrderInput {
  customerId: string;
  lines: { sku: string; quantity: number }[];
  paymentToken: string;
  shippingAddress: Address;
  note?: string;
}

export interface CreateOrderResult {
  orderId: string;
  status: OrderStatus;
  traceId: string | null;
}

export interface Product {
  sku: string;
  name: string;
  priceCents: number;
  available: number;
  substitutes: string[];
}

export interface AgentProposal {
  category: string;
  action: string;
  rationale: string;
  confidence: number;
  customer_message: string;
  substitute_sku?: string;
}

/** The guarded decision: what the model proposed, what code allowed, and why. */
export interface GuardedDecision {
  issueId: string;
  orderId: string;
  trigger: string;
  proposed: AgentProposal | null;
  category: string | null;
  action: string;
  outcome: 'accepted' | 'escalated';
  reasons: string[];
  rationale: string;
  confidence: number | null;
  customerMessage: string;
  substituteSku?: string;
  refundCents: number;
  substitutionCostCents: number;
  provider: string;
  reviewRequired: boolean;
}

export interface DecisionRecord {
  issueId: string;
  orderId: string;
  decision: GuardedDecision;
  createdAt: number;
}

export interface Review {
  id: string;
  issueId: string;
  orderId: string;
  trigger: string;
  category: string | null;
  proposedAction: string | null;
  reasons: string[];
  allowedActions: string[];
  status: 'open' | 'resolved';
  resolutionAction: string | null;
  reviewer: string | null;
  note: string | null;
  createdAt: number;
  resolvedAt: number | null;
  /** With sign-in: nobody decides about an order they placed. */
  placedByYou?: boolean;
}

export interface ResolveReviewInput {
  action: string;
  /** Without sign-in only. With it, the API writes down who is signed in. */
  reviewer?: string;
  note?: string;
  substituteSku?: string;
}

export interface DeadLetter {
  id: number;
  messageId: string;
  topic: string;
  type: string;
  payload: unknown;
  headers: Record<string, string | undefined>;
  attempts: number;
  lastError: string | null;
  deadAt: number;
  replayedAt: number | null;
  replayedBy: string | null;
}

export interface ConsumerStats {
  name: string;
  topic: string;
  processed: number;
  duplicates: number;
  retried: number;
  deadLettered: number;
  poison: number;
}

export interface GroupLag {
  group: string;
  topic: string;
  lag: number;
  partitions: { partition: number; committed: number; high: number; lag: number }[];
}

export interface MessagingStats {
  transport: 'queue' | 'kafka';
  consumers: ConsumerStats[];
  relay: { pending: number; published?: number; sendErrors?: number; rejectedOnProduce?: number };
  deadLetterRecorder?: { recorded: number; duplicates: number };
  lag: GroupLag[] | null;
  lagError?: string;
}
