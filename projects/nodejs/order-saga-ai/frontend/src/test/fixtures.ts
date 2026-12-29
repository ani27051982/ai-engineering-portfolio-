// Backend-shaped response fixtures for frontend tests: health, orders,
// decisions, reviews and stats.
//
// Author: Animesh Kumar Dubey

import type {
  DecisionRecord,
  DeadLetter,
  Health,
  MessagingStats,
  OrderSummary,
  OrderView,
  Product,
  Review,
} from '../api/types';

/** Response bodies shaped like the backend's, for the mocked API in tests. */
export const health: Health = {
  status: 'ok',
  transport: 'queue',
  database: 'sqlite',
  redis: 'off',
  agent: { provider: 'stub', model: 'rule-based stand-in (not a model)' },
  queueDepth: 0,
  outboxPending: 1,
  deadLetters: 1,
  openReviews: 2,
};

export const orders: OrderSummary[] = [
  {
    id: 'ord-0000000b',
    customerId: 'cust-044',
    status: 'on_hold',
    sagaState: 'AWAITING_HUMAN',
    totalCents: 18900,
    createdAt: 1_797_400_001_000,
    updatedAt: 1_797_400_002_000,
  },
  {
    id: 'ord-0000000a',
    customerId: 'cust-042',
    status: 'completed',
    sagaState: 'COMPLETED',
    totalCents: 22700,
    createdAt: 1_797_400_000_000,
    updatedAt: 1_797_400_000_500,
  },
];

export const products: Product[] = [
  {
    sku: 'TENT-2P',
    name: 'Two-person trail tent',
    priceCents: 18900,
    available: 10,
    substitutes: [],
  },
  {
    sku: 'BOTTLE-1L',
    name: 'One litre water bottle',
    priceCents: 1900,
    available: 50,
    substitutes: [],
  },
  {
    sku: 'STOVE-MINI',
    name: 'Mini canister stove',
    priceCents: 4900,
    available: 2,
    substitutes: [],
  },
];

export const acceptedDecision: DecisionRecord = {
  issueId: 'ord-0000000c-issue-1',
  orderId: 'ord-0000000c',
  createdAt: 1_797_400_003_000,
  decision: {
    issueId: 'ord-0000000c-issue-1',
    orderId: 'ord-0000000c',
    trigger: 'stock_shortage',
    proposed: {
      category: 'stock_shortage',
      action: 'ship_partial',
      rationale: 'Part of the order is available; ship it and refund the rest.',
      confidence: 0.78,
      customer_message: 'Part of order ord-0000000c is out of stock.',
    },
    category: 'stock_shortage',
    action: 'ship_partial',
    outcome: 'accepted',
    reasons: [],
    rationale: 'Part of the order is available; ship it and refund the rest.',
    confidence: 0.78,
    customerMessage: 'Part of order ord-0000000c is out of stock. We are shipping what we have.',
    refundCents: 4900,
    substitutionCostCents: 0,
    provider: 'stub',
    reviewRequired: false,
  },
};

export const escalatedDecision: DecisionRecord = {
  issueId: 'ord-0000000d-issue-1',
  orderId: 'ord-0000000d',
  createdAt: 1_797_400_004_000,
  decision: {
    issueId: 'ord-0000000d-issue-1',
    orderId: 'ord-0000000d',
    trigger: 'stock_shortage',
    proposed: {
      category: 'stock_shortage',
      action: 'ship_partial',
      rationale: 'Ship what is in stock.',
      confidence: 0.78,
      customer_message: 'Partial shipment.',
    },
    category: 'stock_shortage',
    action: 'escalate_to_human',
    outcome: 'escalated',
    reasons: ['low_confidence'],
    rationale: 'Ship what is in stock.',
    confidence: 0.78,
    customerMessage: 'Thank you for your order ord-0000000d. A member of our team will review it.',
    refundCents: 0,
    substitutionCostCents: 0,
    provider: 'stub',
    reviewRequired: true,
  },
};

export const cancelledOrder: OrderView = {
  id: 'ord-0000000e',
  customerId: 'cust-045',
  status: 'cancelled',
  totalCents: 1900,
  lines: [{ sku: 'BOTTLE-1L', quantity: 1, unitPriceCents: 1900 }],
  note: null,
  traceId: '28b9a6d3d8bedf7d5c61895801faff0a',
  placedBy: null,
  saga: {
    state: 'CANCELLED',
    completedSteps: [],
    pendingIssueId: null,
    paymentAttempts: 1,
    paymentRetries: 0,
    trackingNumber: null,
    cancelReason: 'step failed: CreateShipment was dead-lettered',
  },
  timeline: [
    {
      at: '2026-12-16T04:47:35.100Z',
      direction: 'out',
      type: 'ReserveInventory',
      state: 'RESERVING_INVENTORY',
      messageId: 'm1',
      detail: { lines: 1 },
    },
    {
      at: '2026-12-16T04:47:35.200Z',
      direction: 'in',
      type: 'InventoryReserved',
      state: 'RESERVING_INVENTORY',
      messageId: 'm2',
      detail: null,
    },
    {
      at: '2026-12-16T04:47:35.300Z',
      direction: 'out',
      type: 'CreateShipment',
      state: 'CREATING_SHIPMENT',
      messageId: 'm3',
      detail: null,
    },
    {
      at: '2026-12-16T04:47:36.000Z',
      direction: 'in',
      type: 'StepDeadLettered',
      state: 'CREATING_SHIPMENT',
      messageId: 'm4',
      detail: { commandType: 'CreateShipment' },
    },
    {
      at: '2026-12-16T04:47:36.100Z',
      direction: 'out',
      type: 'VoidPayment',
      state: 'COMPENSATING',
      messageId: 'm5',
      detail: null,
    },
    {
      at: '2026-12-16T04:47:36.200Z',
      direction: 'in',
      type: 'PaymentVoided',
      state: 'COMPENSATING',
      messageId: 'm6',
      detail: null,
    },
    {
      at: '2026-12-16T04:47:36.300Z',
      direction: 'out',
      type: 'ReleaseInventory',
      state: 'COMPENSATING',
      messageId: 'm7',
      detail: null,
    },
    {
      at: '2026-12-16T04:47:36.400Z',
      direction: 'in',
      type: 'InventoryReleased',
      state: 'CANCELLED',
      messageId: 'm8',
      detail: null,
    },
  ],
};

export const openReview: Review = {
  id: 'rev-ecf7618b',
  issueId: 'ord-0000000b-issue-1',
  orderId: 'ord-0000000b',
  trigger: 'payment_declined',
  category: 'payment_declined',
  proposedAction: 'escalate_to_human',
  reasons: ['agent_escalated'],
  allowedActions: ['retry_payment', 'request_customer_info', 'cancel_and_refund'],
  status: 'open',
  resolutionAction: null,
  reviewer: null,
  note: null,
  createdAt: 1_797_400_002_000,
  resolvedAt: null,
};

export const deadLetter: DeadLetter = {
  id: 1,
  messageId: '551d3c54-0000-4000-8000-000000000001',
  topic: 'shipping.commands',
  type: 'CreateShipment',
  payload: { orderId: 'ord-0000000e' },
  headers: { orderId: 'ord-0000000e' },
  attempts: 5,
  lastError: 'carrier label service unavailable',
  deadAt: 1_797_396_460_483,
  replayedAt: null,
  replayedBy: null,
};

export const kafkaStats: MessagingStats = {
  transport: 'kafka',
  consumers: [
    {
      name: 'shipping',
      topic: 'shipping.commands',
      processed: 1,
      duplicates: 0,
      retried: 4,
      deadLettered: 1,
      poison: 0,
    },
    {
      name: 'saga',
      topic: 'saga.replies',
      processed: 15,
      duplicates: 1,
      retried: 0,
      deadLettered: 0,
      poison: 0,
    },
  ],
  relay: { pending: 0, published: 75, sendErrors: 0, rejectedOnProduce: 0 },
  deadLetterRecorder: { recorded: 1, duplicates: 0 },
  lag: [
    {
      group: 'order-saga.shipping',
      topic: 'shipping.commands',
      lag: 0,
      partitions: [{ partition: 1, committed: 4, high: 4, lag: 0 }],
    },
    {
      group: 'order-saga.saga',
      topic: 'saga.replies',
      lag: 2,
      partitions: [{ partition: 0, committed: 10, high: 12, lag: 2 }],
    },
  ],
};
