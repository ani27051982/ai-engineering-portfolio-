// Synthetic API payloads for frontend tests: model info, stats, decision events
// and review cases.
//
// Author: Animesh Kumar Dubey

import { DecisionEvent, Me, ModelInfo, ReviewCase, Stats } from '../app/core/api.models';

/** What the service says of itself when sign-in is off: this computer, every role. */
export const LOCAL_USER: Me = {
  signIn: false,
  name: 'local',
  fullName: 'Local user',
  roles: ['admin', 'analyst', 'payment-switch', 'viewer'],
};

export const person = (...roles: string[]): Me => ({
  signIn: true,
  name: 'anna',
  fullName: 'Anna Analyst',
  roles,
});

/** Synthetic API payloads shaped like the service's responses. */
export const MODEL: ModelInfo = {
  modelVersion: 'fraud-lr-1.0.0',
  modelType: 'logistic_regression',
  schemaVersion: 1,
  intercept: -4.6343,
  timeoutMs: 50,
  features: [
    { name: 'log_amount', reasonCode: 'HIGH_AMOUNT', coefficient: 0.498, mean: 3.64, std: 0.963 },
    {
      name: 'txn_count_1h',
      reasonCode: 'VELOCITY_1H',
      coefficient: 1.064,
      mean: 0.443,
      std: 0.806,
    },
    {
      name: 'mcc_grocery',
      reasonCode: 'RISKY_MERCHANT_GROCERY',
      coefficient: -0.262,
      mean: 0.296,
      std: 0.457,
    },
  ],
  thresholds: { review: 0.297, decline: 0.8, exportedReview: 0.297 },
  rules: {
    blockedCountries: ['KP', 'IR', 'SY'],
    maxAmount: 10000,
    fallbackReviewAmount: 2000,
    fallbackVelocity1hLimit: 5,
  },
  stores: [],
  faultInjectionEnabled: true,
};

export const STATS: Stats = {
  total: 4,
  byDecision: { APPROVE: 2, REVIEW: 1, DECLINE: 1 },
  fallbacks: 0,
  idempotentReplays: 1,
  pendingReviews: 1,
  latencyMs: { samples: 4, p50: 1.25, p95: 13.2, p99: 13.2, max: 13.2 },
  modelVersion: 'fraud-lr-1.0.0',
  thresholds: { review: 0.297, decline: 0.8 },
};

export function decisionEvent(
  sequence: number,
  overrides: Partial<DecisionEvent> = {},
): DecisionEvent {
  const transactionId = overrides.transactionId ?? `tx-${sequence}`;
  return {
    sequence,
    type: 'DECISION',
    recordedAt: '2026-12-16T10:00:0' + (sequence % 10) + 'Z',
    transactionId,
    accountId: 'acct-demo-001',
    transaction: {
      transactionId,
      accountId: 'acct-demo-001',
      amount: 42.5,
      currency: 'EUR',
      merchantCategory: 'grocery',
      country: 'DE',
      deviceId: 'dev-phone-01',
      timestamp: '2026-12-16T09:59:00Z',
    },
    decision: 'APPROVE',
    score: 0.034,
    reasons: ['HIGH_AMOUNT'],
    fallbackUsed: false,
    modelVersion: 'fraud-lr-1.0.0',
    ...overrides,
  };
}

export function reviewCase(id: string, overrides: Partial<ReviewCase> = {}): ReviewCase {
  return {
    id,
    accountId: 'acct-demo-002',
    amount: 899,
    currency: 'EUR',
    score: 0.41,
    reasons: ['NEW_DEVICE', 'NIGHT_TIME', 'RISKY_MERCHANT_ELECTRONICS'],
    createdAt: '2026-12-16T10:00:00Z',
    status: 'PENDING',
    outcome: null,
    note: null,
    resolvedAt: null,
    resolvedBy: null,
    ...overrides,
  };
}
