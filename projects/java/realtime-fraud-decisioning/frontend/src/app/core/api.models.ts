// Author: Animesh Kumar Dubey

/** Types of the fraud decisioning API, written from the service's records (dev.frauddecisioning.*). */

/** A role of a person; the payment switch has one of its own and never opens these pages. */
export type Role = 'viewer' | 'analyst' | 'admin';

/** GET /v1/me (api.MeController.MeView): who is signed in. `signIn` is false when sign-in is off. */
export interface Me {
  signIn: boolean;
  name: string;
  fullName: string;
  roles: string[];
}

export type Decision = 'APPROVE' | 'REVIEW' | 'DECLINE';
export const DECISIONS: readonly Decision[] = ['APPROVE', 'REVIEW', 'DECLINE'];

/** POST /v1/transactions/score body (api.ScoreRequest). */
export interface ScoreRequest {
  transactionId: string;
  accountId: string;
  amount: number;
  currency: string;
  merchantCategory: string;
  country: string;
  deviceId: string;
  /** ISO-8601 instant. */
  timestamp: string;
}

/** decision.ScoreResponse. `score` is null when the model was not used (fallback). */
export interface ScoreResponse {
  transactionId: string;
  decision: Decision;
  score: number | null;
  reasons: string[];
  modelVersion: string;
  latencyMs: number;
  fallbackUsed: boolean;
}

/** A score response plus the Idempotent-Replay header: true when the same transactionId was decided before. */
export interface ScoreResult {
  response: ScoreResponse;
  idempotentReplay: boolean;
}

export type ReviewStatus = 'PENDING' | 'RESOLVED';

/** review.ReviewCase; the id is the transaction id. */
export interface ReviewCase {
  id: string;
  accountId: string;
  amount: number;
  currency: string;
  score: number | null;
  reasons: string[];
  createdAt: string;
  status: ReviewStatus;
  outcome: Decision | null;
  note: string | null;
  resolvedAt: string | null;
  /** The name of the analyst; null while it waits, and for cases from before there was a sign-in. */
  resolvedBy: string | null;
}

export interface LatencySummary {
  samples: number;
  p50: number;
  p95: number;
  p99: number;
  max: number;
}

/** GET /v1/stats: counters since this instance started and latency percentiles over its recent decisions. */
export interface Stats {
  total: number;
  byDecision: Record<Decision, number>;
  fallbacks: number;
  idempotentReplays: number;
  pendingReviews: number;
  latencyMs: LatencySummary;
  modelVersion: string;
  thresholds: { review: number; decline: number };
}

export interface TransactionView {
  transactionId: string;
  /** Null for everybody but an analyst, like the device. */
  accountId: string | null;
  amount: number;
  currency: string;
  merchantCategory: string;
  country: string;
  deviceId: string | null;
  timestamp: string;
}

/** events.DecisionEvent: one entry of the decision event stream (GET /v1/admin/events, oldest first). */
export interface DecisionEvent {
  sequence: number;
  type: 'DECISION' | 'REVIEW_RESOLVED';
  recordedAt: string;
  transactionId: string;
  accountId: string | null;
  transaction: TransactionView | null;
  decision: Decision;
  score: number | null;
  reasons: string[];
  fallbackUsed: boolean;
  modelVersion: string | null;
}

/** features.AccountView: what the feature store retains for an account. */
export interface AccountView {
  accountId: string;
  transactionsRetained: number;
  amountRetained: number;
  lastDeviceId: string | null;
  lastCountry: string | null;
  lastSeen: string | null;
}

export interface ModelFeature {
  name: string;
  reasonCode: string;
  coefficient: number;
  mean: number;
  std: number;
}

/** GET /v1/model (api.ModelInfoController.ModelInfo). */
export interface ModelInfo {
  modelVersion: string;
  modelType: string;
  schemaVersion: number;
  intercept: number;
  timeoutMs: number;
  features: ModelFeature[];
  thresholds: { review: number; decline: number; exportedReview: number };
  rules: {
    blockedCountries: string[];
    maxAmount: number;
    fallbackReviewAmount: number;
    fallbackVelocity1hLimit: number;
  };
  /** Active platform stores (postgres, redis, kafka); empty when everything runs in memory. */
  stores: string[];
  faultInjectionEnabled: boolean;
}

export type FaultMode = 'NONE' | 'ERROR' | 'SLOW';

/** RFC 9457 problem details as returned by the service's ApiExceptionHandler. */
export interface ProblemBody {
  type?: string;
  title?: string;
  status?: number;
  detail?: string;
  instance?: string;
  errors?: { field: string; message: string }[];
}
