// Types of the JSON the Spring Boot service returns (dev.akdubey.ledger.api.Views and friends).
// Money is always an integer number of minor units plus an ISO 4217 currency.
//
// Author: Animesh Kumar Dubey

export type Currency = 'USD' | 'EUR' | 'INR' | 'GBP';

export const PAYMENT_STATES = [
  'CREATED',
  'AUTHORIZED',
  'CAPTURED',
  'SETTLED',
  'VOIDED',
  'FAILED',
  'PARTIALLY_REFUNDED',
  'REFUNDED',
] as const;

export type PaymentState = (typeof PAYMENT_STATES)[number];

export type Role = 'auditor' | 'payments-operator' | 'finance' | 'admin' | 'merchant';

/** Whoever is signed in, or the local user when sign-in is off. */
export interface Me {
  sign_in: boolean;
  name: string;
  full_name: string;
  roles: Role[];
  merchant_id: string | null;
}

export interface PaymentEvent {
  seq: number;
  event_id: string;
  from_state: PaymentState | null;
  to_state: PaymentState;
  amount: number;
  ledger_transaction_id: string | null;
  reason: string | null;
  created_at: string;
  /** Who took the step; null for steps from before there was a sign-in. */
  by?: string | null;
}

export interface Payment {
  id: string;
  merchant_id: string;
  amount: number;
  currency: Currency;
  state: PaymentState;
  authorized_amount: number;
  captured_amount: number;
  refunded_amount: number;
  refundable_amount: number;
  fee_amount: number;
  settled_amount: number;
  processor_ref: string | null;
  customer_ref: string | null;
  description: string | null;
  failure_reason: string | null;
  allowed_transitions: PaymentState[];
  created_at: string;
  updated_at: string;
  /** Present on GET /v1/payments/{id}; null in lists. */
  history: PaymentEvent[] | null;
  ledger_transaction_ids: string[] | null;
}

export interface ListResponse<T> {
  items: T[];
  count: number;
}

export interface Merchant {
  id: string;
  name: string;
  fee_bps: number;
  fee_fixed: number;
  created_at: string;
}

export type Direction = 'DEBIT' | 'CREDIT';

export interface Posting {
  id: number;
  transaction_id: string;
  account_id: string;
  account_code: string;
  direction: Direction;
  amount: number;
  currency: Currency;
  created_at: string;
}

export interface LedgerTransaction {
  id: string;
  type: string;
  payment_id: string | null;
  description: string | null;
  created_at: string;
  postings: Posting[];
}

export interface Balance {
  account_id: string;
  code: string;
  type: string;
  currency: Currency;
  debit_total: number;
  credit_total: number;
  balance: number;
  version: number;
}

export interface TrialBalanceAccount {
  account_id: string;
  code: string;
  type: string;
  debit_total: number;
  credit_total: number;
  balance: number;
}

export interface TrialBalanceCurrency {
  currency: Currency;
  total_debits: number;
  total_credits: number;
  balanced: boolean;
  accounts: TrialBalanceAccount[];
}

export interface TrialBalance {
  balanced: boolean;
  generated_at: string;
  currencies: TrialBalanceCurrency[];
}

export interface PostingsResponse {
  account_id: string;
  postings: Posting[];
}

export const OUTCOMES = [
  'matched',
  'amount_mismatch',
  'currency_mismatch',
  'missing_in_ledger',
  'missing_in_file',
  'duplicate_in_file',
  'already_settled',
] as const;

export type Outcome = (typeof OUTCOMES)[number];

export interface ReconciliationRow {
  line: number | null;
  outcome: Outcome;
  payment_id: string | null;
  processor_ref: string | null;
  file_amount: number | null;
  ledger_amount: number | null;
  file_currency: string | null;
  ledger_currency: string | null;
  ledger_transaction_id: string | null;
  detail: string | null;
}

export interface ReconciliationRun {
  id: string;
  file_sha256: string;
  file_name: string;
  rows_in_file: number;
  created_at: string;
  /** Who uploaded the file; only the list of runs says it. */
  by?: string | null;
}

export interface ReconciliationReport extends ReconciliationRun {
  summary: Record<Outcome, number>;
  settled_by_currency: Record<string, number>;
  rows: ReconciliationRow[];
}

export interface Stats {
  payments_by_state: Record<PaymentState, number>;
  ledger_transactions: number;
  outbox_pending: number;
  trial_balance_balanced: boolean;
  idempotent_replays: number;
  idempotency_conflicts: number;
  backends: { postgres: boolean; redis: boolean; kafka: boolean };
}

/** RFC 7807 problem+json body, with the service's extra members. */
export interface Problem {
  type?: string;
  title?: string;
  status?: number;
  detail?: string;
  code?: string;
  request_id?: string;
  from_state?: string;
  to_state?: string;
}

export interface NewPayment {
  merchant_id: string;
  amount: number;
  currency: Currency;
  customer_ref?: string;
  description?: string;
  capture?: boolean;
}

/** A mutating call's result: the body plus whether the server replayed a stored response. */
export interface Mutation<T> {
  body: T;
  status: number;
  replayed: boolean;
  idempotencyKey: string;
}
