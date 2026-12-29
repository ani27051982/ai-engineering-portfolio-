// Typed fetch calls to the ledger service. Every POST carries an Idempotency-Key; the caller
// keeps the key while the user retries the same action, so a retry after a network error is
// replayed by the server instead of moving money twice.
//
// Author: Animesh Kumar Dubey

import type {
  Balance,
  LedgerTransaction,
  ListResponse,
  Me,
  Merchant,
  Mutation,
  NewPayment,
  Payment,
  PostingsResponse,
  Problem,
  ReconciliationReport,
  ReconciliationRun,
  Stats,
  TrialBalance,
} from './types';

/** Same-origin prefix: Vite's dev proxy and the sign-in gateway both forward /api/* to the service. */
export const API_BASE = '/api';

export class ApiError extends Error {
  /** HTTP status, or 0 when the API could not be reached at all. */
  readonly status: number;
  /** The problem+json `code`, for example `illegal_transition`. */
  readonly code: string | null;
  readonly problem: Problem | null;

  constructor(status: number, message: string, problem: Problem | null = null) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.problem = problem;
    this.code = problem?.code ?? null;
  }

  get offline(): boolean {
    return this.status === 0 || this.status === 502 || this.status === 504;
  }
}

/** A fresh key for one user action (one click of a button, not one HTTP attempt). */
export function newIdempotencyKey(prefix = 'ui'): string {
  return `${prefix}-${crypto.randomUUID()}`;
}

/**
 * The gateway answers a change only when its own cookie comes back in this header, which another
 * site cannot do. Without a gateway there is no cookie and no header.
 */
function forgeryHeader(): Record<string, string> {
  const token = /(?:^|; )XSRF-TOKEN=([^;]+)/.exec(document.cookie)?.[1];
  return token ? { 'X-XSRF-TOKEN': token } : {};
}

async function request(path: string, init: RequestInit = {}, base = API_BASE): Promise<Response> {
  let response: Response;
  try {
    response = await fetch(`${base}${path}`, init);
  } catch {
    throw new ApiError(0, 'The ledger service cannot be reached. Is it running?');
  }
  if (response.ok) return response;
  let message = `${response.status} ${response.statusText}`.trim();
  let problem: Problem | null = null;
  try {
    problem = (await response.json()) as Problem;
    message = problem.detail ?? problem.title ?? message;
  } catch {
    /* not JSON: a proxy's error page, for example */
  }
  if (response.status === 502 || response.status === 504)
    message = 'The ledger service is not answering (the proxy got no response).';
  throw new ApiError(response.status, message, problem);
}

async function json<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await request(path, init);
  return (await response.json()) as T;
}

async function post<T>(
  path: string,
  key: string,
  body: BodyInit,
  contentType: string,
  headers: Record<string, string> = {},
): Promise<Mutation<T>> {
  const response = await request(path, {
    method: 'POST',
    headers: {
      ...headers,
      ...forgeryHeader(),
      'Content-Type': contentType,
      'Idempotency-Key': key,
    },
    body,
  });
  return {
    body: (await response.json()) as T,
    status: response.status,
    replayed: response.headers.get('Idempotent-Replayed') === 'true',
    idempotencyKey: key,
  };
}

function postJson<T>(path: string, key: string, body: unknown): Promise<Mutation<T>> {
  return post<T>(path, key, JSON.stringify(body), 'application/json');
}

const enc = encodeURIComponent;

export function getMe(): Promise<Me> {
  return json<Me>('/v1/me');
}

/** Ends the session at the gateway. False: Keycloak could not be told, so it may still know them. */
export async function signOut(): Promise<boolean> {
  try {
    const response = await request(
      '/sign-out',
      { method: 'POST', headers: forgeryHeader() },
      '/auth',
    );
    const body = (await response.json()) as { signedOutEverywhere?: boolean };
    return body.signedOutEverywhere !== false;
  } catch (error) {
    if (error instanceof ApiError && error.status === 401) return true; // it had ended by itself
    throw error;
  }
}

export function getStats(): Promise<Stats> {
  return json<Stats>('/v1/stats');
}

export async function listMerchants(): Promise<Merchant[]> {
  return (await json<ListResponse<Merchant>>('/v1/merchants')).items;
}

export interface PaymentFilter {
  state?: string | undefined;
  merchantId?: string | undefined;
  limit?: number | undefined;
}

export async function listPayments({
  state,
  merchantId,
  limit,
}: PaymentFilter): Promise<Payment[]> {
  const q = new URLSearchParams();
  if (state) q.set('state', state);
  if (merchantId) q.set('merchant_id', merchantId);
  if (limit) q.set('limit', String(limit));
  const qs = q.toString();
  return (await json<ListResponse<Payment>>(`/v1/payments${qs ? `?${qs}` : ''}`)).items;
}

export function getPayment(id: string): Promise<Payment> {
  return json<Payment>(`/v1/payments/${enc(id)}`);
}

export function createPayment(body: NewPayment, key: string): Promise<Mutation<Payment>> {
  return postJson<Payment>('/v1/payments', key, body);
}

export function capturePayment(id: string, amount: number | null, key: string) {
  return postJson<Payment>(`/v1/payments/${enc(id)}/capture`, key, amount ? { amount } : {});
}

export function voidPayment(id: string, key: string) {
  return postJson<Payment>(`/v1/payments/${enc(id)}/void`, key, {});
}

export function refundPayment(id: string, amount: number, reason: string, key: string) {
  return postJson<Payment>(`/v1/payments/${enc(id)}/refunds`, key, { amount, reason });
}

export function getTransaction(id: string): Promise<LedgerTransaction> {
  return json<LedgerTransaction>(`/v1/ledger/transactions/${enc(id)}`);
}

export function getTrialBalance(): Promise<TrialBalance> {
  return json<TrialBalance>('/v1/ledger/trial-balance');
}

export async function listBalances(): Promise<Balance[]> {
  return (await json<ListResponse<Balance>>('/v1/accounts/balances')).items;
}

export function getPostings(accountId: string, limit = 50): Promise<PostingsResponse> {
  return json<PostingsResponse>(`/v1/accounts/${enc(accountId)}/postings?limit=${limit}`);
}

export async function listReconciliations(): Promise<ReconciliationRun[]> {
  return (await json<ListResponse<ReconciliationRun>>('/v1/reconciliations')).items;
}

export function getReconciliation(id: string): Promise<ReconciliationReport> {
  return json<ReconciliationReport>(`/v1/reconciliations/${enc(id)}`);
}

/**
 * Sends the CSV as text/csv. 201 for a new run; 200 when the same file was reconciled before. The
 * name is percent-encoded, because a header value cannot hold letters outside Latin-1.
 */
export function reconcile(
  csv: string | ArrayBuffer,
  fileName: string,
  key: string,
): Promise<Mutation<ReconciliationReport>> {
  return post<ReconciliationReport>('/v1/reconciliations', key, csv, 'text/csv', {
    'X-File-Name': enc(fileName),
  });
}
