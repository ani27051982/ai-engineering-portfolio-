// Typed API calls and query keys for orders, catalog, agent decisions, reviews
// and dead letters.
//
// Author: Animesh Kumar Dubey

import { getJson, query, request, requestOk } from './http';
import type {
  CreateOrderInput,
  CreateOrderResult,
  DecisionRecord,
  DeadLetter,
  Health,
  MessagingStats,
  OrderStatus,
  OrderSummary,
  OrderView,
  Product,
  Review,
  ResolveReviewInput,
} from './types';

const json = (body: unknown): RequestInit => ({
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify(body),
});

export const api = {
  health: () => getJson<Health>('/health'),
  orders: (params: { status?: OrderStatus; limit?: number } = {}) =>
    getJson<{ orders: OrderSummary[] }>(`/orders${query(params)}`).then((r) => r.orders),
  order: (id: string) => getJson<OrderView>(`/orders/${encodeURIComponent(id)}`),
  catalog: () => getJson<{ products: Product[] }>('/catalog').then((r) => r.products),
  decisions: (params: { outcome?: 'accepted' | 'escalated'; limit?: number } = {}) =>
    getJson<{ decisions: DecisionRecord[] }>(`/agent/decisions${query(params)}`).then(
      (r) => r.decisions,
    ),
  reviews: (status: 'open' | 'resolved' | 'all') =>
    getJson<{ reviews: Review[] }>(`/reviews${query({ status })}`).then((r) => r.reviews),
  resolveReview: (id: string, input: ResolveReviewInput) =>
    requestOk<Review>(`/reviews/${encodeURIComponent(id)}/resolve`, json(input)).then(
      (r) => r.data,
    ),
  deadLetters: () =>
    getJson<{ deadLetters: DeadLetter[] }>('/dead-letters').then((r) => r.deadLetters),
  replayDeadLetter: (id: number) =>
    requestOk<{ replayed: number }>(`/dead-letters/${id}/replay`, { method: 'POST' }).then(
      (r) => r.data,
    ),
  messagingStats: () => getJson<MessagingStats>('/messaging/stats'),
  /**
   * POST /orders returns 201 (created), 200 with idempotent-replayed: true (same key and body) or
   * 409 (same key, other body, or still in progress); the caller shows each case, so no throw.
   */
  createOrder: async (input: CreateOrderInput, idempotencyKey: string) => {
    const res = await request<
      CreateOrderResult & { error?: string; issues?: { path: string; message: string }[] }
    >('/orders', {
      ...json(input),
      headers: { 'content-type': 'application/json', 'idempotency-key': idempotencyKey },
    });
    return {
      status: res.status,
      replayed: res.headers.get('idempotent-replayed') === 'true',
      body: res.data,
    };
  },
};

/** Query keys in one place so mutations can invalidate exactly what they change. */
export const keys = {
  health: ['health'] as const,
  orders: (status?: OrderStatus) => ['orders', status ?? 'all'] as const,
  order: (id: string) => ['order', id] as const,
  catalog: ['catalog'] as const,
  decisions: (outcome?: string) => ['decisions', outcome ?? 'all'] as const,
  reviews: (status: string) => ['reviews', status] as const,
  deadLetters: ['dead-letters'] as const,
  messaging: ['messaging'] as const,
};
