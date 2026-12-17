// Angular service for the fraud API: signal resources for page reads and
// observables for scoring and reviews.
//
// Author: Animesh Kumar Dubey

import { HttpClient, HttpResourceRef, httpResource } from '@angular/common/http';
import { Injectable, Signal, computed, inject } from '@angular/core';
import { Observable, map } from 'rxjs';
import {
  AccountView,
  Decision,
  DecisionEvent,
  FaultMode,
  ModelInfo,
  ReviewCase,
  ReviewStatus,
  ScoreRequest,
  ScoreResponse,
  ScoreResult,
  Stats,
} from './api.models';

/**
 * Path prefix of the fraud API as seen by the browser. nginx (container) and the dev server proxy (ng serve)
 * forward /api/* to the service with the prefix removed, so the browser never needs CORS.
 */
export const API_BASE = '/api';

/**
 * A read from the API as signals. Unlike a raw resource, `value` never throws: it is undefined while loading or
 * failed, and `error` says why.
 */
export interface ApiResource<T> {
  readonly value: Signal<T | undefined>;
  readonly error: Signal<unknown>;
  readonly isLoading: Signal<boolean>;
  reload(): void;
}

function wrap<T>(ref: HttpResourceRef<T | undefined>): ApiResource<T> {
  return {
    value: computed(() => (ref.hasValue() ? ref.value() : undefined)),
    error: ref.error,
    isLoading: ref.isLoading,
    reload: () => {
      ref.reload();
    },
  };
}

/** Typed client for the fraud decisioning API: resources for reads that pages render, observables for the rest. */
@Injectable({ providedIn: 'root' })
export class FraudApi {
  private readonly http = inject(HttpClient);

  modelResource(): ApiResource<ModelInfo> {
    return wrap(httpResource<ModelInfo>(() => API_BASE + '/v1/model'));
  }

  reviewsResource(status: Signal<ReviewStatus>): ApiResource<ReviewCase[]> {
    return wrap(
      httpResource<ReviewCase[]>(() => ({
        url: API_BASE + '/v1/reviews',
        params: { status: status() },
      })),
    );
  }

  /** Only exists when the service runs with fault injection enabled (the demo profile). */
  faultModeResource(enabled: Signal<boolean>): ApiResource<{ mode: FaultMode }> {
    return wrap(
      httpResource<{ mode: FaultMode }>(() =>
        enabled() ? API_BASE + '/v1/admin/fault-injection' : undefined,
      ),
    );
  }

  stats(): Observable<Stats> {
    return this.http.get<Stats>(API_BASE + '/v1/stats');
  }

  /** The newest `limit` decision events (1 to 1000), oldest first as the API returns them. */
  events(limit: number): Observable<DecisionEvent[]> {
    return this.http.get<DecisionEvent[]>(API_BASE + '/v1/admin/events', { params: { limit } });
  }

  score(request: ScoreRequest): Observable<ScoreResult> {
    return this.http
      .post<ScoreResponse>(API_BASE + '/v1/transactions/score', request, { observe: 'response' })
      .pipe(
        map((res) => ({
          response: res.body as ScoreResponse,
          idempotentReplay: res.headers.get('Idempotent-Replay') === 'true',
        })),
      );
  }

  accountFeatures(accountId: string): Observable<AccountView> {
    return this.http.get<AccountView>(
      `${API_BASE}/v1/admin/features/${encodeURIComponent(accountId)}`,
    );
  }

  resolveReview(
    id: string,
    outcome: Exclude<Decision, 'REVIEW'>,
    note: string,
  ): Observable<ReviewCase> {
    return this.http.post<ReviewCase>(`${API_BASE}/v1/reviews/${encodeURIComponent(id)}/resolve`, {
      outcome,
      note: note || null,
    });
  }

  setFaultMode(mode: FaultMode): Observable<{ mode: FaultMode }> {
    return this.http.put<{ mode: FaultMode }>(API_BASE + '/v1/admin/fault-injection', { mode });
  }
}
