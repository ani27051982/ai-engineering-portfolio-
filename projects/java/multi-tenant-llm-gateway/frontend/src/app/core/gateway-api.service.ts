// Service for the gateway API: tenant, usage and pipeline resources, key
// checks, chat and key issuing.
//
// Author: Animesh Kumar Dubey

import { HttpClient, HttpResourceRef, httpResource } from '@angular/common/http';
import { Injectable, Signal, computed, inject } from '@angular/core';
import { Observable } from 'rxjs';
import {
  AuditEntry,
  ChatRequest,
  ChatResponse,
  DocumentIngestResponse,
  DocumentSummary,
  IssuedKey,
  PipelineStatus,
  TenantProfile,
  UsageBreakdown,
  UsageRecord,
  UsageSummary,
} from './api.models';
import { CredentialsStore } from './credentials.store';

/**
 * Path prefix of the gateway API as seen by the browser. nginx (container) and the dev server proxy (ng serve)
 * forward /api/* to the gateway with the prefix removed, so the browser never needs CORS.
 */
export const API_BASE = '/api';

/**
 * A read from the API as signals. Unlike a raw resource, `value` never throws: it is undefined while loading, idle
 * (no key yet) or failed, and `error` says why.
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

/**
 * Typed client for the gateway API. Reads are signal based resources that start once an API key is set and reload
 * when it changes; writes return observables.
 */
@Injectable({ providedIn: 'root' })
export class GatewayApi {
  private readonly http = inject(HttpClient);
  private readonly credentials = inject(CredentialsStore);

  /** URL of a tenant endpoint, or undefined (resource stays idle) while no API key is set. */
  private tenantUrl(path: string): string | undefined {
    return this.credentials.hasApiKey() ? API_BASE + path : undefined;
  }

  private adminUrl(path: string): string | undefined {
    return this.credentials.hasAdminKey() ? API_BASE + path : undefined;
  }

  tenantResource(): ApiResource<TenantProfile> {
    return wrap(httpResource<TenantProfile>(() => this.tenantUrl('/v1/tenant')));
  }

  usageResource(): ApiResource<UsageSummary> {
    return wrap(httpResource<UsageSummary>(() => this.tenantUrl('/v1/usage')));
  }

  breakdownResource(): ApiResource<UsageBreakdown> {
    return wrap(httpResource<UsageBreakdown>(() => this.tenantUrl('/v1/usage/breakdown')));
  }

  recordsResource(limit: Signal<number>): ApiResource<UsageRecord[]> {
    return wrap(
      httpResource<UsageRecord[]>(() => {
        const url = this.tenantUrl('/v1/usage/records');
        return url ? { url, params: { limit: limit() } } : undefined;
      }),
    );
  }

  documentsResource(tenantId: Signal<string | undefined>): ApiResource<DocumentSummary[]> {
    return wrap(
      httpResource<DocumentSummary[]>(() => {
        const id = tenantId();
        return id ? this.tenantUrl(`/v1/tenants/${encodeURIComponent(id)}/documents`) : undefined;
      }),
    );
  }

  auditResource(tenantId: Signal<string>, limit: Signal<number>): ApiResource<AuditEntry[]> {
    return wrap(
      httpResource<AuditEntry[]>(() => {
        const url = this.adminUrl('/v1/admin/audit');
        if (!url) {
          return undefined;
        }
        const params: Record<string, string | number> = { limit: limit() };
        if (tenantId()) {
          params['tenantId'] = tenantId();
        }
        return { url, params };
      }),
    );
  }

  pipelineResource(): ApiResource<PipelineStatus> {
    return wrap(httpResource<PipelineStatus>(() => this.adminUrl('/v1/admin/pipeline')));
  }

  /** One-off check of a key before it is stored: GET /v1/tenant with that key. */
  verifyApiKey(apiKey: string): Observable<TenantProfile> {
    return this.http.get<TenantProfile>(API_BASE + '/v1/tenant', {
      headers: { 'X-Api-Key': apiKey },
    });
  }

  /** One-off check of an admin key: GET /v1/admin/pipeline with that key. */
  verifyAdminKey(adminKey: string): Observable<PipelineStatus> {
    return this.http.get<PipelineStatus>(API_BASE + '/v1/admin/pipeline', {
      headers: { 'X-Admin-Key': adminKey },
    });
  }

  chat(request: ChatRequest): Observable<ChatResponse> {
    return this.http.post<ChatResponse>(API_BASE + '/v1/chat', request);
  }

  /** The newest usage records, for looking up the cost of a request that just completed. */
  recentRecords(limit: number): Observable<UsageRecord[]> {
    return this.http.get<UsageRecord[]>(API_BASE + '/v1/usage/records', { params: { limit } });
  }

  ingestDocument(
    tenantId: string,
    documentId: string,
    text: string,
  ): Observable<DocumentIngestResponse> {
    return this.http.post<DocumentIngestResponse>(
      `${API_BASE}/v1/tenants/${encodeURIComponent(tenantId)}/documents`,
      { documentId, text },
    );
  }

  issueApiKey(tenantId: string, label: string): Observable<IssuedKey> {
    return this.http.post<IssuedKey>(
      `${API_BASE}/v1/admin/tenants/${encodeURIComponent(tenantId)}/api-keys`,
      label ? { label } : {},
    );
  }
}
