// Tests for the credentials store, credentials interceptor, toApiProblem and
// the API key guard.
//
// Author: Animesh Kumar Dubey

import {
  HttpClient,
  HttpErrorResponse,
  HttpHeaders,
  provideHttpClient,
  withInterceptors,
} from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import {
  ActivatedRouteSnapshot,
  Router,
  RouterStateSnapshot,
  UrlTree,
  provideRouter,
} from '@angular/router';
import { toApiProblem } from './api-error';
import { credentialsInterceptor } from './credentials.interceptor';
import { CredentialsStore } from './credentials.store';
import { requireApiKey } from './require-api-key.guard';

function setup() {
  sessionStorage.clear();
  TestBed.configureTestingModule({
    providers: [
      provideRouter([]),
      provideHttpClient(withInterceptors([credentialsInterceptor])),
      provideHttpClientTesting(),
    ],
  });
  return {
    store: TestBed.inject(CredentialsStore),
    http: TestBed.inject(HttpClient),
    backend: TestBed.inject(HttpTestingController),
  };
}

describe('CredentialsStore', () => {
  it('keeps trimmed keys in sessionStorage for this tab and clears them', () => {
    const { store } = setup();
    expect(store.hasApiKey()).toBe(false);
    store.setApiKey('  alpha-key ');
    store.setAdminKey('admin');
    expect(store.apiKey()).toBe('alpha-key');
    expect(sessionStorage.getItem('gateway-console.apiKey')).toBe('alpha-key');
    expect(store.hasAdminKey()).toBe(true);

    store.clear();
    expect(store.hasApiKey()).toBe(false);
    expect(store.hasAdminKey()).toBe(false);
    expect(sessionStorage.length).toBe(0);
  });

  it('restores keys already in sessionStorage', () => {
    sessionStorage.clear();
    sessionStorage.setItem('gateway-console.apiKey', 'from-session');
    TestBed.configureTestingModule({});
    expect(TestBed.inject(CredentialsStore).apiKey()).toBe('from-session');
  });
});

describe('credentialsInterceptor', () => {
  it('sends the tenant key to tenant endpoints and the admin key to admin endpoints only', () => {
    const { store, http, backend } = setup();
    store.setApiKey('tenant-key');
    store.setAdminKey('admin-key');

    http.get('/api/v1/usage').subscribe();
    http.get('/api/v1/admin/audit').subscribe();
    http.get('https://example.org/api/v1/usage').subscribe();

    const tenant = backend.expectOne('/api/v1/usage');
    expect(tenant.request.headers.get('X-Api-Key')).toBe('tenant-key');
    expect(tenant.request.headers.has('X-Admin-Key')).toBe(false);
    const admin = backend.expectOne('/api/v1/admin/audit');
    expect(admin.request.headers.get('X-Admin-Key')).toBe('admin-key');
    expect(admin.request.headers.has('X-Api-Key')).toBe(false);
    const other = backend.expectOne('https://example.org/api/v1/usage');
    expect(other.request.headers.keys()).toEqual([]);
    backend.verify();
  });

  it('keeps a key set on the request itself, so a new key can be checked while another is stored', () => {
    const { store, http, backend } = setup();
    store.setApiKey('old-key');
    http.get('/api/v1/tenant', { headers: { 'X-Api-Key': 'new-key' } }).subscribe();
    expect(backend.expectOne('/api/v1/tenant').request.headers.get('X-Api-Key')).toBe('new-key');
  });

  it('adds nothing when no key is set', () => {
    const { http, backend } = setup();
    http.get('/api/v1/usage').subscribe();
    expect(backend.expectOne('/api/v1/usage').request.headers.has('X-Api-Key')).toBe(false);
  });
});

describe('toApiProblem', () => {
  it('uses the gateway error body and the Retry-After header', () => {
    const problem = toApiProblem(
      new HttpErrorResponse({
        status: 429,
        error: {
          status: 429,
          error: 'rate_limited',
          message: 'Too many requests',
          details: ['60/min'],
        },
        headers: new HttpHeaders({ 'Retry-After': '12' }),
      }),
    );
    expect(problem).toEqual({
      status: 429,
      code: 'rate_limited',
      message: 'Too many requests',
      details: ['60/min'],
      retryAfterSeconds: 12,
    });
  });

  it('reports an unreachable backend for network errors and proxy pages', () => {
    expect(toApiProblem(new HttpErrorResponse({ status: 0 })).message).toBe(
      'The gateway API is not reachable. Check that the backend is running.',
    );
    const proxy = toApiProblem(
      new HttpErrorResponse({ status: 504, error: '<html>timeout</html>' }),
    );
    expect(proxy.code).toBe('api_unreachable');
    expect(proxy.message).toContain('(HTTP 504)');
  });

  it('falls back to the HTTP status for other failures', () => {
    expect(toApiProblem(new HttpErrorResponse({ status: 500, error: 'boom' })).code).toBe(
      'http_500',
    );
    expect(toApiProblem(new Error('bad')).message).toBe('bad');
  });
});

describe('requireApiKey', () => {
  const snapshot = {} as ActivatedRouteSnapshot;
  const state = { url: '/usage' } as RouterStateSnapshot;

  it('sends visitors without a key to the connect page and back afterwards', () => {
    setup();
    const result = TestBed.runInInjectionContext(() => requireApiKey(snapshot, state));
    expect(result).toBeInstanceOf(UrlTree);
    expect(TestBed.inject(Router).serializeUrl(result as UrlTree)).toBe('/connect?next=%2Fusage');
  });

  it('lets visitors with a key through', () => {
    const { store } = setup();
    store.setApiKey('k');
    expect(TestBed.runInInjectionContext(() => requireApiKey(snapshot, state))).toBe(true);
  });
});
