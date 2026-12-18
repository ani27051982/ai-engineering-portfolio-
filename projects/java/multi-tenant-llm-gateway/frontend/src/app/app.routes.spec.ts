// Tests for the route table and the application config: each path loads its
// page, tenant pages need an API key and unknown paths go to the overview.
//
// Author: Animesh Kumar Dubey

import { HttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { Type } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { Route, Router } from '@angular/router';
import { appConfig } from './app.config';
import { routes } from './app.routes';
import { CredentialsStore } from './core/credentials.store';
import { requireApiKey } from './core/require-api-key.guard';
import { AdminPage } from './features/admin/admin';
import { ConnectPage } from './features/connect/connect';
import { DocumentsPage } from './features/documents/documents';
import { OverviewPage } from './features/overview/overview';
import { PlaygroundPage } from './features/playground/playground';
import { UsagePage } from './features/usage/usage';

function route(path: string): Route {
  const found = routes.find((r) => r.path === path);
  if (!found) {
    throw new Error(`no route for ${path}`);
  }
  return found;
}

describe('routes', () => {
  const pages: [string, Type<unknown>, boolean][] = [
    ['connect', ConnectPage, false],
    ['overview', OverviewPage, true],
    ['playground', PlaygroundPage, true],
    ['documents', DocumentsPage, true],
    ['usage', UsagePage, true],
    ['admin', AdminPage, false],
  ];

  it.each(pages)('lazily loads the %s page', async (path, page, guarded) => {
    const r = route(path);
    expect(await r.loadComponent?.()).toBe(page);
    expect(r.title).toMatch(/· Gateway Console$/);
    expect(r.canActivate ?? []).toEqual(guarded ? [requireApiKey] : []);
  });

  it('redirects the root and unknown paths to the overview', () => {
    expect(route('')).toMatchObject({ redirectTo: 'overview', pathMatch: 'full' });
    expect(route('**')).toMatchObject({ redirectTo: 'overview' });
  });
});

describe('appConfig', () => {
  beforeEach(() => {
    sessionStorage.clear();
    TestBed.configureTestingModule({
      providers: [...appConfig.providers, provideHttpClientTesting()],
    });
  });

  it('sends a visitor without a key to the connect page and remembers where they were going', async () => {
    const router = TestBed.inject(Router);
    await router.navigateByUrl('/usage');
    expect(router.url).toBe('/connect?next=%2Fusage');
  });

  it('lets a visitor with a key through and sends the key with API calls', async () => {
    TestBed.inject(CredentialsStore).setApiKey('tenant-key');
    const router = TestBed.inject(Router);
    await router.navigateByUrl('/nowhere');
    expect(router.url).toBe('/overview');

    TestBed.inject(HttpClient).get('/api/v1/usage/records').subscribe();
    const req = TestBed.inject(HttpTestingController).expectOne('/api/v1/usage/records');
    expect(req.request.headers.get('X-Api-Key')).toBe('tenant-key');
    req.flush([]);
  });
});
