// Tests for the route table and the application config: each path lazily loads
// its page and unknown paths go to the live decisions.
//
// Author: Animesh Kumar Dubey

import { HttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { Type } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { Route, Router } from '@angular/router';
import { appConfig } from './app.config';
import { routes } from './app.routes';
import { LivePage } from './features/live/live';
import { ModelPage } from './features/model/model';
import { ReviewsPage } from './features/reviews/reviews';
import { ScorePage } from './features/score/score';

function route(path: string): Route {
  const found = routes.find((r) => r.path === path);
  if (!found) {
    throw new Error(`no route for ${path}`);
  }
  return found;
}

describe('routes', () => {
  const pages: [string, Type<unknown>][] = [
    ['live', LivePage],
    ['score', ScorePage],
    ['reviews', ReviewsPage],
    ['model', ModelPage],
  ];

  it.each(pages)('lazily loads the %s page', async (path, page) => {
    const r = route(path);
    expect(await r.loadComponent?.()).toBe(page);
    expect(r.title).toMatch(/· Fraud Operations$/);
  });

  it('redirects the root and unknown paths to the live decisions', () => {
    expect(route('')).toMatchObject({ redirectTo: 'live', pathMatch: 'full' });
    expect(route('**')).toMatchObject({ redirectTo: 'live' });
  });
});

describe('appConfig', () => {
  beforeEach(() => {
    TestBed.configureTestingModule({
      providers: [...appConfig.providers, provideHttpClientTesting()],
    });
  });

  it('routes unknown paths to the live page and provides the HTTP client', async () => {
    const router = TestBed.inject(Router);
    await router.navigateByUrl('/nowhere');
    expect(router.url).toBe('/live');

    TestBed.inject(HttpClient).get('/api/v1/model').subscribe();
    TestBed.inject(HttpTestingController).expectOne('/api/v1/model').flush({});
  });
});
