// Tests for the shell: signing in and out, an ended sign-in, an account
// without a role, and the pages that each role sees.
//
// Author: Animesh Kumar Dubey

import { TestBed } from '@angular/core/testing';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { Router } from '@angular/router';
import { LOCAL_USER, MODEL, person } from '../testing/fixtures';
import { buttonByText, byTestId, text } from '../testing/test-setup';
import { App } from './app';
import { appConfig } from './app.config';
import { Me } from './core/api.models';

const PROBLEM = { title: 'Service Unavailable', status: 503, detail: 'Sign-in is not available' };

/** The whole app with its own routes and interceptor, on a mocked backend. */
async function open(address: string) {
  TestBed.configureTestingModule({
    imports: [App],
    providers: [...appConfig.providers, provideHttpClientTesting()],
  });
  const http = TestBed.inject(HttpTestingController);
  await TestBed.inject(Router).navigateByUrl(address);
  const fixture = TestBed.createComponent(App);
  const el = fixture.nativeElement as HTMLElement;
  const settle = async () => {
    for (let i = 0; i < 5; i++) {
      TestBed.tick();
      await new Promise((resolve) => setTimeout(resolve));
    }
    fixture.detectChanges();
  };
  const as = async (me: Me) => {
    http.expectOne('/api/v1/me').flush(me);
    await settle();
  };
  await settle();
  return { http, el, settle, as };
}

const links = (el: HTMLElement) =>
  Array.from(el.querySelectorAll('mat-nav-list a')).map((a) => a.textContent?.trim());

describe('the shell without a sign-in', () => {
  it('offers to sign in, comes back to the same page, and asks for nothing else', async () => {
    const { http, el, settle } = await open('/reviews');
    expect(el.textContent).toContain('Checking who is signed in');
    http.expectOne('/api/v1/me').flush(null, { status: 401, statusText: 'Unauthorized' });
    await settle();
    expect(text(byTestId(el, 'start'))).toContain('Sign in to see decisions');
    expect(el.querySelector('a')?.getAttribute('href')).toBe('/auth/sign-in?returnTo=%2Freviews');
    expect(links(el)).toEqual([]);
    http.verify();
  });

  it('says when sign-in is not available, and tries again', async () => {
    const { http, el, settle, as } = await open('/model');
    http.expectOne('/api/v1/me').flush(PROBLEM, { status: 503, statusText: 'Unavailable' });
    await settle();
    expect(el.textContent).toContain('Sign-in is not available');
    buttonByText(el, 'Retry').click();
    await as(person('viewer'));
    expect(text(byTestId(el, 'person'))).toBe('Anna Analyst');
  });

  it('says that sign-in is off on one computer, where every page is open', async () => {
    const { el, as } = await open('/model');
    await as(LOCAL_USER);
    expect(text(byTestId(el, 'sign-in-off'))).toContain('Sign-in is off');
    expect(el.textContent).not.toContain('Sign out');
    expect(links(el)).toEqual([
      'Live decisions',
      'Score a transaction',
      'Review queue',
      'Model and rules',
    ]);
    expect(el.textContent).toContain('Synthetic transactions only');
  });
});

describe('the shell for each role', () => {
  it.each([
    ['viewer', ['Live decisions', 'Model and rules']],
    ['analyst', ['Live decisions', 'Review queue', 'Model and rules']],
    ['admin', ['Live decisions', 'Score a transaction', 'Model and rules']],
  ])('shows the pages of a %s', async (role, pages) => {
    const { el, as } = await open('/model');
    await as(person(role));
    expect(links(el)).toEqual(pages);
    expect(el.querySelector('[data-testid="sign-in-off"]')).toBeNull();
  });

  it('goes from a page that needs a role to one that does not', async () => {
    const { http, el, settle, as } = await open('/score');
    await as(person('viewer'));
    expect(text(byTestId(el, 'missing-role'))).toContain('needs the role admin');
    el.querySelector<HTMLAnchorElement>('mat-nav-list a[href="/model"]')?.click();
    await settle();
    expect(el.querySelector('[data-testid="missing-role"]')).toBeNull();
    http.expectOne('/api/v1/model');
  });

  it('names the missing role on a page that somebody opened by its address', async () => {
    const { http, el, as } = await open('/reviews');
    await as(person('viewer'));
    expect(text(byTestId(el, 'missing-role'))).toContain('needs the role analyst');
    http.verify();
  });

  it.each([[[]], [['payment-switch']]])(
    'greets an account with the roles %j, which can only sign out',
    async (roles) => {
      const { http, el, settle, as } = await open('/live');
      await as(person(...roles));
      expect(el.textContent).toContain('Welcome, Anna Analyst');
      expect(links(el)).toEqual([]);
      buttonByText(el, 'Sign out').click();
      http.expectOne('/auth/sign-out').flush(PROBLEM, { status: 503, statusText: 'Unavailable' });
      await settle();
      expect(el.textContent).toContain('Signing out did not work');
    },
  );
});

describe('the end of a sign-in', () => {
  afterEach(() => {
    document.cookie = 'XSRF-TOKEN=; max-age=0; path=/';
  });

  it('signs out with the anti-forgery header', async () => {
    document.cookie = 'XSRF-TOKEN=abc.def; path=/';
    const { http, el, settle, as } = await open('/model');
    await as(person('viewer'));
    buttonByText(el, 'Sign out').click();
    const request = http.expectOne('/auth/sign-out');
    expect(request.request.method).toBe('POST');
    expect(request.request.headers.get('X-XSRF-TOKEN')).toBe('abc.def');
    request.flush({ signedOutEverywhere: true });
    await settle();
    expect(text(byTestId(el, 'start'))).toContain('You are signed out.');
    expect(el.querySelector('a')?.getAttribute('href')).toBe('/auth/sign-in?returnTo=%2F');
  });

  it('says when signing out did not work, and when Keycloak could not be told', async () => {
    const { http, el, settle, as } = await open('/model');
    await as(person('viewer'));
    buttonByText(el, 'Sign out').click();
    http.expectOne('/auth/sign-out').flush(PROBLEM, { status: 503, statusText: 'Unavailable' });
    await settle();
    expect(el.textContent).toContain('Signing out did not work');
    buttonByText(el, 'Sign out').click();
    http.expectOne('/auth/sign-out').flush({ signedOutEverywhere: false });
    await settle();
    expect(text(byTestId(el, 'start'))).toContain('close the browser too');
  });

  it('counts a session that had ended by itself as signed out', async () => {
    const { http, el, settle, as } = await open('/model');
    await as(person('viewer'));
    buttonByText(el, 'Sign out').click();
    http.expectOne('/auth/sign-out').flush(null, { status: 401, statusText: 'Unauthorized' });
    await settle();
    expect(text(byTestId(el, 'start'))).toContain('You are signed out.');
  });

  it('notices on any page that the sign-in has ended, and goes back there', async () => {
    const { http, el, settle, as } = await open('/model');
    await as(person('viewer'));
    http.expectOne('/api/v1/model').flush(null, { status: 401, statusText: 'Unauthorized' });
    await settle();
    expect(text(byTestId(el, 'start'))).toContain('Your sign-in has ended');
    expect(el.querySelector('a')?.getAttribute('href')).toBe('/auth/sign-in?returnTo=%2Fmodel');
  });

  it('keeps the page when a request fails for another reason', async () => {
    const { http, el, settle, as } = await open('/model');
    await as(person('viewer'));
    http.expectOne('/api/v1/model').flush(PROBLEM, { status: 503, statusText: 'Unavailable' });
    await settle();
    expect(el.textContent).toContain('Sign-in is not available');
    expect(links(el)).toHaveLength(2);
  });

  it('shows the page itself to somebody with the role', async () => {
    const { http, el, settle, as } = await open('/model');
    await as(person('viewer'));
    http.expectOne('/api/v1/model').flush(MODEL);
    await settle();
    expect(el.textContent).toContain('logistic_regression');
  });
});
