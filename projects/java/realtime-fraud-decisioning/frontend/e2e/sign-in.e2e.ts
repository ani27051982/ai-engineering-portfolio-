// Every role signs in with a browser, does what it may and is refused the rest, and the payment
// switch sends payments for scoring and reads nothing.
//
// Author: Animesh Kumar Dubey

import { expect, test, type APIRequestContext, type Page } from '@playwright/test';

const PASSWORD = process.env['TEST_PASSWORD'] ?? 'fraud-local';
const REALM = process.env['REALM_URL'] ?? 'http://localhost:8082/realms/fraud-decisioning';

async function signIn(page: Page, name: string, path = '/') {
  await page.goto(path);
  await page.getByRole('link', { name: 'Sign in' }).click();
  await page.getByLabel('Username or email').fill(name);
  await page.getByRole('textbox', { name: 'Password' }).fill(PASSWORD);
  await page.getByRole('button', { name: 'Sign In' }).click();
  await page.waitForURL((url) => url.port === '8080' && !url.pathname.startsWith('/auth'));
}

/** Calls the API from inside the page, with the page's own cookies. */
const call = (page: Page, method: string, path: string, body?: unknown, forge = false) =>
  page.evaluate(
    async ([method, path, body, forge]) => {
      const token = /XSRF-TOKEN=([^;]+)/.exec(document.cookie)?.[1] ?? '';
      const res = await fetch(`/api${path}`, {
        method,
        headers: {
          'content-type': 'application/json',
          ...(forge ? {} : { 'x-xsrf-token': token }),
        },
        ...(body ? { body: JSON.stringify(body) } : {}),
      });
      const text = await res.text();
      return { status: res.status, body: (text ? JSON.parse(text) : null) as unknown };
    },
    [method, path, body, forge] as const,
  );

const payment = (more: Record<string, unknown> = {}) => ({
  transactionId: `e2e-${crypto.randomUUID()}`,
  accountId: `e2e-${crypto.randomUUID()}`, // a new one each time: a busy account is suspicious
  amount: 42.5,
  currency: 'EUR',
  merchantCategory: 'grocery',
  country: 'DE',
  deviceId: 'e2e-phone',
  timestamp: '2026-12-01T14:05:00Z',
  ...more,
});

async function cardSwitch(request: APIRequestContext) {
  const res = await request.post(`${REALM}/protocol/openid-connect/token`, {
    form: {
      grant_type: 'client_credentials',
      client_id: 'card-switch',
      client_secret: 'local-card-switch-secret',
    },
  });
  const { access_token } = (await res.json()) as { access_token: string };
  const headers = { authorization: `Bearer ${access_token}` };
  return {
    score: async (data: unknown) => {
      const answer = await request.post('/api/v1/transactions/score', { headers, data });
      expect(answer.status()).toBe(200);
      return ((await answer.json()) as { decision: string }).decision;
    },
    get: async (path: string) => (await request.get(`/api/v1/${path}`, { headers })).status(),
  };
}

test('a stranger sees the start page and nothing else', async ({ page, request }) => {
  await page.goto('/reviews');
  await expect(page.getByText('Sign in to see decisions and the review queue.')).toBeVisible();
  await expect(page.getByRole('navigation')).toHaveCount(0);
  for (const path of ['me', 'stats', 'model', 'reviews', 'cases', 'admin/events']) {
    expect((await request.get(`/api/v1/${path}`)).status(), path).toBe(401);
  }
  const sent = await request.post('/api/v1/transactions/score', { data: payment() });
  expect(sent.ok()).toBe(false);
});

test('signing in leads back to the page, and no token reaches the browser', async ({ page }) => {
  const seen: string[] = [];
  page.on('response', async (res) => {
    if (res.url().startsWith('http://localhost:8080') && !res.url().endsWith('.js'))
      seen.push(JSON.stringify(res.headers()) + (await res.text().catch(() => '')));
  });
  await signIn(page, 'vera', '/model');
  await expect(page).toHaveURL('/model');
  await expect(page.getByTestId('person')).toHaveText('Vera Viewer');
  const session = (await page.context().cookies()).find((c) => c.name === 'session');
  expect(session).toMatchObject({ httpOnly: true, sameSite: 'Lax' });
  const readable = await page.evaluate(
    () => document.cookie + JSON.stringify(localStorage) + JSON.stringify(sessionStorage),
  );
  expect(readable).not.toContain('session=');
  // Every signed token starts like this.
  for (const text of [readable, ...seen]) expect(text).not.toContain('eyJ');
});

for (const [name, account, decide, admin, pages] of [
  ['vera', false, false, false, ['Live decisions', 'Model and rules']],
  ['anna', true, true, false, ['Live decisions', 'Review queue', 'Model and rules']],
  ['adam', false, false, true, ['Live decisions', 'Score a transaction', 'Model and rules']],
  [
    'sam',
    true,
    true,
    true,
    ['Live decisions', 'Score a transaction', 'Review queue', 'Model and rules'],
  ],
] as const) {
  test(`${name} may do what their roles say`, async ({ page, request }) => {
    const sent = payment();
    await (await cardSwitch(request)).score(sent);
    await signIn(page, name);
    // An unknown case and empty forms: whoever is let in gets an answer about those.
    const may = (allowed: boolean, status: number) => (allowed ? status : 403);
    const status = async (method: string, path: string, body?: unknown) =>
      (await call(page, method, path, body)).status;
    expect(await status('GET', '/v1/stats')).toBe(200);
    expect(await status('GET', '/v1/model')).toBe(200);
    expect(await status('GET', '/v1/reviews')).toBe(may(decide, 200));
    expect(await status('GET', '/v1/cases')).toBe(may(decide, 200));
    expect(await status('GET', `/v1/admin/features/${sent.accountId}`)).toBe(may(account, 200));
    expect(await status('POST', '/v1/reviews/none/resolve', { outcome: 'APPROVE' })).toBe(
      may(decide, 404),
    );
    expect(await status('POST', '/v1/transactions/score', {})).toBe(may(admin, 400));
    expect(await status('GET', '/v1/admin/messaging')).toBe(may(admin, 200));
    expect(await status('GET', '/v1/admin/fault-injection')).toBe(may(admin, 200));
    // For the inside only, whoever asks.
    expect((await page.request.get('/api/actuator/health')).status()).toBe(404);

    const { body } = await call(page, 'GET', '/v1/admin/events?limit=100');
    const event = (body as Record<string, unknown>[]).find(
      (e) => e['transactionId'] === sent.transactionId,
    );
    expect(event).toMatchObject({ decision: 'APPROVE' });
    expect(event?.['accountId'] ?? null).toBe(account ? sent.accountId : null);

    await expect(page.getByRole('navigation').getByRole('link')).toHaveText([...pages]);
    await page.goto('/reviews');
    await expect(page.getByTestId('missing-role')).toHaveCount(decide ? 0 : 1);
    await page.goto('/model');
    await expect(page.getByRole('heading', { name: 'Model and rules' })).toBeVisible();
    await expect(page.getByText('fraud-lr-1.0.0').first()).toBeVisible();
    await expect(page.getByTestId('fault-panel')).toHaveCount(admin ? 1 : 0);
  });
}

test('an account without a role gets in and no further', async ({ page }) => {
  await signIn(page, 'nora');
  await expect(page.getByText('Welcome, Nora Newcomer')).toBeVisible();
  expect((await call(page, 'GET', '/v1/stats')).status).toBe(403);
});

test('an analyst decides a held payment, and everybody who may see it sees who did', async ({
  page,
  request,
  browser,
}) => {
  const bank = await cardSwitch(request);
  const usual = payment();
  expect(await bank.score(usual)).toBe('APPROVE');
  const held = payment({
    accountId: usual.accountId,
    amount: 899,
    merchantCategory: 'electronics',
    country: 'GB',
    deviceId: 'another-phone',
    timestamp: '2026-12-02T02:10:00Z',
  });
  expect(await bank.score(held)).toBe('REVIEW');

  await signIn(page, 'anna', '/reviews');
  await page.getByRole('button', { name: `Review ${held.transactionId}` }).click();
  await page.getByTestId('note').fill('Cardholder confirmed by phone.');
  await page.getByTestId('approve').click();
  await expect(page.getByTestId('resolved-notice')).toContainText('APPROVE');

  const sam = await (await browser.newContext()).newPage();
  await signIn(sam, 'sam', '/reviews');
  await sam.getByRole('radio', { name: 'Resolved' }).click();
  const row = sam.getByRole('row').filter({ hasText: held.transactionId });
  await expect(row).toContainText('by anna');
  await expect(row).toContainText('Cardholder confirmed by phone.');
  await sam.context().close();
});

test('an admin sends a test payment from the page and sees nothing about the account', async ({
  page,
}) => {
  await signIn(page, 'adam', '/score');
  await page.getByTestId('preset-blocked-country').click();
  await page.getByTestId('submit').click();
  await expect(page.getByTestId('decision')).toContainText('DECLINE');
  await expect(page.getByText('Account in the feature store')).toHaveCount(0);
});

test('the payment switch sends payments and reads nothing', async ({ request }) => {
  const bank = await cardSwitch(request);
  expect(await bank.score(payment({ country: 'KP' }))).toBe('DECLINE');
  for (const path of ['stats', 'model', 'reviews', 'cases', 'admin/events', 'admin/messaging']) {
    expect(await bank.get(path), path).toBe(403);
  }
});

test('another site cannot make a change for somebody who is signed in', async ({ page }) => {
  await signIn(page, 'adam');
  expect((await call(page, 'POST', '/v1/transactions/score', payment(), true)).status).toBe(403);
  expect((await call(page, 'POST', '/v1/transactions/score', payment())).status).toBe(200);
});

test('signing out ends it here and in Keycloak', async ({ page }) => {
  await signIn(page, 'vera');
  const old = await page.context().cookies();
  await page.getByRole('button', { name: 'Sign out' }).click();
  await expect(page.getByText('You are signed out.')).toBeVisible();
  // A copy of the cookie from before is worth nothing.
  await page.context().clearCookies();
  await page.context().addCookies(old.filter((c) => c.name === 'session'));
  expect((await call(page, 'GET', '/v1/me')).status).toBe(401);
  await page.goto('/');
  await page.getByRole('link', { name: 'Sign in' }).click();
  await expect(page.getByRole('textbox', { name: 'Password' })).toBeVisible();
});
