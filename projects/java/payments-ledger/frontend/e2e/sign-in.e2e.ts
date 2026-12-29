// Every role signs in with a browser, does what it may and is refused the rest, and a
// merchant's system works on its own payments and never sees another merchant's.
//
// Author: Animesh Kumar Dubey

import { expect, test, type APIRequestContext, type Page } from '@playwright/test';

const PASSWORD = process.env.TEST_PASSWORD ?? 'payments-ledger-local';
const REALM = process.env.REALM_URL ?? 'http://localhost:8082/realms/payments-ledger-java';
const [BOOKS, CYCLES] = ['blue-heron-books', 'cobalt-cycles'];

async function signIn(page: Page, name: string, path = '/') {
  await page.goto(path);
  await page.getByRole('link', { name: 'Sign in' }).click();
  await page.getByLabel('Username or email').fill(name);
  await page.getByRole('textbox', { name: 'Password' }).fill(PASSWORD);
  await page.getByRole('button', { name: 'Sign In' }).click();
  await page.waitForURL((url) => url.port === '8080' && !url.pathname.startsWith('/auth'));
}

type Answer = Record<string, unknown> & { id: string; items: Answer[]; history: Answer[] };

/** Calls the API from inside the page, with the page's own cookies. */
const call = (page: Page, method: string, path: string, body?: unknown, forge = false) =>
  page.evaluate(
    async ([method, path, body, forge]) => {
      const token = /XSRF-TOKEN=([^;]+)/.exec(document.cookie)?.[1] ?? '';
      const res = await fetch(`/api${path}`, {
        method,
        headers: {
          'content-type': typeof body === 'string' ? 'text/csv' : 'application/json',
          ...(forge ? {} : { 'x-xsrf-token': token }),
          'idempotency-key': crypto.randomUUID(),
        },
        ...(body ? { body: typeof body === 'string' ? body : JSON.stringify(body) } : {}),
      });
      const text = await res.text();
      return { status: res.status, body: (text ? JSON.parse(text) : {}) as Answer };
    },
    [method, path, body, forge] as const,
  );

const payment = (merchant_id = BOOKS) => ({ merchant_id, amount: 2500, currency: 'USD' });

async function tokenOf(request: APIRequestContext, client: string, secret: string) {
  const res = await request.post(`${REALM}/protocol/openid-connect/token`, {
    form: { grant_type: 'client_credentials', client_id: client, client_secret: secret },
  });
  const { access_token } = (await res.json()) as { access_token: string };
  return { authorization: `Bearer ${access_token}` };
}

test.beforeAll(async ({ playwright }) => {
  const request = await playwright.request.newContext();
  const robot = await tokenOf(request, 'demo-robot', 'local-demo-robot-secret');
  for (const id of [BOOKS, CYCLES]) {
    const res = await request.post('http://localhost:8080/api/v1/merchants', {
      headers: { ...robot, 'idempotency-key': crypto.randomUUID() },
      data: { id, name: id },
    });
    expect([201, 409]).toContain(res.status()); // 409: it is there already
  }
  await request.dispose();
});

test('a stranger sees the start page and nothing else', async ({ page, request }) => {
  await page.goto('/ledger');
  await expect(page.getByText('Sign in to see payments and the ledger.')).toBeVisible();
  await expect(page.getByRole('navigation')).toHaveCount(0);
  for (const path of ['me', 'stats', 'payments', 'merchants', 'ledger/trial-balance']) {
    expect((await request.get(`/api/v1/${path}`)).status(), path).toBe(401);
  }
  expect((await request.post('/api/v1/payments', { data: payment() })).ok()).toBe(false);
});

test('signing in leads back to the page, and no token reaches the browser', async ({ page }) => {
  const seen: string[] = [];
  page.on('response', async (res) => {
    if (res.url().startsWith('http://localhost:8080') && !res.url().includes('/assets/'))
      seen.push(JSON.stringify(res.headers()) + (await res.text().catch(() => '')));
  });
  await signIn(page, 'ava', '/payments?state=CAPTURED');
  await expect(page).toHaveURL('/payments?state=CAPTURED');
  await expect(page.getByText('Ava Auditor')).toBeVisible();
  const session = (await page.context().cookies()).find((c) => c.name === 'session')!;
  expect(session).toMatchObject({ httpOnly: true, sameSite: 'Lax' });
  const readable = await page.evaluate(
    () => document.cookie + JSON.stringify(localStorage) + JSON.stringify(sessionStorage),
  );
  expect(readable).not.toContain('session=');
  // Every signed token starts like this.
  for (const text of [readable, ...seen]) expect(text).not.toContain('eyJ');
});

for (const [name, create, refund, upload, merchant] of [
  ['ava', false, false, false, false],
  ['omar', true, false, false, false],
  ['fiona', false, true, true, false],
  ['adam', false, false, false, true],
  ['sam', true, true, true, false],
] as const) {
  test(`${name} may do what their roles say`, async ({ page }) => {
    await signIn(page, name);
    // An unknown payment and an empty file: whoever is let in gets an answer about those.
    const may = (allowed: boolean, status: number) => (allowed ? status : 403);
    const post = async (path: string, body: unknown) =>
      (await call(page, 'POST', `/v1/${path}`, body)).status;
    expect((await call(page, 'GET', '/v1/payments')).status).toBe(200);
    expect((await call(page, 'GET', '/v1/ledger/trial-balance')).status).toBe(200);
    expect(await post('payments', payment())).toBe(may(create, 201));
    expect(await post('payments/pay_none/void', {})).toBe(may(create, 404));
    expect(await post('payments/pay_none/refunds', { amount: 1 })).toBe(may(refund, 404));
    expect(await post('reconciliations', 'not a settlement file')).toBe(may(upload, 400));
    expect(await post('merchants', {})).toBe(may(merchant, 400));
    // For the inside only, whoever asks.
    expect((await call(page, 'GET', '/metrics')).status).toBe(404);

    await expect(page.getByRole('heading', { name: 'New payment' })).toHaveCount(create ? 1 : 0);
    await page.goto('/reconciliation');
    await expect(page.getByRole('heading', { name: 'Earlier runs' })).toBeVisible();
    await expect(page.getByRole('button', { name: 'Reconcile' })).toHaveCount(upload ? 1 : 0);
  });
}

test('an account without a role gets in and no further', async ({ page }) => {
  await signIn(page, 'nora');
  await expect(page.getByText('Welcome, Nora Newcomer')).toBeVisible();
  expect((await call(page, 'GET', '/v1/payments')).status).toBe(403);
});

test('the pages say who took each step', async ({ browser, page }) => {
  await signIn(page, 'omar');
  await page.getByLabel('Merchant', { exact: true }).selectOption(BOOKS);
  await page.getByLabel('Amount').fill('40.00');
  await page.getByRole('button', { name: 'Create' }).click();
  await page.getByRole('button', { name: 'Capture' }).click();
  await expect(page.getByText('Refunding needs the role finance.')).toBeVisible();
  await expect(page.getByText('by omar')).toHaveCount(3);
  const id = new URL(page.url()).pathname.split('/').pop()!;
  const { processor_ref } = (await call(page, 'GET', `/v1/payments/${id}`)).body;

  const fiona = await (await browser.newContext()).newPage();
  await signIn(fiona, 'fiona', '/reconciliation');
  await fiona.getByRole('textbox').fill(
    `processor_ref,payment_id,amount,currency,status,settled_at
${String(processor_ref)},${id},4000,USD,SETTLED,2026-12-29T06:00:00Z
`,
  );
  await fiona.getByRole('button', { name: 'Reconcile' }).click();
  await expect(fiona.getByText(/Reconciliation: HTTP 20/)).toBeVisible();
  await expect(fiona.getByText(/by fiona/).first()).toBeVisible();
  await fiona.goto(`/payments/${id}`);
  await fiona.getByLabel('Refund amount').fill('10.00');
  await fiona.getByRole('button', { name: 'Refund' }).click();
  await expect(fiona.getByText('by fiona')).toHaveCount(2);
  await fiona.context().close();
});

test('another site cannot make a change for somebody who is signed in', async ({ page }) => {
  await signIn(page, 'omar');
  expect((await call(page, 'POST', '/v1/payments', payment(), true)).status).toBe(403);
  expect((await call(page, 'POST', '/v1/payments', payment())).status).toBe(201);
});

test('signing out ends it here and in Keycloak', async ({ page }) => {
  await signIn(page, 'ava');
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

test("a merchant never sees another's payment, even with a repeated key", async ({ request }) => {
  const books = await tokenOf(request, BOOKS, 'local-merchant-secret');
  const cycles = await tokenOf(request, CYCLES, 'local-merchant-secret');
  const key = crypto.randomUUID();
  const create = (headers: Record<string, string>, data = payment()) =>
    request.post('/api/v1/payments', { headers: { ...headers, 'idempotency-key': key }, data });
  const get = async (headers: Record<string, string>, path: string) => {
    const res = await request.get(`/api/v1/${path}`, { headers });
    return { status: res.status(), body: (await res.json()) as Answer };
  };

  const first = await create(books);
  expect(first.status()).toBe(201);
  const { id } = (await first.json()) as Answer;
  const again = await create(books);
  expect(again.headers()['idempotent-replayed']).toBe('true');
  expect(await again.json()).toMatchObject({ id });

  const stranger = await create(cycles);
  expect(stranger.status()).toBe(404);
  expect(await stranger.text()).not.toContain(id);
  const own = await create(cycles, payment(CYCLES));
  expect(own.status()).toBe(201);
  expect(((await own.json()) as Answer).id).not.toBe(id);

  expect((await get(cycles, `payments/${id}`)).status).toBe(404);
  const seen = (await get(cycles, 'payments?limit=500')).body.items;
  expect(new Set(seen.map((p) => p.merchant_id))).toEqual(new Set([CYCLES]));
  expect((await get(cycles, `payments?merchant_id=${BOOKS}`)).body.items).toEqual([]);
  // Its own payment, without the names of the people who work on it.
  const { history } = (await get(books, `payments/${id}`)).body;
  expect(history.length).toBeGreaterThan(0);
  for (const step of history) expect(step.by ?? null).toBeNull();
  for (const path of ['stats', 'merchants', 'ledger/trial-balance', 'reconciliations']) {
    expect((await get(books, path)).status, path).toBe(403);
  }
});
