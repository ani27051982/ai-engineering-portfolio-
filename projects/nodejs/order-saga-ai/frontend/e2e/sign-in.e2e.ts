// Every role signs in with a browser, does what it may and is refused the rest,
// and a shop's system does the same with a token of its own.
//
// Author: Animesh Kumar Dubey

import { expect, test, type APIRequestContext, type Page } from '@playwright/test';

const PASSWORD = process.env.TEST_PASSWORD ?? 'order-saga-local';
const REALM = process.env.REALM_URL ?? 'http://localhost:8082/realms/order-saga';

const LINKS: Record<string, string[]> = {
  vera: ['Overview', 'Orders', 'Issue agent'],
  olga: ['Overview', 'Orders', 'Place order', 'Issue agent'],
  rita: ['Overview', 'Orders', 'Issue agent', 'Review queue'],
  oscar: ['Overview', 'Orders', 'Issue agent', 'Dead letters', 'Messaging'],
};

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
      const res = await fetch(path, {
        method,
        headers: {
          'content-type': 'application/json',
          accept: 'application/json',
          ...(forge ? {} : { 'x-xsrf-token': token }),
          'idempotency-key': crypto.randomUUID(),
        },
        ...(body ? { body: JSON.stringify(body) } : {}),
      });
      const text = await res.text();
      return { status: res.status, body: text ? (JSON.parse(text) as Record<string, never>) : {} };
    },
    [method, path, body, forge] as const,
  );

const order = (paymentToken = 'tok_ok') => ({
  customerId: 'cust-e2e',
  lines: [{ sku: 'BOTTLE-1L', quantity: 1 }],
  paymentToken,
  shippingAddress: {
    name: 'Robin Vale',
    street: '12 Alder Way',
    city: 'Portland',
    postalCode: '97201',
    country: 'US',
  },
});

/** The review of an order, which the issue agent opens a moment after the order was placed. */
async function reviewOf(page: Page, orderId: string) {
  let found: { id: string; placedByYou: boolean } | undefined;
  await expect
    .poll(
      async () => {
        const { body } = await call(page, 'GET', '/api/reviews?limit=200');
        found = (body.reviews as { orderId: string; id: string; placedByYou: boolean }[]).find(
          (r) => r.orderId === orderId,
        );
        return found !== undefined;
      },
      { timeout: 30_000 },
    )
    .toBe(true);
  return found!;
}

test('a stranger sees the start page and nothing else', async ({ page, request }) => {
  await page.goto('/orders');
  await expect(page.getByText('Sign in to see and work on orders.')).toBeVisible();
  await expect(page.getByRole('navigation')).toHaveCount(0);
  for (const path of ['me', 'status', 'orders', 'catalog', 'reviews', 'dead-letters']) {
    expect((await request.get(`/api/${path}`)).status(), path).toBe(401);
  }
  expect((await request.post('/api/orders', { data: order() })).ok()).toBe(false);
});

test('signing in leads back to the page, and no token reaches the browser', async ({ page }) => {
  const seen: string[] = [];
  page.on('response', async (res) => {
    if (res.url().startsWith('http://localhost:8080') && !res.url().includes('/assets/'))
      seen.push(JSON.stringify(res.headers()) + (await res.text().catch(() => '')));
  });
  await signIn(page, 'vera', '/orders?status=completed');
  await expect(page).toHaveURL('/orders?status=completed');
  await expect(page.getByText('Vera Viewer')).toBeVisible();
  const session = (await page.context().cookies()).find((c) => c.name === 'session')!;
  expect(session).toMatchObject({ httpOnly: true, sameSite: 'Lax' });
  const readable = await page.evaluate(
    () => document.cookie + JSON.stringify(localStorage) + JSON.stringify(sessionStorage),
  );
  expect(readable).not.toContain('session=');
  // Every signed token starts like this.
  for (const text of [readable, ...seen]) expect(text).not.toContain('eyJ');
});

for (const [name, links] of Object.entries(LINKS)) {
  test(`${name} sees the pages of their role`, async ({ page }) => {
    await signIn(page, name);
    await expect(page.getByRole('navigation').getByRole('link')).toHaveText(links);
    const may = (link: string, status = 200) => (links.includes(link) ? status : 403);
    expect((await call(page, 'GET', '/api/orders')).status).toBe(200);
    expect((await call(page, 'GET', '/api/reviews')).status).toBe(may('Review queue'));
    expect((await call(page, 'GET', '/api/dead-letters')).status).toBe(may('Dead letters'));
    expect((await call(page, 'GET', '/api/messaging/stats')).status).toBe(may('Messaging'));
    expect((await call(page, 'POST', '/api/orders', order())).status).toBe(may('Place order', 201));
    // For the inside only, whoever asks.
    expect((await call(page, 'GET', '/api/health')).status).toBe(404);
  });
}

test('an account without a role gets in and no further', async ({ page }) => {
  await signIn(page, 'nora');
  await expect(page.getByText('Welcome, Nora Newcomer')).toBeVisible();
  expect((await call(page, 'GET', '/api/orders')).status).toBe(403);
});

test('the reviewer is whoever is signed in, and never the one who placed the order', async ({
  browser,
  page,
}) => {
  await signIn(page, 'sam');
  const placed = await call(page, 'POST', '/api/orders', order('tok_suspected_fraud'));
  expect(placed.status).toBe(201);
  const orderId = placed.body.orderId as string;
  const own = await reviewOf(page, orderId);
  expect(own.placedByYou).toBe(true);
  const answer = { action: 'cancel_and_refund', reviewer: 'rita' };
  expect((await call(page, 'POST', `/api/reviews/${own.id}/resolve`, answer)).status).toBe(403);
  await page.goto('/reviews');
  await expect(page.getByRole('article', { name: `Review ${own.id}` })).toContainText(
    'You placed this order',
  );

  const rita = await (await browser.newContext()).newPage();
  await signIn(rita, 'rita', '/reviews');
  const form = rita.getByRole('form', { name: `Resolve ${own.id}` });
  await expect(form).toContainText('Rita Reviewer');
  await form.getByRole('combobox', { name: 'Action' }).selectOption('cancel_and_refund');
  await form.getByRole('button', { name: 'Resolve' }).click();
  await expect(rita.getByRole('article', { name: `Review ${own.id}` })).toHaveCount(0);
  const { body } = await call(rita, 'GET', '/api/reviews?status=resolved&limit=200');
  const done = (body.reviews as { id: string; reviewer: string }[]).find((r) => r.id === own.id)!;
  expect(done.reviewer).toBe('rita');
  await rita.goto(`/orders/${orderId}`);
  await expect(rita.getByText('sam', { exact: true })).toBeVisible();
  await rita.context().close();
});

test('another site cannot make a change for somebody who is signed in', async ({ page }) => {
  await signIn(page, 'olga');
  expect((await call(page, 'POST', '/api/orders', order(), true)).status).toBe(403);
  expect((await call(page, 'POST', '/api/orders', order())).status).toBe(201);
});

test('signing out ends it here and in Keycloak', async ({ page }) => {
  await signIn(page, 'vera');
  const old = await page.context().cookies();
  await page.getByRole('button', { name: 'Sign out' }).click();
  await expect(page.getByText('You are signed out.')).toBeVisible();
  // A copy of the cookie from before is worth nothing.
  await page.context().clearCookies();
  await page.context().addCookies(old.filter((c) => c.name === 'session'));
  expect((await call(page, 'GET', '/api/me')).status).toBe(401);
  await page.goto('/');
  await page.getByRole('link', { name: 'Sign in' }).click();
  await expect(page.getByRole('textbox', { name: 'Password' })).toBeVisible();
});

async function shopToken(request: APIRequestContext): Promise<string> {
  const res = await request.post(`${REALM}/protocol/openid-connect/token`, {
    form: {
      grant_type: 'client_credentials',
      client_id: 'demo-shop',
      client_secret: process.env.DEMO_SHOP_SECRET ?? 'local-shop-secret',
    },
  });
  return ((await res.json()) as { access_token: string }).access_token;
}

test("a shop's system places orders and sees its own only", async ({ page, request }) => {
  await signIn(page, 'olga');
  const theirs = (await call(page, 'POST', '/api/orders', order())).body.orderId as string;

  const authorization = `Bearer ${await shopToken(request)}`;
  const key = crypto.randomUUID();
  const send = () =>
    request.post('/api/orders', {
      headers: { authorization, 'idempotency-key': key },
      data: order(),
    });
  const first = await send();
  expect(first.status()).toBe(201);
  const { orderId } = (await first.json()) as { orderId: string };
  const again = await send();
  expect(again.status()).toBe(200);
  expect(await again.json()).toMatchObject({ orderId });

  const get = (path: string) => request.get(`/api/${path}`, { headers: { authorization } });
  const list = (await (await get('orders?limit=200')).json()) as { orders: { id: string }[] };
  const ids = list.orders.map((o) => o.id);
  expect(ids).toContain(orderId);
  expect(ids).not.toContain(theirs);
  expect(await (await get(`orders/${orderId}`)).json()).toMatchObject({ placedBy: 'demo-shop' });
  expect((await get(`orders/${theirs}`)).status()).toBe(404);
  for (const path of ['catalog', 'reviews', 'dead-letters', 'agent/decisions', 'status']) {
    expect((await get(path)).status(), path).toBe(403);
  }
});
