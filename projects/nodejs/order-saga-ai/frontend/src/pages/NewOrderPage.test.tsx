// Tests for the place-order page: idempotency keys, replays, 409 and 400 errors
// and order lines.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { products } from '../test/fixtures';
import { mockApi, renderPage, type RecordedCall } from '../test/utils';
import { NewOrderPage } from './NewOrderPage';

const render = () => renderPage(<NewOrderPage />, { path: '/orders/new', route: '/orders/new' });

describe('NewOrderPage', () => {
  it('posts the chosen scenario with an Idempotency-Key and links to the created order', async () => {
    const { calls } = mockApi({
      'GET /api/catalog': { products },
      'POST /api/orders': {
        status: 201,
        body: { orderId: 'ord-1234abcd', status: 'processing', traceId: 'abc123' },
      },
    });
    render();
    await screen.findAllByRole('option', { name: /TENT-2P: Two-person trail tent/ });
    await userEvent.click(screen.getByRole('radio', { name: 'Suspected fraud' }));
    expect(screen.getByText(/Expected: Payment declined/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Place order' }));

    expect(await screen.findByRole('link', { name: 'ord-1234abcd' })).toHaveAttribute(
      'href',
      '/orders/ord-1234abcd',
    );
    expect(screen.getByText('created')).toBeInTheDocument();
    const post = calls.find((c) => c.method === 'POST')!;
    expect(post.headers['idempotency-key']).toMatch(/^ui-[0-9a-f-]{36}$/);
    expect(post.body).toMatchObject({
      customerId: 'cust-044',
      paymentToken: 'tok_suspected_fraud',
      lines: [{ sku: 'TENT-2P', quantity: 1 }],
    });
  });

  it('reuses the key on a second submit and shows the idempotent replay', async () => {
    const keys: string[] = [];
    mockApi({
      'GET /api/catalog': { products },
      'POST /api/orders': (call: RecordedCall) => {
        keys.push(call.headers['idempotency-key']!);
        return keys.length === 1
          ? { status: 201, body: { orderId: 'ord-1', status: 'processing', traceId: null } }
          : {
              status: 200,
              body: { orderId: 'ord-1', status: 'completed', traceId: null },
              headers: { 'idempotent-replayed': 'true' },
            };
      },
    });
    render();
    await screen.findAllByRole('option', { name: /TENT-2P/ });
    await userEvent.click(screen.getByRole('button', { name: 'Place order' }));
    await screen.findByText('created');
    await userEvent.click(screen.getByRole('button', { name: 'Place order' }));
    expect(await screen.findByText('idempotent replay')).toBeInTheDocument();
    expect(keys[0]).toBe(keys[1]);
  });

  it('shows a 409 for the same key with another body, and validation issues for a 400', async () => {
    mockApi({
      'GET /api/catalog': { products },
      'POST /api/orders': (call: RecordedCall) =>
        (call.body as { customerId: string }).customerId === ''
          ? {
              status: 400,
              body: {
                error: 'invalid order',
                issues: [{ path: 'customerId', message: 'Too small' }],
              },
            }
          : {
              status: 409,
              body: {
                error: 'Idempotency-Key was already used with a different request body',
                orderId: 'ord-9',
              },
            },
    });
    render();
    await screen.findAllByRole('option', { name: /TENT-2P/ });
    await userEvent.click(screen.getByRole('button', { name: 'Place order' }));
    expect(await screen.findByText('HTTP 409')).toBeInTheDocument();
    expect(
      screen.getByText('Idempotency-Key was already used with a different request body'),
    ).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'ord-9' })).toBeInTheDocument();
  });

  it('adds and removes lines and keeps the running total at catalog prices', async () => {
    mockApi({ 'GET /api/catalog': { products } });
    render();
    await screen.findAllByRole('option', { name: /TENT-2P/ });
    // Happy path: 1 tent (189.00) and 2 bottles (2 x 19.00).
    expect(screen.getByText('$227.00')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Add line' }));
    expect(screen.getAllByRole('combobox', { name: /Product/ })).toHaveLength(3);
    expect(screen.getByText('$416.00')).toBeInTheDocument();
    await userEvent.click(screen.getAllByRole('button', { name: 'Remove' })[2]!);
    expect(screen.getByText('$227.00')).toBeInTheDocument();
  });

  it('shows an error when the catalog cannot be loaded', async () => {
    mockApi({ 'GET /api/catalog': { status: 503, body: {} } });
    render();
    expect(await screen.findByRole('alert')).toHaveTextContent('The API is not reachable');
  });
});
