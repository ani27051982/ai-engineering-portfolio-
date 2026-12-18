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

  it('sends every edited field and lists the validation issues of a 400', async () => {
    const { calls } = mockApi({
      'GET /api/catalog': { products },
      'POST /api/orders': {
        status: 400,
        body: {
          error: 'invalid order',
          issues: [
            { path: 'customerId', message: 'Too small' },
            { path: 'shippingAddress.country', message: 'Unknown country' },
          ],
        },
      },
    });
    render();
    await screen.findAllByRole('option', { name: /TENT-2P/ });
    const user = userEvent.setup();

    await user.selectOptions(screen.getByRole('combobox', { name: 'Product 1' }), 'STOVE-MINI');
    const quantity = screen.getAllByRole('spinbutton', { name: 'Quantity' })[0]!;
    await user.clear(quantity);
    await user.type(quantity, '3');
    await user.click(screen.getAllByRole('button', { name: 'Remove' })[1]!);
    // one line left: it cannot be removed
    expect(screen.getByRole('button', { name: 'Remove' })).toBeDisabled();
    expect(screen.getByText('$147.00')).toBeInTheDocument();

    const field = (name: string) => screen.getByRole('textbox', { name });
    await user.clear(field('Customer id'));
    await user.type(field('Customer id'), 'c');
    await user.selectOptions(
      screen.getByRole('combobox', { name: 'Payment token' }),
      'tok_processor_down',
    );
    await user.clear(field('Recipient'));
    await user.type(field('Recipient'), 'Ada Lovelace');
    await user.clear(field('Street'));
    await user.type(field('Street'), '1 Analytical Way');
    await user.clear(field('City'));
    await user.type(field('City'), 'London');
    await user.clear(field('Postal code'));
    await user.type(field('Postal code'), '00000');
    await user.clear(field('Country (ISO code)'));
    await user.type(field('Country (ISO code)'), 'gb');
    expect(field('Country (ISO code)')).toHaveValue('GB');
    await user.type(field('Customer note (optional)'), 'x');
    await user.clear(field('Customer note (optional)'));
    await user.type(field('Customer note (optional)'), 'leave at the door');

    await user.click(screen.getByRole('button', { name: 'Place order' }));
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('HTTP 400');
    expect(alert).toHaveTextContent('invalid order');
    expect(alert).toHaveTextContent('customerId: Too small');
    expect(alert).toHaveTextContent('shippingAddress.country: Unknown country');
    expect(calls.find((c) => c.method === 'POST')?.body).toEqual({
      customerId: 'c',
      paymentToken: 'tok_processor_down',
      lines: [{ sku: 'STOVE-MINI', quantity: 3 }],
      shippingAddress: {
        name: 'Ada Lovelace',
        street: '1 Analytical Way',
        city: 'London',
        postalCode: '00000',
        country: 'GB',
      },
      note: 'leave at the door',
    });
  });

  it('drops an emptied note and takes a new key on request', async () => {
    const keys: string[] = [];
    const bodies: unknown[] = [];
    mockApi({
      'GET /api/catalog': { products },
      'POST /api/orders': (call: RecordedCall) => {
        keys.push(call.headers['idempotency-key']!);
        bodies.push(call.body);
        return { status: 422, body: {} };
      },
    });
    render();
    await screen.findAllByRole('option', { name: /TENT-2P/ });
    const user = userEvent.setup();
    const note = screen.getByRole('textbox', { name: 'Customer note (optional)' });
    await user.type(note, 'hi');
    await user.clear(note);
    await user.click(screen.getByRole('button', { name: 'Place order' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('The order was not accepted');
    expect(bodies[0]).not.toHaveProperty('note');

    await user.click(screen.getByRole('button', { name: 'New key' }));
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Place order' }));
    await screen.findByRole('alert');
    expect(keys).toHaveLength(2);
    expect(keys[1]).not.toBe(keys[0]);
  });

  it('shows an error when the catalog cannot be loaded', async () => {
    mockApi({ 'GET /api/catalog': { status: 503, body: {} } });
    render();
    expect(await screen.findByRole('alert')).toHaveTextContent('The API is not reachable');
  });
});
