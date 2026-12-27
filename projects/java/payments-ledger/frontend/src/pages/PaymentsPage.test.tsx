// Tests for the payments page: the list with state badges, filters, creating a payment with an
// Idempotency-Key, and a retry after a lost response that reuses the same key.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { authorized } from '../test/fixtures';
import { renderApp } from '../test/render';
import { problem, server } from '../test/server';

describe('Payments page', () => {
  it('lists payments with their state badges and the backend in the header', async () => {
    renderApp('/');
    const table = await screen.findByRole('table');
    const rows = within(table).getAllByRole('row');
    expect(rows).toHaveLength(5); // header + 4 recorded payments
    expect(within(table).getByText('settled')).toBeInTheDocument();
    expect(within(table).getByText('partially refunded')).toBeInTheDocument();
    expect(within(table).getByText('voided')).toBeInTheDocument();
    expect(screen.getByText('API up: in memory')).toBeInTheDocument();
    expect(screen.getByText('ledger balanced')).toBeInTheDocument();
  });

  it('filters by state through the query string', async () => {
    const { user } = renderApp('/payments');
    await screen.findByRole('table');
    await user.selectOptions(screen.getByLabelText('Filter by state'), 'AUTHORIZED');
    const table = await screen.findByRole('table');
    await expect.poll(() => within(table).getAllByRole('row')).toHaveLength(2);
    expect(within(table).getByText(authorized.id)).toBeInTheDocument();
  });

  it('creates a payment with an Idempotency-Key and opens it', async () => {
    const keys: (string | null)[] = [];
    let sent: unknown = null;
    server.use(
      http.post('/api/v1/payments', async ({ request }) => {
        keys.push(request.headers.get('Idempotency-Key'));
        sent = await request.json();
        return HttpResponse.json(authorized, { status: 201 });
      }),
    );
    const { user } = renderApp('/payments');
    await screen.findAllByRole('option', { name: 'Blue Heron Books' });
    await user.type(screen.getByPlaceholderText('25.00'), '12.34');
    await user.selectOptions(screen.getByLabelText('Currency'), 'EUR');
    await user.click(screen.getByLabelText('capture'));
    await user.click(screen.getByRole('button', { name: 'Create' }));
    expect(await screen.findByText('State timeline')).toBeInTheDocument();
    expect(keys).toHaveLength(1);
    expect(keys[0]).toMatch(/^ui-pay-/);
    expect(sent).toMatchObject({
      merchant_id: 'blue-heron-books',
      amount: 1234,
      currency: 'EUR',
      capture: true,
    });
  });

  it('retries with the same key after a lost response', async () => {
    const keys: (string | null)[] = [];
    server.use(
      http.post('/api/v1/payments', ({ request }) => {
        keys.push(request.headers.get('Idempotency-Key'));
        if (keys.length === 1) return HttpResponse.error();
        return HttpResponse.json(authorized, {
          status: 201,
          headers: { 'Idempotent-Replayed': 'true' },
        });
      }),
    );
    const { user } = renderApp('/payments');
    await screen.findAllByRole('option', { name: 'Blue Heron Books' });
    await user.type(screen.getByPlaceholderText('25.00'), '5');
    await user.click(screen.getByRole('button', { name: 'Create' }));
    expect(await screen.findByText('Create payment failed')).toBeInTheDocument();
    expect(screen.getByText(/trying again sends the same Idempotency-Key/)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Create' }));
    expect(await screen.findByText('State timeline')).toBeInTheDocument();
    expect(keys).toHaveLength(2);
    expect(keys[1]).toBe(keys[0]);
  });

  it.each([500, 503])('retries with the same key after a %i', async (status) => {
    const keys: (string | null)[] = [];
    server.use(
      http.post('/api/v1/payments', ({ request }) => {
        keys.push(request.headers.get('Idempotency-Key'));
        return keys.length === 1
          ? problem(status, 'internal_error', 'retry with the same Idempotency-Key')
          : HttpResponse.json(authorized, { status: 201 });
      }),
    );
    const { user } = renderApp('/payments');
    await screen.findAllByRole('option', { name: 'Blue Heron Books' });
    await user.type(screen.getByPlaceholderText('25.00'), '5');
    await user.click(screen.getByRole('button', { name: 'Create' }));
    expect(await screen.findByText('Create payment failed')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Create' }));
    expect(await screen.findByText('State timeline')).toBeInTheDocument();
    expect(keys).toHaveLength(2);
    expect(keys[1]).toBe(keys[0]);
  });

  it('shows an offline API', async () => {
    server.use(
      http.get('/api/v1/payments', () => HttpResponse.error()),
      http.get('/api/v1/stats', () => HttpResponse.error()),
    );
    renderApp('/payments');
    expect(await screen.findByText('The API is offline')).toBeInTheDocument();
    expect(await screen.findByText('API offline')).toBeInTheDocument();
  });

  it('has a not-found page', async () => {
    renderApp('/nope');
    expect(await screen.findByText('Page not found')).toBeInTheDocument();
  });
});
