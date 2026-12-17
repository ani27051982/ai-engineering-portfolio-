// Tests for the payment detail page: timeline, balanced postings per ledger transaction, the
// actions the state allows, and a 409 illegal transition shown with its problem code.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http } from 'msw';
import { describe, expect, it } from 'vitest';

import { authorized, settled } from '../test/fixtures';
import { renderApp } from '../test/render';
import { problem, server } from '../test/server';

describe('Payment detail page', () => {
  it('shows the state timeline and the postings of every ledger transaction', async () => {
    renderApp(`/payments/${settled.id}`);
    expect(await screen.findByText('State timeline')).toBeInTheDocument();
    // authorize, capture, settle: three transactions, each with debits equal to credits.
    expect(await screen.findAllByText('debits = credits')).toHaveLength(3);
    expect(screen.getByText('AUTHORIZATION')).toBeInTheDocument();
    expect(screen.getByText('CAPTURE')).toBeInTheDocument();
    expect(screen.getByText('SETTLEMENT')).toBeInTheDocument();
    expect(screen.getAllByText('revenue:fees').length).toBeGreaterThan(0);
    expect(screen.getByText(/reason: rec_/)).toBeInTheDocument();
    // A settled payment can only be refunded.
    expect(screen.getByRole('button', { name: 'Refund' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Capture' })).not.toBeInTheDocument();
  });

  it('captures an authorized payment', async () => {
    const { user } = renderApp(`/payments/${authorized.id}`);
    await user.click(await screen.findByRole('button', { name: 'Capture' }));
    const status = await screen.findByText(/Capture: HTTP 200/);
    expect(within(status).getByText(/^ui-capture-/)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Void' })).toBeInTheDocument();
  });

  it('shows an illegal transition as a problem with its code', async () => {
    server.use(
      http.post('/api/v1/payments/:id/void', () =>
        problem(409, 'illegal_transition', 'cannot move CAPTURED to VOIDED'),
      ),
    );
    const { user } = renderApp(`/payments/${authorized.id}`);
    await user.click(await screen.findByRole('button', { name: 'Void' }));
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('Void failed');
    expect(alert).toHaveTextContent('illegal_transition');
    expect(alert).toHaveTextContent('cannot move CAPTURED to VOIDED');
  });

  it('refunds part of a captured payment', async () => {
    const { user } = renderApp(`/payments/${settled.id}`);
    await user.type(await screen.findByLabelText('Refund amount'), '1.00');
    await user.click(screen.getByRole('button', { name: 'Refund' }));
    expect(await screen.findByText(/Refund: HTTP 201/)).toBeInTheDocument();
  });

  it('shows a 404 for an unknown payment', async () => {
    renderApp('/payments/pay_missing');
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'payment pay_missing does not exist',
    );
  });
});
