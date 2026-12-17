// Tests for the ledger page: trial balance per currency, balances, and an account's postings.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { trialBalance } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('Ledger page', () => {
  it('shows the trial balance per currency and every balance', async () => {
    renderApp('/ledger');
    expect(await screen.findByText('balanced')).toBeInTheDocument();
    expect(screen.getAllByText('debits = credits')).toHaveLength(trialBalance.currencies.length);
    expect(await screen.findByRole('button', { name: 'cash:clearing USD' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'revenue:fees USD' })).toBeInTheDocument();
  });

  it('flags an unbalanced trial balance', async () => {
    const [first] = trialBalance.currencies;
    if (!first) throw new Error('fixture has no currency');
    server.use(
      http.get('/api/v1/ledger/trial-balance', () =>
        HttpResponse.json({
          ...trialBalance,
          balanced: false,
          currencies: [{ ...first, total_credits: first.total_credits + 1, balanced: false }],
        }),
      ),
    );
    renderApp('/ledger');
    expect(await screen.findByText('NOT balanced')).toBeInTheDocument();
    expect(screen.getByText('mismatch')).toBeInTheDocument();
  });

  it('shows the postings of a picked account', async () => {
    const { user } = renderApp('/ledger');
    await user.click(await screen.findByRole('button', { name: 'merchant:blue-heron-books USD' }));
    expect(
      await screen.findByText('Postings: merchant:blue-heron-books (USD)'),
    ).toBeInTheDocument();
    expect(await screen.findAllByText(/^ltx_/)).toHaveLength(3);
  });
});
