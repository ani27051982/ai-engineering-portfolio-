// Tests for the review queue page: allowed actions, posting a resolution and
// server errors.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { openReview } from '../test/fixtures';
import { mockApi, renderPage, type RecordedCall } from '../test/utils';
import { ReviewsPage } from './ReviewsPage';

describe('ReviewsPage', () => {
  it('offers only the allowed actions and posts the resolution', async () => {
    const resolved = {
      ...openReview,
      status: 'resolved',
      resolutionAction: 'cancel_and_refund',
      reviewer: 'ops-sam',
      resolvedAt: 1_797_400_009_000,
    };
    let open = true;
    const { calls } = mockApi({
      'GET /api/reviews': () => ({ reviews: open ? [openReview] : [] }),
      'POST /api/reviews/rev-ecf7618b/resolve': () => {
        open = false;
        return resolved;
      },
    });
    renderPage(<ReviewsPage />, { path: '/reviews', route: '/reviews' });
    const form = await screen.findByRole('form', { name: 'Resolve rev-ecf7618b' });
    const select = within(form).getByRole('combobox', { name: /Action/ });
    expect(
      within(select)
        .getAllByRole('option')
        .map((o) => o.textContent),
    ).toEqual(['retry payment', 'request customer info', 'cancel and refund']);
    await userEvent.selectOptions(select, 'cancel_and_refund');
    await userEvent.type(within(form).getByRole('textbox', { name: 'Reviewer' }), 'ops-sam');
    await userEvent.type(
      within(form).getByRole('textbox', { name: 'Note (optional)' }),
      'card flagged by issuer',
    );
    await userEvent.click(within(form).getByRole('button', { name: 'Resolve' }));

    expect(await screen.findByText('Nothing waits for a reviewer')).toBeInTheDocument();
    const post = calls.find((c: RecordedCall) => c.method === 'POST')!;
    expect(post.body).toEqual({
      action: 'cancel_and_refund',
      reviewer: 'ops-sam',
      note: 'card flagged by issuer',
    });
    expect(sessionStorage.getItem('order-ops.reviewer')).toBe('ops-sam');
  });

  it('decides as whoever is signed in, and offers nothing for an order they placed', async () => {
    const own = { ...openReview, id: 'rev-own', placedByYou: true };
    const { calls } = mockApi({
      'GET /api/reviews': { reviews: [{ ...openReview, placedByYou: false }, own] },
      'POST /api/reviews/rev-ecf7618b/resolve': openReview,
    });
    const me = {
      signIn: true,
      name: 'rita',
      fullName: 'Rita Reviewer',
      roles: ['reviewer' as const],
    };
    renderPage(<ReviewsPage />, { path: '/reviews', route: '/reviews', me });
    const form = await screen.findByRole('form', { name: 'Resolve rev-ecf7618b' });
    expect(screen.getAllByRole('form')).toHaveLength(1);
    expect(within(form).getByText('Rita Reviewer')).toBeInTheDocument();
    expect(within(form).queryByRole('textbox', { name: 'Reviewer' })).not.toBeInTheDocument();
    expect(screen.getByRole('article', { name: 'Review rev-own' })).toHaveTextContent(
      'You placed this order, so another reviewer decides about it.',
    );
    await userEvent.click(within(form).getByRole('button', { name: 'Resolve' }));
    await screen.findByRole('button', { name: 'Resolve' });
    expect(calls.find((c) => c.method === 'POST')!.body).toEqual({ action: 'retry_payment' });
    expect(sessionStorage.getItem('order-ops.reviewer')).toBeNull();
  });

  it('shows the server error when the resolution is refused', async () => {
    mockApi({
      'GET /api/reviews': { reviews: [openReview] },
      'POST /api/reviews/rev-ecf7618b/resolve': {
        status: 409,
        body: { error: 'review already resolved' },
      },
    });
    renderPage(<ReviewsPage />, { path: '/reviews', route: '/reviews' });
    const form = await screen.findByRole('form', { name: 'Resolve rev-ecf7618b' });
    await userEvent.type(within(form).getByRole('textbox', { name: 'Reviewer' }), 'ops-sam');
    await userEvent.click(within(form).getByRole('button', { name: 'Resolve' }));
    expect(await within(form).findByRole('alert')).toHaveTextContent('review already resolved');
  });

  it('shows resolved reviews with the reviewer and the action', async () => {
    const resolved = {
      ...openReview,
      status: 'resolved' as const,
      resolutionAction: 'retry_payment',
      reviewer: 'ops-kim',
      note: 'try again',
      resolvedAt: 1_797_400_009_000,
    };
    const { calls } = mockApi({ 'GET /api/reviews': { reviews: [resolved] } });
    renderPage(<ReviewsPage />, { path: '/reviews?status=resolved', route: '/reviews' });
    expect(await screen.findByText(/by ops-kim/)).toHaveTextContent(
      'Resolved as retry payment by ops-kim',
    );
    expect(calls[0]!.path).toBe('/api/reviews?status=resolved&limit=200');
    expect(screen.queryByRole('form')).not.toBeInTheDocument();
  });
});
