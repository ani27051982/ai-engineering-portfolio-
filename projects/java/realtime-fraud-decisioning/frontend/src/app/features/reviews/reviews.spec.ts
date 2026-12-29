// Tests for the review queue page: pending cases, resolving with a note,
// conflicts and resolved cases.
//
// Author: Animesh Kumar Dubey

import { MODEL, person, reviewCase } from '../../../testing/fixtures';
import { buttonByText, byTestId, render, text, typeInto } from '../../../testing/test-setup';
import { ReviewsPage } from './reviews';

async function ready(
  cases = [reviewCase('tx-r1'), reviewCase('tx-r2', { accountId: 'acct-demo-003' })],
) {
  const harness = await render(ReviewsPage);
  const list = harness.http.expectOne((r) => r.url === '/api/v1/reviews');
  expect(list.request.params.get('status')).toBe('PENDING');
  list.flush(cases);
  harness.http.expectOne('/api/v1/model').flush(MODEL);
  await harness.settle();
  return harness;
}

describe('ReviewsPage', () => {
  it('lists pending cases with score and reasons', async () => {
    const { el } = await ready();
    const table = text(byTestId(el, 'cases-table'));
    expect(table).toContain('tx-r1');
    expect(table).toContain('acct-demo-003');
    expect(table).toContain('EUR 899.00');
    expect(table).toContain('0.410');
    expect(table).toContain('NEW_DEVICE');
  });

  it('resolves a case with a note and reloads the queue', async () => {
    const { http, el, settle } = await ready();
    buttonByText(el, 'Review').click();
    await settle();
    expect(text(byTestId(el, 'case-detail'))).toContain('Case tx-r1');
    typeInto(byTestId<HTMLTextAreaElement>(el, 'note'), ' Cardholder confirmed by phone. ');
    byTestId<HTMLButtonElement>(el, 'approve').click();
    await settle();

    const req = http.expectOne('/api/v1/reviews/tx-r1/resolve');
    expect(req.request.body).toEqual({
      outcome: 'APPROVE',
      note: 'Cardholder confirmed by phone.',
    });
    req.flush(
      reviewCase('tx-r1', {
        status: 'RESOLVED',
        outcome: 'APPROVE',
        note: 'Cardholder confirmed by phone.',
        resolvedAt: '2026-12-16T10:05:00Z',
      }),
    );
    await settle();
    http.expectOne((r) => r.url === '/api/v1/reviews').flush([reviewCase('tx-r2')]);
    await settle();

    expect(text(byTestId(el, 'resolved-notice'))).toContain('tx-r1 resolved as APPROVE');
    expect(text(byTestId(el, 'cases-table'))).not.toContain('tx-r1');
    expect(el.querySelector('[data-testid="case-detail"]')).toBeNull();
  });

  it('explains a conflict when another analyst resolved the case first', async () => {
    const { http, el, settle } = await ready();
    buttonByText(el, 'Review').click();
    await settle();
    byTestId<HTMLButtonElement>(el, 'decline').click();
    await settle();
    http
      .expectOne('/api/v1/reviews/tx-r1/resolve')
      .flush(
        { title: 'Conflict', status: 409, detail: 'Review case tx-r1 is already resolved' },
        { status: 409, statusText: 'Conflict' },
      );
    await settle();
    expect(text(el)).toContain('Already resolved by someone else');
    expect(text(el)).toContain('Review case tx-r1 is already resolved');
    // The reloaded queue no longer holds the case: its panel closes, the explanation stays.
    http.expectOne((r) => r.url === '/api/v1/reviews').flush([reviewCase('tx-r2')]);
    await settle();
    expect(el.querySelector('[data-testid="case-detail"]')).toBeNull();
    expect(text(el)).toContain('Already resolved by someone else');
    expect(text(el)).toContain('Review case tx-r1 is already resolved');

    buttonByText(el, 'Review').click();
    await settle();
    expect(text(el)).not.toContain('Already resolved by someone else');
  });

  it('shows resolved cases with their outcome and note', async () => {
    const { http, el, settle } = await ready([]);
    expect(text(el)).toContain('No transactions are waiting for review');
    buttonByText(el, 'Resolved').click();
    await settle();
    const req = http.expectOne((r) => r.url === '/api/v1/reviews');
    expect(req.request.params.get('status')).toBe('RESOLVED');
    req.flush([
      reviewCase('tx-old', {
        status: 'RESOLVED',
        outcome: 'DECLINE',
        note: 'Device seen in other fraud.',
        resolvedAt: '2026-12-16T10:05:00Z',
        resolvedBy: 'anna',
      }),
    ]);
    await settle();
    const table = text(byTestId(el, 'cases-table'));
    expect(table).toContain('DECLINE');
    expect(table).toContain('Device seen in other fraud.');
    expect(table).toContain('by anna');
  });

  it('points only an admin to the scoring page when the queue is empty', async () => {
    const { http, el, settle } = await render(ReviewsPage, person('analyst'));
    http.expectOne('/api/v1/model').flush(MODEL);
    http.expectOne((r) => r.url === '/api/v1/reviews').flush([]);
    await settle();
    expect(text(el)).toContain('No transactions are waiting for review');
    expect(text(el)).not.toContain('scoring page');
  });
});
