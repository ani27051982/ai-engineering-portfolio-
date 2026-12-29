// Tests for the score page: preset scoring, idempotent replay, client-side
// validation and API field errors.
//
// Author: Animesh Kumar Dubey

import { TestBed } from '@angular/core/testing';
import { MODEL, person } from '../../../testing/fixtures';
import { byTestId, render, text, typeInto } from '../../../testing/test-setup';
import { ScorePage } from './score';

async function ready() {
  const harness = await render(ScorePage);
  harness.http.expectOne('/api/v1/model').flush(MODEL);
  await harness.settle();
  return harness;
}

describe('ScorePage', () => {
  it('scores a preset scenario and explains the decision and the account state', async () => {
    const { http, el, settle } = await ready();
    byTestId<HTMLButtonElement>(el, 'preset-blocked-country').click();
    await settle();
    byTestId<HTMLButtonElement>(el, 'submit').click();
    await settle();

    const req = http.expectOne('/api/v1/transactions/score');
    const body = req.request.body;
    expect(body).toMatchObject({
      accountId: 'acct-demo-001',
      amount: 120,
      currency: 'EUR',
      merchantCategory: 'travel',
      country: 'KP',
      deviceId: 'dev-phone-01',
    });
    expect(body.transactionId).toMatch(/^ui-/);
    expect(body.timestamp).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:00\.000Z$/);
    req.flush(
      {
        transactionId: body.transactionId,
        decision: 'DECLINE',
        score: null,
        reasons: ['BLOCKED_COUNTRY'],
        modelVersion: 'fraud-lr-1.0.0',
        latencyMs: 0.42,
        fallbackUsed: false,
      },
      { headers: { 'Idempotent-Replay': 'false' } },
    );
    await settle();
    http.expectOne('/api/v1/admin/features/acct-demo-001').flush({
      accountId: 'acct-demo-001',
      transactionsRetained: 3,
      amountRetained: 291.4,
      lastDeviceId: 'dev-phone-01',
      lastCountry: 'KP',
      lastSeen: '2026-12-16T10:00:00Z',
    });
    await settle();

    expect(text(byTestId(el, 'decision'))).toContain('DECLINE');
    expect(text(byTestId(el, 'decision'))).toContain('no score');
    expect(text(byTestId(el, 'decision'))).not.toContain('idempotent replay');
    expect(text(byTestId(el, 'rule-hits'))).toContain('Country on the block list BLOCKED_COUNTRY');
    expect(text(byTestId(el, 'latency'))).toBe('0.42 ms in the service');
    expect(text(byTestId(el, 'account'))).toContain('3 (291.40)');
    // A new id is ready for the next transaction.
    expect(byTestId<HTMLInputElement>(el, 'transactionId').value).not.toBe(body.transactionId);
  });

  it('sends the same transaction again and shows the idempotent replay', async () => {
    const { http, el, settle } = await ready();
    byTestId<HTMLButtonElement>(el, 'submit').click();
    await settle();
    const first = http.expectOne('/api/v1/transactions/score');
    const response = {
      transactionId: first.request.body.transactionId,
      decision: 'APPROVE',
      score: 0.034,
      reasons: ['HIGH_AMOUNT'],
      modelVersion: 'fraud-lr-1.0.0',
      latencyMs: 13.2,
      fallbackUsed: false,
    };
    first.flush(response, { headers: { 'Idempotent-Replay': 'false' } });
    await settle();
    http
      .expectOne((r) => r.url.startsWith('/api/v1/admin/features/'))
      .flush(null, {
        status: 404,
        statusText: 'Not Found',
      });
    await settle();

    byTestId<HTMLButtonElement>(el, 'resend').click();
    await settle();
    const again = http.expectOne('/api/v1/transactions/score');
    expect(again.request.body).toEqual(first.request.body);
    again.flush(response, { headers: { 'Idempotent-Replay': 'true' } });
    await settle();
    http
      .expectOne((r) => r.url.startsWith('/api/v1/admin/features/'))
      .flush({
        accountId: 'acct-demo-001',
        transactionsRetained: 1,
        amountRetained: 42.5,
        lastDeviceId: 'dev-phone-01',
        lastCountry: 'DE',
        lastSeen: '2026-12-16T10:00:00Z',
      });
    await settle();
    expect(text(byTestId(el, 'decision'))).toContain('idempotent replay');
    expect(text(byTestId(el, 'model-reasons'))).toContain('High amount HIGH_AMOUNT');
  });

  it('does not send a transaction the API would reject', async () => {
    const { http, el, settle } = await ready();
    typeInto(byTestId<HTMLInputElement>(el, 'country'), 'Germany');
    typeInto(byTestId<HTMLInputElement>(el, 'amount'), '12.345');
    byTestId<HTMLButtonElement>(el, 'submit').click();
    await settle();
    http.expectNone('/api/v1/transactions/score');
    expect(text(el)).toContain('Two letters, for example DE');
    expect(text(el)).toContain('At least 0.01, with up to two decimals');
  });

  it('does not send ids that the service cannot take', async () => {
    const { http, el, settle } = await ready();
    typeInto(byTestId<HTMLInputElement>(el, 'transactionId'), 'ord/2026/17');
    byTestId<HTMLButtonElement>(el, 'submit').click();
    await settle();
    http.expectNone('/api/v1/transactions/score');
    expect(text(el)).toContain('Up to 64 letters, digits and . _ : -');
  });

  it('says why there are no model reasons', async () => {
    for (const [score, reason] of [
      [0.002124, 'None: no feature raised the score noticeably.'],
      [null, 'None: the model did not score this transaction.'],
    ] as const) {
      const { http, el, settle } = await ready();
      byTestId<HTMLButtonElement>(el, 'submit').click();
      await settle();
      const req = http.expectOne('/api/v1/transactions/score');
      req.flush({
        transactionId: req.request.body.transactionId,
        decision: 'APPROVE',
        score,
        reasons: [],
        modelVersion: 'fraud-lr-1.0.0',
        latencyMs: 1,
        fallbackUsed: score === null,
      });
      await settle();
      http.expectOne((r) => r.url.startsWith('/api/v1/admin/features/'));
      expect(text(byTestId(el, 'no-model-reasons'))).toBe(reason);
      TestBed.resetTestingModule();
    }
  });

  it('never fills in a night scenario that is still to come', async () => {
    vi.useFakeTimers({ toFake: ['Date'], now: new Date('2026-12-16T00:10:00Z') });
    try {
      const { el, settle } = await ready();
      byTestId<HTMLButtonElement>(el, 'preset-night-electronics').click();
      await settle();
      expect(byTestId<HTMLInputElement>(el, 'timestamp').value).toBe('2026-12-15T02:30');
    } finally {
      vi.useRealTimers();
    }
  });

  it('shows the field errors of a 400 from the service', async () => {
    const { http, el, settle } = await ready();
    byTestId<HTMLButtonElement>(el, 'submit').click();
    await settle();
    http.expectOne('/api/v1/transactions/score').flush(
      {
        title: 'Bad Request',
        status: 400,
        detail: 'Request validation failed',
        errors: [{ field: 'currency', message: 'must be an ISO 4217 code' }],
      },
      { status: 400, statusText: 'Bad Request' },
    );
    await settle();
    expect(text(el)).toContain('Request validation failed');
    expect(text(el)).toContain('currency: must be an ISO 4217 code');
  });

  it('shows an admin who is no analyst the decision, and nothing about the account', async () => {
    const { http, el, settle } = await render(ScorePage, person('admin'));
    http.expectOne('/api/v1/model').flush(MODEL);
    await settle();
    byTestId<HTMLButtonElement>(el, 'submit').click();
    await settle();
    http.expectOne('/api/v1/transactions/score').flush({
      transactionId: 'ui-1',
      decision: 'REVIEW',
      score: 0.41,
      reasons: ['NEW_DEVICE'],
      modelVersion: 'fraud-lr-1.0.0',
      latencyMs: 0.42,
      fallbackUsed: false,
    });
    await settle();
    expect(text(byTestId(el, 'decision'))).toContain('REVIEW');
    expect(text(el)).toContain('review queue, where an analyst decides it');
    expect(text(el)).not.toContain('Account in the feature store');
    http.verify();
  });
});
