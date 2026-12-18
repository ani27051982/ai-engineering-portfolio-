// Tests for API error mapping, reason code sorting, format helpers and the
// score form helpers.
//
// Author: Animesh Kumar Dubey

import { HttpErrorResponse, HttpHeaders } from '@angular/common/http';
import { fromUtcInput, newTransactionId, toUtcInput } from '../features/score/score';
import {
  formatInt,
  formatMoney,
  formatMs,
  formatPercent,
  formatScore,
  formatTime,
} from '../shared/format';
import { DECISIONS } from './api.models';
import { toApiProblem } from './api-error';
import { describeReason, ruleHits } from './reasons';

describe('toApiProblem', () => {
  it('reads RFC 9457 problem details with field errors', () => {
    const problem = toApiProblem(
      new HttpErrorResponse({
        status: 400,
        error: {
          title: 'Bad Request',
          status: 400,
          detail: 'Request validation failed',
          errors: [{ field: 'country', message: 'must be an ISO 3166 alpha 2 code' }],
        },
      }),
    );
    expect(problem).toEqual({
      status: 400,
      code: 'Bad Request',
      message: 'Request validation failed',
      details: ['country: must be an ISO 3166 alpha 2 code'],
      retryAfterSeconds: null,
    });
  });

  it('keeps Retry-After of a 503 from the service', () => {
    const problem = toApiProblem(
      new HttpErrorResponse({
        status: 503,
        error: { title: 'Service Unavailable', detail: 'A backing store is unavailable' },
        headers: new HttpHeaders({ 'Retry-After': '1' }),
      }),
    );
    expect(problem.message).toBe('A backing store is unavailable');
    expect(problem.retryAfterSeconds).toBe(1);
  });

  it('reports an unreachable service for network errors and proxy pages', () => {
    expect(toApiProblem(new HttpErrorResponse({ status: 0 })).code).toBe('api_unreachable');
    expect(toApiProblem(new HttpErrorResponse({ status: 502, error: '<html>' })).message).toBe(
      'The fraud decisioning API is not reachable (HTTP 502). Check that the service is running.',
    );
    expect(toApiProblem(new HttpErrorResponse({ status: 500, error: 'x' })).code).toBe('http_500');
  });
});

describe('reasons', () => {
  it('sorts codes into hard rules, fallback rules, system events and model reasons', () => {
    expect(describeReason('BLOCKED_COUNTRY').kind).toBe('rule');
    expect(describeReason('FALLBACK_VELOCITY_1H').kind).toBe('fallback');
    expect(describeReason('MODEL_TIMEOUT').kind).toBe('system');
    expect(describeReason('RISKY_MERCHANT_GIFT_CARDS')).toEqual({
      code: 'RISKY_MERCHANT_GIFT_CARDS',
      kind: 'model',
      label: 'Merchant category: gift cards',
    });
    expect(describeReason('SOMETHING_NEW').label).toBe('SOMETHING_NEW');
    expect(
      ruleHits(['HIGH_AMOUNT', 'AMOUNT_OVER_LIMIT', 'FALLBACK_HIGH_AMOUNT']).map((r) => r.code),
    ).toEqual(['AMOUNT_OVER_LIMIT', 'FALLBACK_HIGH_AMOUNT']);
  });
});

describe('format helpers', () => {
  it('formats counts, money, scores, latencies and shares', () => {
    expect(formatInt(12345)).toBe('12,345');
    expect(formatMoney(129.9, 'EUR')).toBe('EUR 129.90');
    expect(formatMoney(10000, null)).toBe('10,000.00');
    expect(formatScore(0.0343)).toBe('0.034');
    expect(formatScore(null)).toBe('no score');
    expect(formatMs(13.204)).toBe('13.2 ms');
    expect(formatMs(0.5)).toBe('0.50 ms');
    expect(formatMs(250)).toBe('250 ms');
    expect(formatPercent(1, 4)).toBe('25.0 %');
    expect(formatPercent(1, 0)).toBeNull();
  });

  it('shows a dash for missing values and keeps an unreadable time as given', () => {
    expect(formatInt(null)).toBe('–');
    expect(formatMoney(undefined, 'EUR')).toBe('–');
    expect(formatMs(null)).toBe('–');
    expect(formatTime(null)).toBe('–');
    expect(formatTime('')).toBe('–');
    expect(formatTime('not a time')).toBe('not a time');
    expect(formatTime('2026-12-16T10:05:31Z')).toMatch(/2026/);
  });

  it('lists the three decisions from the mildest', () => {
    expect(DECISIONS).toEqual(['APPROVE', 'REVIEW', 'DECLINE']);
  });
});

describe('score form helpers', () => {
  it('makes transaction ids that fit the API limit and differ per call', () => {
    const id = newTransactionId(1_800_000_000_000, () => 0.5);
    expect(id).toMatch(/^ui-[0-9a-z]+-[0-9a-z]{4}$/);
    expect(id.length).toBeLessThanOrEqual(64);
    expect(newTransactionId()).not.toBe(newTransactionId());
  });

  it('reads the time field as UTC', () => {
    expect(toUtcInput(new Date('2026-12-16T02:30:45Z'))).toBe('2026-12-16T02:30');
    expect(fromUtcInput('2026-12-16T02:30')).toBe('2026-12-16T02:30:00.000Z');
    expect(fromUtcInput('2026-12-16T02:30:15')).toBe('2026-12-16T02:30:15.000Z');
    expect(fromUtcInput('')).toBeNull();
  });
});
