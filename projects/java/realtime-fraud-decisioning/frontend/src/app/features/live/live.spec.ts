// Tests for the live page: counters, newest-first event stream, polling, pause,
// filters and outages.
//
// Author: Animesh Kumar Dubey

import { DecisionEvent } from '../../core/api.models';
import { STATS, decisionEvent, person } from '../../../testing/fixtures';
import { buttonByText, byTestId, render, text } from '../../../testing/test-setup';
import { LivePage, POLL_INTERVAL_MS } from './live';

type Http = Awaited<ReturnType<typeof render>>['http'];

function flushPoll(http: Http, events: DecisionEvent[], stats = STATS): void {
  http.expectOne('/api/v1/stats').flush(stats);
  const req = http.expectOne((r) => r.url === '/api/v1/admin/events');
  expect(req.request.params.get('limit')).toBe('100');
  req.flush(events);
}

describe('LivePage', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it('shows the counters and the stream newest first, with rule hits, fallback and resolutions', async () => {
    const { http, el, settle } = await render(LivePage);
    flushPoll(http, [
      decisionEvent(1),
      decisionEvent(2, {
        decision: 'DECLINE',
        score: null,
        reasons: ['BLOCKED_COUNTRY'],
        transactionId: 'tx-blocked',
      }),
      decisionEvent(3, {
        decision: 'REVIEW',
        score: null,
        reasons: ['FALLBACK_HIGH_AMOUNT', 'MODEL_ERROR'],
        fallbackUsed: true,
      }),
      decisionEvent(4, {
        type: 'REVIEW_RESOLVED',
        transactionId: 'tx-3',
        transaction: null,
        decision: 'DECLINE',
        score: null,
        reasons: [],
      }),
    ]);
    await settle();

    const stats = text(byTestId(el, 'stats'));
    expect(stats).toMatch(/Decisions\s*4/);
    expect(stats).toContain('50.0 %'); // 2 of 4 approved
    expect(stats).toContain('1.25 ms'); // p50
    expect(stats).toContain('13.2 ms / 13.2 ms');

    const rows = Array.from(byTestId(el, 'events-table').querySelectorAll('tbody tr')).map(text);
    expect(rows).toHaveLength(4);
    expect(rows[0]).toContain('Analyst review resolved');
    expect(rows[1]).toContain('fallback');
    expect(rows[1]).toContain('FALLBACK_HIGH_AMOUNT');
    expect(rows[2]).toContain('tx-blocked');
    expect(rows[2]).toContain('rule hit');
    expect(rows[2]).toContain('no score');
    expect(rows[3]).toContain('EUR 42.50');
    expect(rows[3]).toContain('grocery, DE');
    expect(rows[3]).toContain('0.034');
  });

  it('polls every two seconds and stops while paused', async () => {
    const { http, el, settle } = await render(LivePage);
    flushPoll(http, [decisionEvent(1)]);
    await settle();

    vi.advanceTimersByTime(POLL_INTERVAL_MS);
    await settle();
    flushPoll(http, [decisionEvent(1), decisionEvent(2, { transactionId: 'tx-new' })]);
    await settle();
    expect(text(el)).toContain('tx-new');
    expect(el.querySelectorAll('tr.fresh')).toHaveLength(1);

    byTestId<HTMLButtonElement>(el, 'pause').click();
    await settle();
    vi.advanceTimersByTime(POLL_INTERVAL_MS * 3);
    await settle();
    http.expectNone('/api/v1/stats');
    expect(text(el)).toContain('Paused');

    byTestId<HTMLButtonElement>(el, 'pause').click();
    await settle();
    flushPoll(http, []);
  });

  it('filters by decision', async () => {
    const { http, el, settle } = await render(LivePage);
    flushPoll(http, [
      decisionEvent(1),
      decisionEvent(2, { decision: 'DECLINE', transactionId: 'tx-d' }),
    ]);
    await settle();
    buttonByText(el, 'DECLINE').click();
    await settle();
    const rows = byTestId(el, 'events-table').querySelectorAll('tbody tr');
    expect(rows).toHaveLength(1);
    expect(text(rows[0])).toContain('tx-d');
  });

  it('says when the service is unreachable and keeps trying', async () => {
    const { http, el, settle } = await render(LivePage);
    http.expectOne((r) => r.url === '/api/v1/admin/events'); // cancelled when stats fails
    http.expectOne('/api/v1/stats').flush('<html>', { status: 502, statusText: 'Bad Gateway' });
    await settle();
    expect(text(el)).toContain('The fraud decisioning API is not reachable (HTTP 502)');

    vi.advanceTimersByTime(POLL_INTERVAL_MS);
    await settle();
    flushPoll(http, []);
    await settle();
    expect(text(el)).not.toContain('not reachable');
    expect(text(el)).toContain('No decisions yet');
  });

  it('shows a viewer no account and no way to the pages of other roles', async () => {
    const { http, el, settle } = await render(LivePage, person('viewer'));
    const hidden = decisionEvent(1);
    hidden.accountId = null;
    flushPoll(http, [hidden]);
    await settle();
    expect(text(byTestId(el, 'events-table'))).toContain('tx-1');
    expect(text(byTestId(el, 'events-table'))).not.toContain('acct');
    expect(text(el)).not.toContain('Open the queue');
    await vi.advanceTimersByTimeAsync(POLL_INTERVAL_MS);
    flushPoll(http, []);
    await settle();
    expect(text(el)).toContain('They arrive here as soon as payments are scored');
  });
});
