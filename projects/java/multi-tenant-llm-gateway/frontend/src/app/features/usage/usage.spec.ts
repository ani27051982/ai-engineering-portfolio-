// Tests for the usage page: newest ledger records, larger windows and the empty
// state.
//
// Author: Animesh Kumar Dubey

import { UsageRecord } from '../../core/api.models';
import { byTestId, render, text } from '../../../testing/test-setup';
import { UsagePage } from './usage';

const records: UsageRecord[] = [
  {
    requestId: 'req-2',
    occurredAt: '2026-12-16T10:01:00Z',
    model: 'smart',
    provider: 'anthropic',
    providerModel: 'claude-sonnet-5-5',
    cacheHit: false,
    promptTokens: 100,
    completionTokens: 50,
    totalTokens: 150,
    costUsd: 0.00105,
  },
  {
    requestId: 'req-1',
    occurredAt: '2026-12-16T10:00:00Z',
    model: 'fast',
    provider: null,
    providerModel: null,
    cacheHit: true,
    promptTokens: 0,
    completionTokens: 0,
    totalTokens: 0,
    costUsd: 0,
  },
];

describe('UsagePage', () => {
  it('lists the newest ledger records with totals', async () => {
    const { http, el, settle } = await render(UsagePage, { apiKey: 'k' });
    const req = http.expectOne((r) => r.url === '/api/v1/usage/records');
    expect(req.request.params.get('limit')).toBe('50');
    req.flush(records);
    await settle();

    expect(text(byTestId(el, 'usage-summary'))).toBe(
      '2 requests listed, 1 cache hits, 150 tokens, $0.00105.',
    );
    const table = text(byTestId(el, 'records-table'));
    expect(table.indexOf('req-2')).toBeLessThan(table.indexOf('req-1'));
    expect(table).toContain('claude-sonnet-5-5');
  });

  it('asks for more records when a larger window is chosen', async () => {
    const { http, el, settle } = await render(UsagePage, { apiKey: 'k' });
    http.expectOne((r) => r.url === '/api/v1/usage/records').flush(records);
    await settle();
    const toggle = Array.from(el.querySelectorAll('mat-button-toggle button')).find((b) =>
      b.textContent?.includes('Last 200'),
    ) as HTMLButtonElement;
    toggle.click();
    await settle();
    expect(
      http.expectOne((r) => r.url === '/api/v1/usage/records').request.params.get('limit'),
    ).toBe('200');
  });

  it('shows an empty state for a tenant with no billable requests', async () => {
    const { http, el, settle } = await render(UsagePage, { apiKey: 'k' });
    http.expectOne((r) => r.url === '/api/v1/usage/records').flush([]);
    await settle();
    expect(el.querySelector('[data-testid="records-table"]')).toBeNull();
    expect(text(el)).toContain('No billable requests');
  });
});
