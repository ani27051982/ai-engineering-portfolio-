// Tests for the overview page: profile and usage loading, empty state and
// unreachable gateway.
//
// Author: Animesh Kumar Dubey

import { HttpErrorResponse } from '@angular/common/http';
import { TenantProfile, UsageBreakdown, UsageSummary } from '../../core/api.models';
import { render, text } from '../../../testing/test-setup';
import { OverviewPage } from './overview';

const tenant: TenantProfile = {
  tenantId: 'alpha',
  allowedModels: ['fast', 'smart'],
  allowedTools: ['calculator'],
  requestsPerMinute: 60,
  monthlyTokenBudget: 200000,
};

const usage: UsageSummary = {
  tenantId: 'alpha',
  period: '2026-12',
  requests: 8,
  cacheHits: 2,
  promptTokens: 120,
  completionTokens: 80,
  totalTokens: 200,
  costUsd: 0.0002145,
  monthlyTokenBudget: 200000,
  remainingTokens: 160000,
  requestsPerMinute: 60,
};

const breakdown: UsageBreakdown = {
  tenantId: 'alpha',
  period: '2026-12',
  rows: [
    {
      model: 'smart',
      provider: 'anthropic',
      providerModel: 'claude-sonnet-5-5',
      requests: 2,
      cacheHits: 0,
      promptTokens: 60,
      completionTokens: 40,
      totalTokens: 100,
      costUsd: 0.00015,
    },
    {
      model: 'fast',
      provider: 'echo',
      providerModel: 'echo-fast',
      requests: 6,
      cacheHits: 2,
      promptTokens: 60,
      completionTokens: 40,
      totalTokens: 100,
      costUsd: 0.00005,
    },
  ],
};

describe('OverviewPage', () => {
  it('loads the profile, usage and breakdown with the API key and renders them', async () => {
    const { http, el, settle } = await render(OverviewPage, { apiKey: 'alpha-key' });

    const req = http.expectOne('/api/v1/tenant');
    expect(req.request.headers.get('X-Api-Key')).toBe('alpha-key');
    req.flush(tenant);
    http.expectOne('/api/v1/usage').flush(usage);
    http.expectOne('/api/v1/usage/breakdown').flush(breakdown);
    await settle();

    const page = text(el);
    expect(page).toContain('Tenant alpha, month to date (2026-12, UTC)');
    expect(page).toContain('25.0 %'); // 2 cache hits of 8 requests
    expect(page).toContain('160,000 of 200,000 tokens left');
    expect(page).toContain('20.0 % used');
    expect(page).toContain('claude-sonnet-5-5');
    expect(page).toContain('stand-in'); // the echo row
    expect(page).toContain('75 %'); // smart's share of cost
    http.verify();
  });

  it('shows an empty state when the month has no billable requests', async () => {
    const { http, el, settle } = await render(OverviewPage, { apiKey: 'k' });
    http.expectOne('/api/v1/tenant').flush(tenant);
    http.expectOne('/api/v1/usage').flush({ ...usage, requests: 0, cacheHits: 0 });
    http.expectOne('/api/v1/usage/breakdown').flush({ ...breakdown, rows: [] });
    await settle();

    expect(text(el)).toContain('No billable requests this month yet');
    expect(text(el)).toContain('no requests yet');
  });

  it('explains when the gateway cannot be reached and retries on request', async () => {
    const { http, el, settle } = await render(OverviewPage, { apiKey: 'k' });
    http.expectOne('/api/v1/tenant').flush('<html>Bad Gateway</html>', {
      status: 502,
      statusText: 'Bad Gateway',
    });
    http.expectOne('/api/v1/usage').flush(usage);
    http.expectOne('/api/v1/usage/breakdown').flush(breakdown);
    await settle();

    expect(text(el)).toContain('The gateway API is not reachable (HTTP 502)');
    const retry = Array.from(el.querySelectorAll('button')).find((b) =>
      b.textContent?.includes('Retry'),
    );
    retry?.click();
    await settle();
    http.expectOne('/api/v1/tenant').flush(tenant);
    http.expectOne('/api/v1/usage').flush(usage);
    http.expectOne('/api/v1/usage/breakdown').flush(breakdown);
    await settle();
    expect(text(el)).not.toContain('not reachable');
  });

  it('does not call the API without a key', async () => {
    const { http } = await render(OverviewPage);
    http.expectNone(() => true);
    expect(HttpErrorResponse).toBeDefined();
  });
});
