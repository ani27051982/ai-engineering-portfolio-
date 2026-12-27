// Tests for the admin page: pipeline counters, tenant-filtered audit trail and
// issuing an API key.
//
// Author: Animesh Kumar Dubey

import { byTestId, render, text, typeInto } from '../../../testing/test-setup';
import { AdminPage, flattenPipeline } from './admin';

describe('flattenPipeline', () => {
  it('flattens nested counters by section and skips the profile list', () => {
    expect(
      flattenPipeline({
        profiles: ['kafka'],
        kafka: { publisher: { sent: 3, failed: 0 }, topics: ['a', 'b'] },
        store: 'memory',
      }),
    ).toEqual([
      { section: 'kafka', name: 'publisher.sent', value: '3' },
      { section: 'kafka', name: 'publisher.failed', value: '0' },
      { section: 'kafka', name: 'topics', value: 'a, b' },
      { section: 'store', name: 'store', value: 'memory' },
    ]);
  });
});

describe('AdminPage', () => {
  it('asks for the admin key and calls nothing without it', async () => {
    const { http, el } = await render(AdminPage, { apiKey: 'k' });
    http.expectNone(() => true);
    expect(text(el)).toContain('admin key');
  });

  it('shows the pipeline and audit trail, filtered by tenant', async () => {
    const { http, el, settle } = await render(AdminPage, { adminKey: 'admin-key' });
    const pipeline = http.expectOne('/api/v1/admin/pipeline');
    expect(pipeline.request.headers.get('X-Admin-Key')).toBe('admin-key');
    pipeline.flush({ profiles: ['postgres'], ledger: { written: 4 } });
    http
      .expectOne((r) => r.url === '/api/v1/admin/audit')
      .flush([
        {
          requestId: 'req-1',
          timestamp: '2026-12-16T10:00:00Z',
          method: 'POST',
          path: '/v1/chat',
          tenantId: 'alpha',
          model: 'fast',
          provider: 'echo',
          latencyMs: 4,
          cacheHit: false,
          status: 200,
          tokenEstimate: 12,
        },
      ]);
    await settle();

    expect(text(byTestId(el, 'pipeline-table'))).toContain('written');
    expect(text(el)).toContain('postgres');
    expect(text(byTestId(el, 'audit-table'))).toContain('/v1/chat');

    const filter = byTestId<HTMLInputElement>(el, 'audit-tenant');
    typeInto(filter, ' beta ');
    filter.dispatchEvent(new Event('change'));
    await settle();
    const filtered = http.expectOne((r) => r.url === '/api/v1/admin/audit');
    expect(filtered.request.params.get('tenantId')).toBe('beta');
    expect(filtered.request.params.get('limit')).toBe('50');
  });

  it('offers Retry on each view that could not be loaded', async () => {
    const { http, el, settle } = await render(AdminPage, { adminKey: 'admin-key' });
    const down = { status: 502, statusText: 'Bad Gateway' };
    http.expectOne('/api/v1/admin/pipeline').flush('', down);
    http.expectOne((r) => r.url === '/api/v1/admin/audit').flush('', down);
    await settle();

    const retries = Array.from(el.querySelectorAll('button')).filter((b) =>
      b.textContent?.includes('Retry'),
    );
    expect(retries).toHaveLength(2);
    retries.forEach((b) => b.click());
    await settle();
    http.expectOne('/api/v1/admin/pipeline').flush({ profiles: ['redis'] });
    http.expectOne((r) => r.url === '/api/v1/admin/audit').flush([]);
    await settle();
    expect(text(el)).not.toContain('Could not load');
  });

  it('issues an API key and shows it once', async () => {
    const { http, el, settle } = await render(AdminPage, { adminKey: 'admin-key' });
    http.expectOne('/api/v1/admin/pipeline').flush({});
    http.expectOne((r) => r.url === '/api/v1/admin/audit').flush([]);
    await settle();

    typeInto(byTestId<HTMLInputElement>(el, 'issue-tenant'), 'beta');
    byTestId<HTMLButtonElement>(el, 'issue').click();
    await settle();
    const req = http.expectOne('/api/v1/admin/tenants/beta/api-keys');
    expect(req.request.body).toEqual({ label: 'console' });
    req.flush({ tenantId: 'beta', keyId: 'key-9', apiKey: 'gw_synthetic_example' });
    await settle();
    expect(text(byTestId(el, 'issued-key'))).toBe('gw_synthetic_example');
  });

  it('copies the issued key to the clipboard', async () => {
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, 'clipboard', { value: { writeText }, configurable: true });
    const { http, el, settle } = await render(AdminPage, { adminKey: 'admin-key' });
    http.expectOne('/api/v1/admin/pipeline').flush({});
    http.expectOne((r) => r.url === '/api/v1/admin/audit').flush([]);
    await settle();
    typeInto(byTestId<HTMLInputElement>(el, 'issue-tenant'), 'beta');
    byTestId<HTMLButtonElement>(el, 'issue').click();
    await settle();
    http
      .expectOne('/api/v1/admin/tenants/beta/api-keys')
      .flush({ tenantId: 'beta', keyId: 'key-9', apiKey: 'gw_synthetic_example' });
    await settle();

    const copy = byTestId(el, 'issued-key').nextElementSibling as HTMLButtonElement;
    copy.click();
    await settle();
    expect(writeText).toHaveBeenCalledWith('gw_synthetic_example');
    expect(copy.textContent).toContain('Copied');
    Reflect.deleteProperty(navigator, 'clipboard');
  });

  it('needs a tenant before issuing a key and shows a refused issue', async () => {
    const { http, el, settle } = await render(AdminPage, { adminKey: 'admin-key' });
    http.expectOne('/api/v1/admin/pipeline').flush({});
    http.expectOne((r) => r.url === '/api/v1/admin/audit').flush([]);
    await settle();
    byTestId<HTMLButtonElement>(el, 'issue').click();
    await settle();
    http.expectNone((r) => r.method === 'POST');

    typeInto(byTestId<HTMLInputElement>(el, 'issue-tenant'), 'ghost');
    byTestId<HTMLButtonElement>(el, 'issue').click();
    await settle();
    http
      .expectOne('/api/v1/admin/tenants/ghost/api-keys')
      .flush(
        { error: 'unknown_tenant', message: "Tenant 'ghost' does not exist" },
        { status: 404, statusText: 'Not Found' },
      );
    await settle();
    expect(text(el)).toContain("Tenant 'ghost' does not exist");
    expect(el.querySelector('[data-testid="issued-key"]')).toBeNull();
  });
});
