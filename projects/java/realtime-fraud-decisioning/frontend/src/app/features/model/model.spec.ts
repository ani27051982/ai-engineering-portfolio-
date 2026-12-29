// Tests for the model page: model details, thresholds, rules, features, fault
// injection and retry on failure.
//
// Author: Animesh Kumar Dubey

import { MODEL, person } from '../../../testing/fixtures';
import { buttonByText, byTestId, render, text } from '../../../testing/test-setup';
import { ModelPage } from './model';

describe('ModelPage', () => {
  it('shows the model, thresholds, rules and features by weight', async () => {
    const { http, el, settle } = await render(ModelPage);
    http.expectOne('/api/v1/model').flush({ ...MODEL, faultInjectionEnabled: false });
    await settle();

    expect(text(byTestId(el, 'model-facts'))).toContain('fraud-lr-1.0.0');
    expect(text(byTestId(el, 'model-facts'))).toContain('in process memory');
    expect(text(byTestId(el, 'thresholds'))).toContain(
      'Review from 0.297 (exported with the model)',
    );
    expect(text(byTestId(el, 'thresholds'))).toMatch(/Decline from\s*0\.800/);
    expect(text(byTestId(el, 'hard-rules'))).toMatch(/KP\s*IR\s*SY/);
    expect(text(byTestId(el, 'hard-rules'))).toContain('10,000.00');
    expect(text(byTestId(el, 'fallback-rules'))).toContain('more than 5 transactions');
    const firstFeature = byTestId(el, 'features-table').querySelector('tbody tr');
    expect(text(firstFeature as HTMLElement)).toContain('txn_count_1h');
    expect(el.querySelector('[data-testid="fault-panel"]')).toBeNull();
    http.expectNone('/api/v1/admin/fault-injection');
  });

  it('notes a configured review threshold that differs from the exported one', async () => {
    const { http, el, settle } = await render(ModelPage);
    http.expectOne('/api/v1/model').flush({
      ...MODEL,
      faultInjectionEnabled: false,
      stores: ['kafka', 'postgres', 'redis'],
      thresholds: { review: 0.35, decline: 0.8, exportedReview: 0.297 },
    });
    await settle();
    expect(text(byTestId(el, 'thresholds'))).toContain('(configured; the model exported 0.297)');
    expect(
      Array.from(byTestId(el, 'model-facts').querySelectorAll('.pill')).map((p) =>
        p.textContent?.trim(),
      ),
    ).toEqual(['kafka', 'postgres', 'redis']);
  });

  it('switches model fault injection when the demo profile enables it', async () => {
    const { http, el, settle } = await render(ModelPage);
    http.expectOne('/api/v1/model').flush(MODEL);
    await settle();
    http.expectOne('/api/v1/admin/fault-injection').flush({ mode: 'NONE' });
    await settle();
    expect(text(byTestId(el, 'fault-mode'))).toBe('Current mode: NONE');

    buttonByText(el, 'Model error').click();
    await settle();
    const put = http.expectOne('/api/v1/admin/fault-injection');
    expect(put.request.method).toBe('PUT');
    expect(put.request.body).toEqual({ mode: 'ERROR' });
    put.flush({ mode: 'ERROR' });
    await settle();
    http.expectOne('/api/v1/admin/fault-injection').flush({ mode: 'ERROR' });
    await settle();
    expect(text(byTestId(el, 'fault-mode'))).toBe('Current mode: ERROR');
  });

  it('offers a retry when the service is down', async () => {
    const { http, el, settle } = await render(ModelPage);
    http.expectOne('/api/v1/model').flush('', { status: 504, statusText: 'Gateway Timeout' });
    await settle();
    expect(text(el)).toContain('not reachable (HTTP 504)');
    buttonByText(el, 'Retry').click();
    await settle();
    http.expectOne('/api/v1/model').flush(MODEL);
  });

  it('offers the fault switch to an admin only', async () => {
    const { http, el, settle } = await render(ModelPage, person('viewer', 'analyst'));
    http.expectOne('/api/v1/model').flush(MODEL);
    await settle();
    expect(el.querySelector('[data-testid="fault-panel"]')).toBeNull();
    http.expectNone('/api/v1/admin/fault-injection');
  });
});
