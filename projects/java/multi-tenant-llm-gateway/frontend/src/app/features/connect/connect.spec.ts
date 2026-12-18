// Tests for the connect page: checking keys against the gateway before keeping
// them.
//
// Author: Animesh Kumar Dubey

import { TestBed } from '@angular/core/testing';
import { Router } from '@angular/router';
import { CredentialsStore } from '../../core/credentials.store';
import { byTestId, render, text, typeInto } from '../../../testing/test-setup';
import { ConnectPage } from './connect';

describe('ConnectPage', () => {
  it('checks the key against the gateway before keeping it, then opens the overview', async () => {
    const { http, el, settle, fixture } = await render(ConnectPage);
    const navigate = vi.spyOn(TestBed.inject(Router), 'navigateByUrl').mockResolvedValue(true);
    fixture.componentRef.setInput('next', '/usage');

    typeInto(byTestId<HTMLInputElement>(el, 'api-key-input'), ' alpha-key ');
    byTestId<HTMLButtonElement>(el, 'api-key-submit').click();
    await settle();

    const req = http.expectOne('/api/v1/tenant');
    expect(req.request.headers.get('X-Api-Key')).toBe('alpha-key');
    expect(TestBed.inject(CredentialsStore).hasApiKey()).toBe(false);
    req.flush({
      tenantId: 'alpha',
      allowedModels: [],
      allowedTools: [],
      requestsPerMinute: 1,
      monthlyTokenBudget: 1,
    });
    await settle();

    expect(TestBed.inject(CredentialsStore).apiKey()).toBe('alpha-key');
    expect(sessionStorage.getItem('gateway-console.apiKey')).toBe('alpha-key');
    expect(navigate).toHaveBeenCalledWith('/usage');
  });

  it('does not keep a key the gateway rejects and shows its error', async () => {
    const { http, el, settle } = await render(ConnectPage);
    typeInto(byTestId<HTMLInputElement>(el, 'api-key-input'), 'wrong');
    byTestId<HTMLButtonElement>(el, 'api-key-submit').click();
    await settle();
    http
      .expectOne('/api/v1/tenant')
      .flush(
        { status: 401, error: 'invalid_api_key', message: 'Missing or invalid API key' },
        { status: 401, statusText: 'Unauthorized' },
      );
    await settle();

    expect(text(el)).toContain('Missing or invalid API key');
    expect(TestBed.inject(CredentialsStore).hasApiKey()).toBe(false);
  });

  it('asks for a key instead of calling the gateway with an empty one', async () => {
    const { http, el, settle } = await render(ConnectPage);
    byTestId<HTMLButtonElement>(el, 'api-key-submit').click();
    await settle();
    http.expectNone('/api/v1/tenant');
    expect(text(el)).toContain('Enter an API key');
  });

  it('checks the admin key on an admin endpoint and can forget it', async () => {
    const { http, el, settle } = await render(ConnectPage);
    typeInto(byTestId<HTMLInputElement>(el, 'admin-key-input'), 'admin-key');
    (byTestId<HTMLInputElement>(el, 'admin-key-input').form as HTMLFormElement).dispatchEvent(
      new Event('submit'),
    );
    await settle();
    const req = http.expectOne('/api/v1/admin/pipeline');
    expect(req.request.headers.get('X-Admin-Key')).toBe('admin-key');
    req.flush({ store: 'memory' });
    await settle();

    expect(text(el)).toContain('An admin key is set.');
    const forget = Array.from(el.querySelectorAll('button')).find((b) =>
      b.textContent?.includes('Forget admin key'),
    );
    forget?.click();
    await settle();
    expect(TestBed.inject(CredentialsStore).hasAdminKey()).toBe(false);
  });

  it('asks for an admin key before calling and shows why the gateway refused one', async () => {
    const { http, el, settle } = await render(ConnectPage);
    const form = byTestId<HTMLInputElement>(el, 'admin-key-input').form as HTMLFormElement;
    form.dispatchEvent(new Event('submit'));
    await settle();
    http.expectNone('/api/v1/admin/pipeline');

    typeInto(byTestId<HTMLInputElement>(el, 'admin-key-input'), 'wrong');
    form.dispatchEvent(new Event('submit'));
    await settle();
    http
      .expectOne('/api/v1/admin/pipeline')
      .flush(
        { error: 'invalid_admin_key', message: 'Admin key not recognised' },
        { status: 401, statusText: 'Unauthorized' },
      );
    await settle();
    expect(text(el)).toContain('The gateway did not accept this admin key');
    expect(text(el)).toContain('HTTP 401 · invalid_admin_key');
    expect(TestBed.inject(CredentialsStore).hasAdminKey()).toBe(false);
  });
});
