// Tests for the policies page: policies, tenants, topics, upstreams and policy
// file reloads.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { policySet } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('PoliciesPage', () => {
  it('shows each policy, the tenants, topics and upstreams', async () => {
    renderApp('/policies');
    const strict = (await screen.findByRole('heading', { name: 'strict' })).closest(
      'section',
    ) as HTMLElement;
    expect(within(strict).getByText('anthropic -> openai -> standin')).toBeInTheDocument();
    expect(within(strict).getAllByText('ssn: block')).toHaveLength(1);
    expect(within(strict).getByText(/injection >= 0.35 block/)).toBeInTheDocument();
    const triage = screen
      .getByRole('heading', { name: 'structured-triage' })
      .closest('section') as HTMLElement;
    expect(within(triage).getByText('JSON schema enforced, one repair call')).toBeInTheDocument();
    expect(
      screen.getByText('Batch analytics on regulated data (development tenant).'),
    ).toBeInTheDocument();
    expect(screen.getByText('investment_advice')).toBeInTheDocument();
    expect(screen.getAllByText('in process')).toHaveLength(1);
  });

  it('reloads the policy file on request', async () => {
    const { user } = renderApp('/policies');
    await user.click(await screen.findByRole('button', { name: 'Reload from file' }));
    expect(await screen.findByRole('status')).toHaveTextContent(
      `Unchanged (version ${policySet.version}).`,
    );
  });

  it('shows a rejected reload and the last error', async () => {
    server.use(
      http.post('/api/admin/policies/reload', () =>
        HttpResponse.json(
          { error: 'reload failed, previous version kept: policies[0]: unknown upstream' },
          { status: 422 },
        ),
      ),
      http.get('/api/admin/policies', () =>
        HttpResponse.json({ ...policySet, last_error: 'unknown upstream' }),
      ),
    );
    const { user } = renderApp('/policies');
    expect(await screen.findByText(/The last reload failed/)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Reload from file' }));
    expect(await screen.findByText(/previous version kept/)).toBeInTheDocument();
  });
});
