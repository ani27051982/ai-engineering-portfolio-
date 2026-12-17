// Tests for the issue agent page: decision cards, outcome filter and the
// provider labels.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { acceptedDecision, escalatedDecision } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { AgentPage } from './AgentPage';

describe('AgentPage', () => {
  it('shows each case with the proposal, the action taken, the outcome and the guardrail reasons', async () => {
    mockApi({ 'GET /api/agent/decisions': { decisions: [escalatedDecision, acceptedDecision] } });
    renderPage(<AgentPage />, { path: '/agent', route: '/agent' });
    const escalated = await screen.findByRole('article', { name: 'Decision ord-0000000d-issue-1' });
    expect(within(escalated).getByText('low_confidence')).toBeInTheDocument();
    expect(
      within(escalated).getByText('The confidence is below the threshold'),
    ).toBeInTheDocument();
    expect(within(escalated).getByText('human review')).toBeInTheDocument();
    const accepted = screen.getByRole('article', { name: 'Decision ord-0000000c-issue-1' });
    expect(within(accepted).getByText('accepted by guardrails')).toBeInTheDocument();
    expect(within(accepted).getByText('refund $49.00')).toBeInTheDocument();
    expect(within(accepted).getByRole('link', { name: 'ord-0000000c' })).toHaveAttribute(
      'href',
      '/orders/ord-0000000c',
    );
    expect(screen.getAllByText('stand-in, not a model')).toHaveLength(2);
    expect(screen.getByText('Proposal overruled').nextSibling).toHaveTextContent('1');
  });

  it('filters by outcome through the API', async () => {
    const { calls } = mockApi({ 'GET /api/agent/decisions': { decisions: [escalatedDecision] } });
    renderPage(<AgentPage />, { path: '/agent', route: '/agent' });
    await screen.findByRole('article');
    await userEvent.click(screen.getByRole('tab', { name: 'Escalated by guardrails' }));
    await screen.findByRole('tab', { name: 'Escalated by guardrails', selected: true });
    expect(calls.map((c) => c.path)).toContain('/api/agent/decisions?outcome=escalated&limit=100');
  });

  it('labels a real provider instead of the stand-in', async () => {
    const real = {
      ...acceptedDecision,
      decision: { ...acceptedDecision.decision, provider: 'anthropic' },
    };
    mockApi({ 'GET /api/agent/decisions': { decisions: [real] } });
    renderPage(<AgentPage />, { path: '/agent', route: '/agent' });
    expect(await screen.findByText('anthropic')).toBeInTheDocument();
    expect(screen.queryByText('stand-in, not a model')).not.toBeInTheDocument();
  });
});
