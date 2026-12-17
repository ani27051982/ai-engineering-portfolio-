// Tests that the approvals page lists incidents awaiting a decision with their
// pending action and risk.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';

describe('ApprovalsPage', () => {
  it('lists incidents waiting for a decision with the pending action and its risk', async () => {
    renderApp('/approvals');
    expect(await screen.findByText('failover_dependency on payments')).toBeInTheDocument();
    expect(screen.getByText('risk high')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Review' })).toHaveAttribute(
      'href',
      '/incident/inc-d10505fc2e86',
    );
  });
});
