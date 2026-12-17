// Tests for the entity page: ticket details with suggestions, similar tickets
// and history, and a missing entity.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';

describe('EntityPage', () => {
  it('shows the ticket with its enrichment, suggestions, similar tickets and history', async () => {
    renderApp('/entities/TCK-000009');
    expect(
      await screen.findByRole('heading', { name: 'Charged twice for our renewal' }),
    ).toBeInTheDocument();
    expect(screen.getByText('stand-in enrichment')).toBeInTheDocument();
    expect(screen.getByText('email: 1')).toBeInTheDocument();

    // the suggested answer links its [1] marker and the citation to the article
    const citations = await screen.findByRole('list', { name: 'Citations' });
    expect(
      within(citations).getByRole('link', { name: 'Why was my card charged twice?' }),
    ).toHaveAttribute('href', '/entities/KB-0101');
    expect(screen.getByRole('link', { name: '[1]' })).toHaveAttribute('href', '/entities/KB-0101');
    expect(screen.getByText('stand-in answer')).toBeInTheDocument();

    expect(
      await screen.findByRole('link', { name: 'We were billed two times this month' }),
    ).toHaveAttribute('href', '/entities/TCK-000213');

    const rows = await screen.findAllByRole('row');
    // header plus four versions
    expect(rows).toHaveLength(5);
    expect(screen.getByText('create')).toBeInTheDocument();
    expect(screen.getByText('1,809 ms')).toBeInTheDocument();
  });

  it('says when the entity is not in the index', async () => {
    renderApp('/entities/TCK-424242');
    expect(
      await screen.findByText('TCK-424242 is not in the index for this tenant.'),
    ).toBeInTheDocument();
  });
});
