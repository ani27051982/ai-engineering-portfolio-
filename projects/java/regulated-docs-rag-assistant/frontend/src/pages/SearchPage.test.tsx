/**
 * Search debug screen: fused, BM25 and dense ranks side by side.
 *
 * @author Animesh Kumar Dubey
 */
import { screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';

describe('SearchPage', () => {
  it('lists each hit with its fused score and both ranker positions', async () => {
    const { user } = renderApp('/search');
    await user.click(screen.getByRole('button', { name: 'Search' }));
    const table = await screen.findByRole('table');
    const rows = within(table).getAllByRole('row');
    expect(rows).toHaveLength(6); // header + 5 hits
    const first = rows[1];
    if (!first) throw new Error('no first row');
    expect(first).toHaveTextContent('complaints-handling §3.2');
    expect(first).toHaveTextContent('#3'); // BM25 put it third
    expect(first).toHaveTextContent('#1'); // dense put it first
    expect(screen.getByText(/5 results, in-memory index/)).toBeInTheDocument();
  });
});
