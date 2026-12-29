/**
 * Search debug screen: fused, BM25 and dense ranks side by side, the request built from the
 * form, a ranker that did not return a hit, and the error line.
 *
 * @author Animesh Kumar Dubey
 */
import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { searchResponse } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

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
    expect(screen.getByText(/hashing-stand-in-384 \(offline stand-in\)/)).toBeInTheDocument();
  });

  it('sends the query, ranker, k and as-of date from the form', async () => {
    let sent: unknown;
    server.use(
      http.post('/api/v1/search', async ({ request }) => {
        sent = await request.json();
        const [hit] = searchResponse.hits;
        if (!hit) throw new Error('no hit in the fixture');
        return HttpResponse.json({
          ...searchResponse,
          mode: 'bm25',
          k: 3,
          embedder_stand_in: false,
          hits: [{ ...hit, dense: null }],
        });
      }),
    );
    const { user } = renderApp('/search');
    const query = screen.getByLabelText('Query');
    await user.clear(query);
    await user.type(query, '  record retention  ');
    await user.selectOptions(screen.getByLabelText('Order by'), 'bm25');
    const k = screen.getByLabelText('k');
    await user.clear(k);
    await user.type(k, '3');
    await user.type(screen.getByLabelText('As of'), '2025-01-31');
    await user.click(screen.getByRole('button', { name: 'Search' }));

    const table = await screen.findByRole('table');
    expect(sent).toEqual({ query: 'record retention', mode: 'bm25', k: 3, as_of: '2025-01-31' });
    const row = within(table).getAllByRole('row')[1];
    if (!row) throw new Error('no hit row');
    // Not the fused order, so no RRF score; and the dense ranker did not run at all.
    expect(within(row).getAllByRole('cell')[2]).toHaveTextContent('-');
    expect(row).toHaveTextContent('not run');
    expect(row).not.toHaveTextContent('not in top 50');
    expect(screen.queryByText(/offline stand-in/)).not.toBeInTheDocument();
  });

  it('tells a ranker that failed from one that did not find the section', async () => {
    const [hit] = searchResponse.hits;
    if (!hit) throw new Error('no hit in the fixture');
    let note: string | null = null;
    server.use(
      http.post('/api/v1/search', () =>
        HttpResponse.json({
          ...searchResponse,
          ranking_note: note,
          hits: [{ ...hit, dense: null }],
        }),
      ),
    );
    const { user } = renderApp('/search');
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(await screen.findByText('not in top 50')).toBeInTheDocument();
    note = 'the embedding service failed, so the sections are ranked by keywords only';
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(await screen.findByText(/ranked by keywords only/)).toBeInTheDocument();
    expect(screen.getByText('not run')).toBeInTheDocument();
  });

  it('does not search for a blank query', async () => {
    let calls = 0;
    server.use(
      http.post('/api/v1/search', () => {
        calls += 1;
        return HttpResponse.json(searchResponse);
      }),
    );
    const { user } = renderApp('/search');
    await user.clear(screen.getByLabelText('Query'));
    await user.type(screen.getByLabelText('Query'), '   ');
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(calls).toBe(0);
    expect(screen.queryByRole('table')).not.toBeInTheDocument();
  });

  it('shows the service error', async () => {
    server.use(
      http.post('/api/v1/search', () =>
        HttpResponse.json(
          { error: 'invalid_request', message: 'k must be less than or equal to 50' },
          { status: 400 },
        ),
      ),
    );
    const { user } = renderApp('/search');
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'k must be less than or equal to 50',
    );
  });

  it('shows the 404 page with a way back for unknown paths', async () => {
    const { user } = renderApp('/nowhere');
    expect(screen.getByText(/No such page/)).toBeInTheDocument();
    await user.click(screen.getByRole('link', { name: 'Back to Ask' }));
    expect(await screen.findByLabelText('Question')).toBeInTheDocument();
  });
});
