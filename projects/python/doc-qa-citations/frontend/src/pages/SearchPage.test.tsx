// Tests for the search page: ranked passages with scores for the chosen mode,
// and search errors.
//
// Author: Animesh Kumar Dubey

import { screen, waitFor } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('Search page', () => {
  it('searches with the chosen mode and shows ranked passages with scores', async () => {
    let sent: unknown;
    server.use(
      http.post('/api/search', async ({ request }) => {
        sent = await request.json();
        const { searchResponse } = await import('../test/fixtures');
        return HttpResponse.json(searchResponse);
      }),
    );
    const { user } = renderApp('/search');
    await screen.findByRole('option', { name: /^bm25/ });
    await user.selectOptions(screen.getByLabelText('Mode'), 'bm25');
    await user.type(screen.getByLabelText('Query'), 'annual leave');
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(
      await screen.findByText(/2 passage\(s\) for "annual leave" \(bm25\)/),
    ).toBeInTheDocument();
    expect(screen.getAllByText('bm25 #1')).toHaveLength(1);
    expect(screen.getAllByText('Employee Handbook')).toHaveLength(2);
    await waitFor(() => expect(sent).toEqual({ query: 'annual leave', mode: 'bm25', k: 5 }));
  });

  it('shows a search error', async () => {
    server.use(
      http.post('/api/search', () => HttpResponse.json({ detail: 'boom' }, { status: 500 })),
    );
    const { user } = renderApp('/search');
    await user.type(screen.getByLabelText('Query'), 'x');
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('boom');
  });
});
