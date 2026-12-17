// Tests for the search page: query and filters sent, hit list, empty results
// and API error messages.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import type { SearchRequest } from '../api/types';
import { searchResponse } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('SearchPage', () => {
  it('sends the query with its filters and lists the hits', async () => {
    let sent: SearchRequest | undefined;
    server.use(
      http.post('/api/v1/search', async ({ request }) => {
        sent = (await request.json()) as SearchRequest;
        return HttpResponse.json(searchResponse);
      }),
    );
    const { user } = renderApp('/search');
    await user.type(screen.getByLabelText('Query'), 'charged twice for the same invoice');
    await user.selectOptions(screen.getByLabelText('Kind'), 'ticket');
    await user.selectOptions(screen.getByLabelText('Category'), 'billing');
    await user.selectOptions(screen.getByLabelText('Sentiment'), 'neutral');
    await user.type(screen.getByLabelText('Updated from'), '2026-11-01');
    await user.click(screen.getByRole('button', { name: 'Search' }));

    expect(await screen.findByText('3 results')).toBeInTheDocument();
    expect(sent).toEqual({
      query: 'charged twice for the same invoice',
      filter: {
        kinds: ['ticket'],
        category: 'billing',
        sentiment: 'neutral',
        from: '2026-11-01T00:00:00Z',
      },
      k: 10,
    });
    const links = screen.getAllByRole('link', { name: 'Duplicate charge on my card' });
    expect(links.map((l) => l.getAttribute('href'))).toEqual([
      '/entities/TCK-000228',
      '/entities/TCK-000278',
    ]);
    expect(screen.getByText('score 0.470')).toBeInTheDocument();
  });

  it('shows an empty state for no hits', async () => {
    server.use(
      http.post('/api/v1/search', () => HttpResponse.json({ ...searchResponse, hits: [] })),
    );
    const { user } = renderApp('/search');
    await user.type(screen.getByLabelText('Query'), 'nothing like this');
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(await screen.findByText('No results.')).toBeInTheDocument();
  });

  it('shows the API error message', async () => {
    server.use(
      http.post('/api/v1/search', () =>
        HttpResponse.json(
          { error: 'invalid_request', message: 'filter.from must be before filter.to' },
          { status: 400 },
        ),
      ),
    );
    const { user } = renderApp('/search');
    await user.type(screen.getByLabelText('Query'), 'x');
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'filter.from must be before filter.to',
    );
  });
});
