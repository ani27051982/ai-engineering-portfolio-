// Tests for the retrieval page: sending query options and showing ranked chunks
// with timings.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { searchResponse } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('SearchPage', () => {
  it('sends the query options and shows ranked chunks with timings', async () => {
    let body: unknown;
    server.use(
      http.post('/api/v1/search', async ({ request }) => {
        body = await request.json();
        return HttpResponse.json(searchResponse);
      }),
    );
    const { user } = renderApp('/search');
    await user.type(screen.getByLabelText('Query'), 'desk booking');
    await user.selectOptions(screen.getByLabelText('Mode'), 'vector');
    await user.selectOptions(screen.getByLabelText('Category filter'), 'policy');
    await user.click(screen.getByLabelText('Diversify with MMR'));
    await user.click(screen.getByRole('button', { name: 'Search' }));

    expect(await screen.findByText('Business travel')).toBeInTheDocument();
    expect(body).toEqual({
      query: 'desk booking',
      k: 8,
      mode: 'vector',
      mmr: true,
      filter: { metadata: { category: 'policy' } },
    });
    expect(screen.getByText('vector #1 (0.235)')).toBeInTheDocument();
    expect(screen.getByText('· keyword 2.70 ms')).toBeInTheDocument();
  });
});
