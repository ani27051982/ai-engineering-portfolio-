// Tests for the search page: text and vector queries with filters, hits,
// timings and invalid input.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { emptySearch, searchResponse } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('SearchPage', () => {
  it('runs a text query with k, ef and a filter, and shows hits with scores and timings', async () => {
    let body: unknown;
    server.use(
      http.post('/api/v1/collections/larkspur/search', async ({ request }) => {
        body = await request.json();
        return HttpResponse.json(searchResponse);
      }),
    );
    const { user } = renderApp('/search?collection=larkspur');
    await screen.findByRole('option', { name: /larkspur/ });
    await user.type(screen.getByLabelText('Query text'), 'how do volume snapshots work');
    await user.clear(screen.getByLabelText('k'));
    await user.type(screen.getByLabelText('k'), '3');
    await user.type(screen.getByLabelText('ef'), '128');
    await user.type(screen.getByLabelText('Filter 1 key'), 'topic');
    await user.type(screen.getByLabelText('Filter 1 value'), 'volume-snapshots');
    await user.click(screen.getByRole('button', { name: 'Search' }));

    const stats = await screen.findByRole('region', { name: 'Search statistics' });
    expect(within(stats).getByText('strategy hnsw')).toBeInTheDocument();
    expect(within(stats).getByText('93 distance computations')).toBeInTheDocument();
    expect(within(stats).getByText('index 67 µs')).toBeInTheDocument();
    expect(within(stats).getByText('cache miss')).toBeInTheDocument();
    expect(screen.getByText('score 0.4622')).toBeInTheDocument();
    expect(screen.getByText('distance 0.5378')).toBeInTheDocument();
    expect(screen.getAllByText('topic: volume-snapshots')).toHaveLength(2);
    expect(body).toEqual({
      k: 3,
      include_text: true,
      text: 'how do volume snapshots work',
      ef: 128,
      filter: { eq: { key: 'topic', value: 'volume-snapshots' } },
    });
  });

  it('sends a raw vector and a JSON filter for a vector collection', async () => {
    let body: unknown;
    server.use(
      http.post('/api/v1/collections/vecs/search', async ({ request }) => {
        body = await request.json();
        return HttpResponse.json({ ...emptySearch, collection: 'vecs' });
      }),
    );
    const { user } = renderApp('/search?collection=vecs');
    expect(await screen.findByLabelText('Query vector')).toBeInTheDocument();
    expect(screen.getByLabelText('Text')).toBeDisabled();
    await user.type(screen.getByLabelText('Query vector'), '0.1 0.2 0.3');
    await user.click(screen.getByLabelText('JSON'));
    await user.type(screen.getByLabelText('Filter JSON'), '{{"exists": {{"key": "kind"}}');
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(await screen.findByText('No hits')).toBeInTheDocument();
    expect(screen.getByText('strategy brute_force')).toBeInTheDocument();
    expect(body).toEqual({
      k: 5,
      include_text: true,
      vector: [0.1, 0.2, 0.3],
      filter: { exists: { key: 'kind' } },
    });
  });

  it('drops the results when another collection is chosen', async () => {
    const { user } = renderApp('/search?collection=larkspur');
    await screen.findByRole('option', { name: /larkspur/ });
    await user.type(screen.getByLabelText('Query text'), 'snapshots');
    await user.click(screen.getByRole('button', { name: 'Search' }));
    await screen.findByRole('region', { name: 'Search statistics' });
    await user.selectOptions(screen.getByLabelText('Collection'), 'vecs');
    expect(await screen.findByLabelText('Query vector')).toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Search statistics' })).not.toBeInTheDocument();
    expect(screen.queryByText('score 0.4622')).not.toBeInTheDocument();
  });

  it('shows invalid input without calling the API', async () => {
    const { user } = renderApp('/search?collection=vecs');
    await user.type(await screen.findByLabelText('Query vector'), '0.1, abc');
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(screen.getByRole('alert')).toHaveTextContent('the vector must contain numbers only');
  });
});
