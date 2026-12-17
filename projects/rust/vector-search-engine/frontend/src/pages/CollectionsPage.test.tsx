// Tests for the collections page: listing, creating a vector collection and a
// taken name error.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { larkspur, vecs } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('CollectionsPage', () => {
  it('lists collections with their kind, metric and size', async () => {
    renderApp('/collections');
    const table = await screen.findByRole('table');
    expect(within(table).getByRole('link', { name: 'larkspur' })).toHaveAttribute(
      'href',
      '/collections/larkspur',
    );
    expect(within(table).getByText('text, 384-d')).toBeInTheDocument();
    expect(within(table).getByText('3-d vectors')).toBeInTheDocument();
    expect(within(table).getByText('186.4 KiB')).toBeInTheDocument();
  });

  it('creates a raw-vector collection with custom HNSW parameters and opens it', async () => {
    let body: unknown;
    server.use(
      http.post('/api/v1/collections', async ({ request }) => {
        body = await request.json();
        return HttpResponse.json(
          { ...vecs, name: 'embeddings', dimension: 8, hnsw: { ...vecs.hnsw, m: 32 } },
          { status: 201 },
        );
      }),
      http.get('/api/v1/collections/embeddings', () =>
        HttpResponse.json({
          ...vecs,
          name: 'embeddings',
          dimension: 8,
          hnsw: { ...vecs.hnsw, m: 32 },
        }),
      ),
    );
    const { user } = renderApp('/collections');
    const form = screen.getByRole('form', { name: 'Create collection' });
    await user.type(within(form).getByLabelText('Name'), 'embeddings');
    await user.click(within(form).getByLabelText('Raw vectors'));
    await user.type(within(form).getByLabelText('Dimension'), '8');
    await user.selectOptions(within(form).getByLabelText('Metric'), 'dot');
    await user.click(within(form).getByText(/HNSW parameters/));
    await user.type(within(form).getByLabelText('M'), '32');
    await user.click(within(form).getByRole('button', { name: 'Create collection' }));

    expect(await screen.findByRole('heading', { name: 'embeddings' })).toBeInTheDocument();
    expect(body).toEqual({ name: 'embeddings', metric: 'dot', dimension: 8, m: 32 });
  });

  it('shows the server message when a name is taken', async () => {
    server.use(
      http.post('/api/v1/collections', () =>
        HttpResponse.json(
          { error: { code: 'conflict', message: 'collection "larkspur" already exists' } },
          { status: 409 },
        ),
      ),
    );
    const { user } = renderApp('/collections');
    await user.type(screen.getByLabelText('Name'), larkspur.name);
    await user.click(screen.getByRole('button', { name: 'Create collection' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'collection "larkspur" already exists',
    );
  });
});
