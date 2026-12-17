// Tests for the collection page: index stats, upserts, vector dimension checks,
// compaction and deletion.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it, vi } from 'vitest';

import { larkspur } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('CollectionDetailPage', () => {
  it('shows index statistics and parameters', async () => {
    renderApp('/collections/larkspur');
    expect(await screen.findByRole('heading', { name: 'larkspur' })).toBeInTheDocument();
    expect(screen.getByText('94')).toBeInTheDocument();
    expect(screen.getByText('0.0% of graph nodes')).toBeInTheDocument();
    expect(screen.getByText('Embedder').nextElementSibling).toHaveTextContent(
      'hashing-stand-in-384',
    );
    expect(screen.getByText('ef_construction').nextElementSibling).toHaveTextContent('200');
  });

  it('upserts a text document with metadata', async () => {
    let body: unknown;
    server.use(
      http.post('/api/v1/collections/larkspur/documents', async ({ request }) => {
        body = await request.json();
        return HttpResponse.json({
          collection: 'larkspur',
          version: 2,
          upserted: ['dns'],
          unchanged: [],
          deleted: [],
          chunks: 2,
        });
      }),
    );
    const { user } = renderApp('/collections/larkspur');
    await user.type(await screen.findByLabelText('Id'), 'dns');
    await user.type(screen.getByLabelText('Text'), 'Records propagate in 60 seconds.');
    await user.type(screen.getByLabelText(/Metadata/), '{{"topic": "dns"}');
    await user.click(screen.getByRole('button', { name: 'Upsert document' }));
    expect(await screen.findByText(/Version 2: 1 upserted/)).toHaveTextContent('2 chunks indexed');
    expect(body).toEqual({
      documents: [
        { id: 'dns', text: 'Records propagate in 60 seconds.', metadata: { topic: 'dns' } },
      ],
    });
  });

  it('checks a vector against the collection dimension before sending it', async () => {
    const { user } = renderApp('/collections/vecs');
    await user.type(await screen.findByLabelText('Id'), 'v2');
    await user.type(screen.getByLabelText(/Vector \(3 numbers\)/), '1, 2');
    await user.click(screen.getByRole('button', { name: 'Upsert vector' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'the vector has 2 numbers; this collection takes 3',
    );
  });

  it('compacts, and deletes the collection after confirmation', async () => {
    let deleted = false;
    server.use(
      http.post('/api/v1/collections/larkspur/compact', () =>
        HttpResponse.json({ collection: 'larkspur', removed_tombstones: 4 }),
      ),
      http.delete('/api/v1/collections/larkspur', () => {
        deleted = true;
        return new HttpResponse(null, { status: 204 });
      }),
    );
    const confirm = vi.spyOn(window, 'confirm').mockReturnValue(true);
    const { user } = renderApp('/collections/larkspur');
    await user.click(await screen.findByRole('button', { name: 'Compact' }));
    expect(await screen.findByText('Compaction removed 4 tombstones.')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Delete' }));
    expect(confirm).toHaveBeenCalledWith(
      `Delete the collection ${larkspur.name} and all its vectors?`,
    );
    expect(await screen.findByRole('heading', { name: 'Collections' })).toBeInTheDocument();
    expect(deleted).toBe(true);
    confirm.mockRestore();
  });

  it('shows a not found error for an unknown collection', async () => {
    renderApp('/collections/missing');
    expect(await screen.findByRole('alert')).toHaveTextContent('collection missing not found');
  });
});
