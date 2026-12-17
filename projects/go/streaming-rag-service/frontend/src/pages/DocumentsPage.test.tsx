// Tests for the documents page: listing, filtering, file upload, Kafka
// queueing, errors and deletion.
//
// Author: Animesh Kumar Dubey

import { screen, waitFor, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it, vi } from 'vitest';

import type { DocumentInput } from '../api/types';
import { documents } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('DocumentsPage', () => {
  it('lists documents with their status and filters them', async () => {
    const { user } = renderApp('/documents');
    const table = await screen.findByRole('table');
    expect(within(table).getByText('Public API versioning')).toBeInTheDocument();
    expect(within(table).getByText('queued')).toBeInTheDocument();
    await user.type(screen.getByLabelText('Filter documents'), 'policy');
    expect(within(table).queryByText('Public API versioning')).not.toBeInTheDocument();
    expect(within(table).getByText('Business travel')).toBeInTheDocument();
  });

  it('reads a file, fills the form and reports the outcome', async () => {
    let sent: DocumentInput | undefined;
    server.use(
      http.post('/api/v1/documents', async ({ request }) => {
        sent = (await request.json()) as DocumentInput;
        return HttpResponse.json(
          {
            document: {
              ...documents[0],
              id: sent.id,
              title: sent.title,
              status: 'indexed',
              chunk_count: 2,
            },
            outcome: 'created',
            queued: false,
            indexed: {
              Revision: 36,
              Chunks: 2,
              Embedder: 'hashing-stand-in-384',
              AlreadyIndexed: false,
            },
          },
          { status: 201 },
        );
      }),
    );
    const { user } = renderApp('/documents');
    const file = new File(
      ['# On-call handbook\n\nPage the secondary after 15 minutes.'],
      'On-call Handbook.md',
      {
        type: 'text/markdown',
      },
    );
    await user.upload(screen.getByLabelText('Markdown or text file'), file);
    await waitFor(() =>
      expect(screen.getByLabelText('Document id')).toHaveValue('on-call-handbook'),
    );
    expect(screen.getByLabelText('Title')).toHaveValue('On-call handbook');
    await user.type(screen.getByLabelText('Category'), 'engineering');
    await user.click(screen.getByRole('button', { name: 'Submit' }));

    expect(
      await screen.findByText(/Created and indexed: 2 chunks, corpus revision 36/),
    ).toBeInTheDocument();
    expect(sent).toMatchObject({
      id: 'on-call-handbook',
      source: 'web-ui',
      metadata: { category: 'engineering' },
    });
  });

  it('reports a queued document with its Kafka offset', async () => {
    server.use(
      http.post('/api/v1/documents', () =>
        HttpResponse.json(
          {
            document: { ...documents[1] },
            outcome: 'created',
            queued: true,
            event: { topic: 'rag.document.submitted', partition: 1, offset: 42 },
          },
          { status: 202 },
        ),
      ),
    );
    const { user } = renderApp('/documents');
    await user.type(screen.getByLabelText('Document id'), 'pol-travel');
    await user.type(screen.getByLabelText('Title'), 'Business travel');
    await user.type(screen.getByLabelText('Content'), 'Book economy class.');
    await user.click(screen.getByRole('button', { name: 'Submit' }));
    expect(
      await screen.findByText(/rag\.document\.submitted, partition 1, offset 42/),
    ).toBeInTheDocument();
  });

  it('shows validation errors from the API', async () => {
    server.use(
      http.post('/api/v1/documents', () =>
        HttpResponse.json({ error: 'title is required' }, { status: 400 }),
      ),
    );
    const { user } = renderApp('/documents');
    await user.type(screen.getByLabelText('Document id'), 'x');
    await user.type(screen.getByLabelText('Title'), 't');
    await user.type(screen.getByLabelText('Content'), 'c');
    await user.click(screen.getByRole('button', { name: 'Submit' }));
    expect(await screen.findByText('title is required')).toBeInTheDocument();
  });

  it('deletes a document after confirmation', async () => {
    let deleted = '';
    server.use(
      http.delete('/api/v1/documents/:id', ({ params }) => {
        deleted = String(params.id);
        return HttpResponse.json({ deleted, revision: 36 });
      }),
    );
    vi.spyOn(window, 'confirm').mockReturnValue(true);
    const { user } = renderApp('/documents');
    await user.click(await screen.findByRole('button', { name: 'Delete eng-api-versioning' }));
    await waitFor(() => expect(deleted).toBe('eng-api-versioning'));
  });

  it('shows the empty state', async () => {
    server.use(http.get('/api/v1/documents', () => HttpResponse.json({ documents: null })));
    renderApp('/documents');
    expect(await screen.findByText('No documents yet')).toBeInTheDocument();
  });
});
