// Tests for the documents page: listing, API key, sync and Kafka uploads,
// failures and empty store.
//
// Author: Animesh Kumar Dubey

import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { failedJob, ingestedAfterQueue, queuedJob, uploadedAgain } from '../test/fixtures';
import { renderApp } from '../test/render';
import { KEY, server } from '../test/server';

function markdownFile(name = 'calibration-lab-rules.md') {
  return new File(['# Calibration Laboratory Rules'], name, { type: 'text/markdown' });
}

describe('Documents page', () => {
  it('lists documents with pages, chunks and status', async () => {
    renderApp('/documents');
    const table = await screen.findByRole('table');
    const rows = within(table).getAllByRole('row');
    expect(rows).toHaveLength(6);
    expect(within(table).getByText('Employee Handbook')).toBeInTheDocument();
    expect(within(table).getAllByText('ingested')).toHaveLength(5);
  });

  it('shows queued and failed uploads that are not ingested yet', async () => {
    server.use(
      http.get('/api/documents', () => HttpResponse.json({ documents: [queuedJob, failedJob] })),
    );
    renderApp('/documents');
    expect(await screen.findByText('queued')).toBeInTheDocument();
    expect(screen.getByText('failed')).toBeInTheDocument();
    expect(screen.getByText(/cannot read PDF/)).toBeInTheDocument();
  });

  it('needs the API key before uploading and keeps it in session storage', async () => {
    const { user } = renderApp('/documents');
    const upload = screen.getByRole('button', { name: 'Upload' });
    expect(upload).toBeDisabled();
    expect(screen.getByText('Enter the API key first.')).toBeInTheDocument();
    await user.type(screen.getByLabelText(/API key/), KEY);
    await user.click(screen.getByRole('button', { name: 'Use key' }));
    expect(screen.getByText('API key set for this tab')).toBeInTheDocument();
    expect(sessionStorage.getItem('doc-qa.api-key')).toBe(KEY);
    await user.click(screen.getByRole('button', { name: 'Forget key' }));
    expect(sessionStorage.getItem('doc-qa.api-key')).toBeNull();
  });

  it('uploads synchronously and reports the new document', async () => {
    const { user } = renderApp('/documents', { apiKey: KEY });
    await user.upload(screen.getByLabelText(/^File/), markdownFile());
    await user.click(screen.getByRole('button', { name: 'Upload' }));
    expect(
      await screen.findByText(/Added "Calibration Laboratory Rules": 1 page\(s\), \d+ chunks/),
    ).toBeInTheDocument();
  });

  it('rejects a file type the API does not ingest before sending it', () => {
    renderApp('/documents', { apiKey: KEY });
    // The input's accept attribute filters the picker; a drop or "All files" can still pass.
    fireEvent.change(screen.getByLabelText(/^File/), {
      target: { files: [new File(['x'], 'sheet.xlsx', { type: 'application/octet-stream' })] },
    });
    expect(screen.getByText('Only .pdf, .md and .txt files are accepted.')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Upload' })).toBeDisabled();
  });

  it('shows a rejected key', async () => {
    const { user } = renderApp('/documents', { apiKey: 'wrong-key' });
    await user.upload(screen.getByLabelText(/^File/), markdownFile());
    await user.click(screen.getByRole('button', { name: 'Upload' }));
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('The API rejected the key');
    expect(alert).toHaveTextContent('missing or invalid X-API-Key');
  });

  it('follows a Kafka-mode upload from queued to ingested', async () => {
    let polls = 0;
    server.use(
      http.post('/api/documents', () => HttpResponse.json(queuedJob, { status: 202 })),
      http.get(`/api/documents/${queuedJob.id}`, () => {
        polls += 1;
        return HttpResponse.json(polls < 2 ? queuedJob : ingestedAfterQueue);
      }),
    );
    const { user } = renderApp('/documents', { apiKey: KEY });
    await user.upload(screen.getByLabelText(/^File/), markdownFile());
    await user.click(screen.getByRole('button', { name: 'Upload' }));
    expect(
      await screen.findByText(/Queued for the ingestion worker over Kafka/),
    ).toBeInTheDocument();
    expect(screen.getByText(/topic docqa\.document\.uploaded/)).toBeInTheDocument();
    await waitFor(
      () => expect(screen.getByText(/Ingested: 4 page\(s\), 8 chunks/)).toBeInTheDocument(),
      { timeout: 5_000 },
    );
  });

  it('shows a worker failure', async () => {
    server.use(
      http.post('/api/documents', () => HttpResponse.json(failedJob, { status: 202 })),
      http.get(`/api/documents/${failedJob.id}`, () => HttpResponse.json(failedJob)),
    );
    const { user } = renderApp('/documents', { apiKey: KEY });
    await user.upload(screen.getByLabelText(/^File/), new File(['%PDF'], 'broken.pdf'));
    await user.click(screen.getByRole('button', { name: 'Upload' }));
    expect(await screen.findByText(/Failed after 1 attempt\(s\): IngestError/)).toBeInTheDocument();
  });

  it('says when a newer version replaced an upload before it was polled', async () => {
    const replaced = { ...queuedJob, status: 'replaced', attempts: 1, event: undefined };
    server.use(
      http.post('/api/documents', () => HttpResponse.json(queuedJob, { status: 202 })),
      http.get(`/api/documents/${queuedJob.id}`, () => HttpResponse.json(replaced)),
    );
    const { user } = renderApp('/documents', { apiKey: KEY });
    await user.upload(screen.getByLabelText(/^File/), markdownFile());
    await user.click(screen.getByRole('button', { name: 'Upload' }));
    await waitFor(
      () => expect(screen.getByText(/newer version of the same file/)).toBeInTheDocument(),
      { timeout: 5_000 },
    );
  });

  it('says when a duplicate retired the old version of its file name', async () => {
    server.use(
      http.post('/api/documents', () =>
        HttpResponse.json({ ...uploadedAgain, replaced: '0123456789abcdef' }),
      ),
    );
    const { user } = renderApp('/documents', { apiKey: KEY });
    await user.upload(screen.getByLabelText(/^File/), markdownFile());
    await user.click(screen.getByRole('button', { name: 'Upload' }));
    const status = await screen.findByRole('status');
    expect(status).toHaveTextContent('already in the store as "Calibration Laboratory Rules"');
    expect(status).toHaveTextContent('The earlier version 0123456789abcdef was removed.');
  });

  it('shows an error when the API is offline', async () => {
    server.use(http.get('/api/documents', () => HttpResponse.error()));
    renderApp('/documents');
    expect(await screen.findByRole('alert')).toHaveTextContent('The API is offline');
  });

  it('says when the store is empty', async () => {
    server.use(http.get('/api/documents', () => HttpResponse.json({ documents: [] })));
    renderApp('/documents');
    expect(await screen.findByText(/No documents yet/)).toBeInTheDocument();
  });
});
