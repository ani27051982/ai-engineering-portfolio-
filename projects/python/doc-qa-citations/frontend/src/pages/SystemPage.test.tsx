// Tests for the system page: components, stand-in labels, Kafka job counts,
// offline API and not found.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { healthKafka } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('System page and shell', () => {
  it('shows the components and labels the offline stand-ins', async () => {
    renderApp('/system');
    // Once in the generator row, once in the shell's stand-in notice.
    expect(await screen.findAllByText('extractive-stand-in', { selector: 'code' })).toHaveLength(2);
    expect(screen.getAllByText('stand-in')).toHaveLength(2);
    expect(screen.getByText('bm25, vector, hybrid')).toBeInTheDocument();
    expect(screen.getByText('synchronous')).toBeInTheDocument();
    expect(screen.getByText(/API up: 5 docs, sync ingest/)).toBeInTheDocument();
    expect(screen.getByText(/Offline stand-ins in use/)).toBeInTheDocument();
    expect(screen.getByText(/the API has no evaluation endpoint/)).toBeInTheDocument();
  });

  it('shows Kafka ingestion and its job counts', async () => {
    server.use(http.get('/api/health', () => HttpResponse.json(healthKafka)));
    renderApp('/system');
    expect(await screen.findByText('Kafka (worker)')).toBeInTheDocument();
    expect(screen.getByText('queued 1, ingested 0, failed 0')).toBeInTheDocument();
  });

  it('shows an offline API', async () => {
    server.use(http.get('/api/health', () => HttpResponse.error()));
    renderApp('/system');
    expect(await screen.findByRole('alert')).toHaveTextContent('The API is offline');
    expect(screen.getByText('API offline')).toBeInTheDocument();
  });

  it('has a not-found page', async () => {
    renderApp('/nope');
    expect(await screen.findByText('Page not found')).toBeInTheDocument();
  });
});
