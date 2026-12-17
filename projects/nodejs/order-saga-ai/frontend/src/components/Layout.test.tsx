// Tests for the layout: active navigation link and the API, transport, database
// and model badges.
//
// Author: Animesh Kumar Dubey

import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router';
import { describe, expect, it } from 'vitest';
import { health } from '../test/fixtures';
import { mockApi } from '../test/utils';
import { Layout } from './Layout';

function renderLayout() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={['/reviews']}>
        <Routes>
          <Route path="/" element={<Layout />}>
            <Route path="reviews" element={<p>reviews page</p>} />
          </Route>
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe('Layout', () => {
  it('shows the navigation with the active page and the API, transport and model labels', async () => {
    mockApi({ 'GET /api/health': { ...health, transport: 'kafka', database: 'postgres' } });
    renderLayout();
    expect(screen.getByText('reviews page')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Review queue' })).toHaveAttribute(
      'aria-current',
      'page',
    );
    expect(await screen.findByText('API ok')).toBeInTheDocument();
    expect(screen.getByText('Kafka')).toBeInTheDocument();
    expect(screen.getByText('Postgres')).toBeInTheDocument();
    expect(screen.getByText('model stand-in')).toBeInTheDocument();
  });

  it('shows the real provider and model when one is configured, and an unreachable API', async () => {
    mockApi({
      'GET /api/health': { ...health, agent: { provider: 'openai', model: 'gpt-4o-mini' } },
    });
    renderLayout();
    expect(await screen.findByText('openai: gpt-4o-mini')).toBeInTheDocument();
  });

  it('marks the API as unreachable', async () => {
    mockApi({ 'GET /api/health': { status: 503, body: { status: 'unavailable' } } });
    renderLayout();
    expect(await screen.findByText('API unreachable')).toBeInTheDocument();
  });
});
