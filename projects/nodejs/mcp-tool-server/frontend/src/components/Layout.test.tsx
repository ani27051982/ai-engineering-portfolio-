// Tests for the API status badges: stand-in summariser, stores, admin key state
// and API down.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { setAdminKey } from '../lib/credentials';
import { ADMIN_KEY, health } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { ApiStatus } from './Layout';

describe('ApiStatus', () => {
  it('labels the stand-in summariser and shows the stores and admin key state', async () => {
    setAdminKey(ADMIN_KEY);
    mockApi({
      'GET /api/health': {
        ...health,
        stores: {
          clients: 'postgres',
          audit: 'postgres',
          rate_limit: 'redis',
          postgres: 'ok',
          redis: 'ready',
        },
        kafka: { connected: true },
      },
    });
    renderPage(<ApiStatus />);
    expect(await screen.findByText('model stand-in')).toBeInTheDocument();
    expect(screen.getByText('audit: postgres')).toBeInTheDocument();
    expect(screen.getByText('limits: redis')).toBeInTheDocument();
    expect(screen.getByText('Kafka')).toBeInTheDocument();
    expect(screen.getByText('admin key set')).toBeInTheDocument();
  });

  it('names a real provider and model, and says when the API is down', async () => {
    mockApi({
      'GET /api/health': { ...health, llm: { provider: 'openai', model: 'gpt-4o-mini' } },
    });
    const { unmount } = renderPage(<ApiStatus />);
    expect(await screen.findByText('openai: gpt-4o-mini')).toBeInTheDocument();
    expect(screen.getByText('no admin key')).toBeInTheDocument();
    unmount();
    mockApi({ 'GET /api/health': { status: 503, body: { status: 'unavailable' } } });
    renderPage(<ApiStatus />);
    expect(await screen.findByText('API unreachable')).toBeInTheDocument();
  });
});
