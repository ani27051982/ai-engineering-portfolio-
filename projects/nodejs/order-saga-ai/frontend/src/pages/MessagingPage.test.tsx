// Tests for the messaging page: relay and consumer counters, Kafka lag and
// queue depth per topic.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { kafkaStats } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { MessagingPage } from './MessagingPage';

describe('MessagingPage', () => {
  it('shows relay counters, consumer counters and Kafka lag per partition', async () => {
    mockApi({ 'GET /api/messaging/stats': kafkaStats });
    renderPage(<MessagingPage />, { path: '/messaging', route: '/messaging' });
    expect(await screen.findByText('Relay published')).toBeInTheDocument();
    expect(screen.getByText('75')).toBeInTheDocument();
    const consumers = screen.getByRole('table', { name: 'Consumers' });
    expect(within(consumers).getAllByRole('row')).toHaveLength(3);
    const lag = screen.getByRole('table', { name: 'Lag' });
    expect(within(lag).getByText('p0: 10 / 12')).toBeInTheDocument();
  });

  it('says when lag could not be read from the broker', async () => {
    mockApi({
      'GET /api/messaging/stats': { ...kafkaStats, lag: null, lagError: 'connect ECONNREFUSED' },
    });
    renderPage(<MessagingPage />, { path: '/messaging', route: '/messaging' });
    expect(await screen.findByText(/Lag is unavailable: connect ECONNREFUSED/)).toBeInTheDocument();
  });

  it('shows queue depth per topic on the database queue', async () => {
    mockApi({
      'GET /api/messaging/stats': {
        transport: 'queue',
        consumers: [],
        relay: { pending: 3 },
        lag: [{ group: 'inventory', topic: 'inventory.commands', lag: 2, partitions: [] }],
      },
    });
    renderPage(<MessagingPage />, { path: '/messaging', route: '/messaging' });
    expect(await screen.findByText('Queue depth per topic')).toBeInTheDocument();
    expect(screen.getByText(/This process runs no consumers/)).toBeInTheDocument();
  });
});
