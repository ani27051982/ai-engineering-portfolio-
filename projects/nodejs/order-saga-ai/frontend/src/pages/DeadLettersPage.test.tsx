// Tests for the dead letters page: listing, confirmed single replay and the
// empty state.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { deadLetter } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { DeadLettersPage } from './DeadLettersPage';

describe('DeadLettersPage', () => {
  it('shows the failed message and replays it once after confirmation', async () => {
    let replayed = false;
    const { calls } = mockApi({
      'GET /api/dead-letters': () => ({
        deadLetters: [{ ...deadLetter, replayedAt: replayed ? 1_797_396_500_000 : null }],
      }),
      'POST /api/dead-letters/1/replay': () => {
        replayed = true;
        return { replayed: 1 };
      },
    });
    const confirm = vi.spyOn(window, 'confirm').mockReturnValue(true);
    renderPage(<DeadLettersPage />, { path: '/dead-letters', route: '/dead-letters' });
    expect(await screen.findByText('carrier label service unavailable')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'ord-0000000e' })).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Replay once' }));
    expect(confirm).toHaveBeenCalledOnce();
    expect(await screen.findByText(/^replayed /)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Replay once' })).toBeDisabled();
    expect(calls.filter((c) => c.method === 'POST')).toHaveLength(1);
  });

  it('does nothing when the replay is not confirmed', async () => {
    const { calls } = mockApi({ 'GET /api/dead-letters': { deadLetters: [deadLetter] } });
    vi.spyOn(window, 'confirm').mockReturnValue(false);
    renderPage(<DeadLettersPage />, { path: '/dead-letters', route: '/dead-letters' });
    await userEvent.click(await screen.findByRole('button', { name: 'Replay once' }));
    expect(calls.filter((c) => c.method === 'POST')).toHaveLength(0);
  });

  it('shows an empty state', async () => {
    mockApi({ 'GET /api/dead-letters': { deadLetters: [] } });
    renderPage(<DeadLettersPage />, { path: '/dead-letters', route: '/dead-letters' });
    expect(await screen.findByText('No dead letters')).toBeInTheDocument();
  });
});
