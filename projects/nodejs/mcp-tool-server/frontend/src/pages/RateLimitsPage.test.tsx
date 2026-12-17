// Tests for the rate limits page, checking one meter per bucket with its
// current tokens.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { setAdminKey } from '../lib/credentials';
import { ADMIN_KEY, rateLimits } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { RateLimitsPage } from './RateLimitsPage';

describe('RateLimitsPage', () => {
  it('draws one meter per bucket with its current tokens', async () => {
    setAdminKey(ADMIN_KEY);
    mockApi({ 'GET /api/admin/rate-limits': rateLimits });
    renderPage(<RateLimitsPage />);
    const meters = await screen.findAllByRole('meter');
    expect(meters).toHaveLength(3);
    expect(meters[0]).toHaveAttribute('aria-valuenow', '18.132');
    expect(screen.getByRole('meter', { name: 'tool summarize_incident bucket' })).toHaveAttribute(
      'aria-valuenow',
      '0',
    );
    expect(
      screen.getByText(/in memory, so these are the levels of the replica/),
    ).toBeInTheDocument();
    expect(screen.getByText('revoked')).toBeInTheDocument();
  });
});
