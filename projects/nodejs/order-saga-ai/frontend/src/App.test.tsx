// Tests for the app shell: the routes, the navigation with the active page
// marked, and the not-found page.
//
// Author: Animesh Kumar Dubey

import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { acceptedDecision, health, orders } from './test/fixtures';
import { LOCAL_USER } from './lib/session';
import { mockApi } from './test/utils';

/** The router reads the location when the module loads, so each test loads a fresh App. */
async function renderAppAt(path: string) {
  window.history.pushState({}, '', path);
  vi.resetModules();
  const { App } = await import('./App');
  return render(<App />);
}

const routes = {
  'GET /api/me': LOCAL_USER,
  'GET /api/status': health,
  'GET /api/orders': { orders },
  'GET /api/agent/decisions': { decisions: [acceptedDecision] },
};

describe('App', () => {
  it('opens on the overview and moves to the orders list from the navigation', async () => {
    mockApi(routes);
    await renderAppAt('/');
    expect(await screen.findByText('Open reviews')).toBeInTheDocument();
    const nav = screen.getByRole('navigation', { name: 'Main' });
    expect(within(nav).getByRole('link', { name: 'Overview' })).toHaveAttribute(
      'aria-current',
      'page',
    );

    await userEvent.click(within(nav).getByRole('link', { name: 'Orders' }));
    expect(await screen.findByRole('table', { name: 'Orders' })).toBeInTheDocument();
    expect(within(nav).getByRole('link', { name: 'Orders' })).toHaveAttribute(
      'aria-current',
      'page',
    );
    expect(window.location.pathname).toBe('/orders');
  });

  it('shows the not-found page for an unknown path, with a way back', async () => {
    mockApi(routes);
    await renderAppAt('/no-such-page');
    expect(await screen.findByText('Page not found')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('link', { name: 'Back to the overview' }));
    expect(await screen.findByText('Open reviews')).toBeInTheDocument();
    expect(window.location.pathname).toBe('/');
  });
});
