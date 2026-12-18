// Tests for the app shell: the routes, the navigation with the active page
// marked, and the not-found page.
//
// Author: Animesh Kumar Dubey

import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { health } from './test/fixtures';
import { mockApi } from './test/utils';

/** The router reads the location when the module loads, so each test loads a fresh App. */
async function renderAppAt(path: string) {
  window.history.pushState({}, '', path);
  vi.resetModules();
  const { App } = await import('./App');
  return render(<App />);
}

describe('App', () => {
  beforeEach(() => {
    sessionStorage.clear();
  });

  it('opens on the overview and moves between pages from the navigation', async () => {
    mockApi({ 'GET /api/health': health });
    await renderAppAt('/');
    expect(await screen.findByText('tidewell-ops-mcp')).toBeInTheDocument();
    const nav = screen.getByRole('navigation', { name: 'Main' });
    expect(within(nav).getByRole('link', { name: 'Overview' })).toHaveAttribute(
      'aria-current',
      'page',
    );
    expect(nav).toHaveTextContent('Tool catalog');
    expect(await screen.findByText('no admin key')).toBeInTheDocument();

    await userEvent.click(within(nav).getByRole('link', { name: 'Keys' }));
    expect(await screen.findByRole('heading', { name: 'Keys' })).toBeInTheDocument();
    expect(within(nav).getByRole('link', { name: 'Keys' })).toHaveAttribute('aria-current', 'page');
    expect(within(nav).getByRole('link', { name: 'Overview' })).not.toHaveAttribute('aria-current');
    expect(window.location.pathname).toBe('/keys');
  });

  it('shows the not-found page for an unknown path, with a way back', async () => {
    mockApi({ 'GET /api/health': health });
    await renderAppAt('/no-such-page');
    expect(await screen.findByText('Page not found')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('link', { name: 'Back to the overview' }));
    expect(await screen.findByText('tidewell-ops-mcp')).toBeInTheDocument();
    expect(window.location.pathname).toBe('/');
  });
});
