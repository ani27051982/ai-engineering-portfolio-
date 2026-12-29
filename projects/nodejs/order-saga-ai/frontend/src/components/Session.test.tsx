// Tests for the session gate: signing in and out, an ended sign-in, an account
// without a role, and pages and links by role.
//
// Author: Animesh Kumar Dubey

import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Me } from '../api/types';
import { health, orders } from '../test/fixtures';
import { mockApi } from '../test/utils';

const vera: Me = { signIn: true, name: 'vera', fullName: 'Vera Viewer', roles: ['viewer'] };
const everything = {
  'GET /api/status': health,
  'GET /api/orders': { orders },
  'GET /api/agent/decisions': { decisions: [] },
};
const stranger = { status: 401, body: { error: 'sign in first' } };

async function openAt(path: string, routes: Record<string, unknown>) {
  window.history.pushState({}, '', path);
  vi.resetModules();
  const mocked = mockApi({ ...everything, ...routes });
  const { App } = await import('../App');
  render(<App />);
  return mocked;
}

afterEach(() => {
  document.cookie = 'XSRF-TOKEN=; max-age=0';
});

describe('the session gate', () => {
  it('offers to sign in, comes back to the same page, and asks for nothing else', async () => {
    const { calls } = await openAt('/orders?status=on_hold', { 'GET /api/me': stranger });
    const link = await screen.findByRole('link', { name: 'Sign in' });
    expect(link).toHaveAttribute('href', '/auth/sign-in?returnTo=%2Forders%3Fstatus%3Don_hold');
    expect(calls.map((c) => c.path)).toEqual(['/api/me']);
    expect(screen.queryByRole('navigation')).not.toBeInTheDocument();
  });

  it('says when sign-in is not available, and tries again', async () => {
    let me: unknown = {
      status: 503,
      body: { title: 'Service Unavailable', detail: 'Sign-in is not available right now' },
    };
    await openAt('/', { 'GET /api/me': () => me });
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'Sign-in is not available right now',
    );
    me = vera;
    await userEvent.click(screen.getByRole('button', { name: /try again|retry/i }));
    expect(await screen.findByText('Vera Viewer')).toBeInTheDocument();
  });

  it('shows who is signed in and only the links of their roles', async () => {
    await openAt('/', { 'GET /api/me': vera });
    expect(await screen.findByText('Vera Viewer')).toBeInTheDocument();
    const links = within(screen.getByRole('navigation', { name: 'Main' })).getAllByRole('link');
    expect(links.map((l) => l.textContent)).toEqual(['Overview', 'Orders', 'Issue agent']);
    expect(screen.queryByText(/Sign-in is off/)).not.toBeInTheDocument();
  });

  it.each([
    ['/orders/new', 'This page is for the order desk'],
    ['/reviews', 'This page is for reviewers'],
    ['/dead-letters', 'This page is for operators'],
    ['/messaging', 'This page is for operators'],
  ])('holds %s back from a viewer', async (path, title) => {
    const { calls } = await openAt(path, { 'GET /api/me': vera });
    expect(await screen.findByText(title)).toBeInTheDocument();
    expect(calls.map((c) => c.path).sort()).toEqual(['/api/me', '/api/status']);
  });

  it('greets an account without a role, which can only sign out', async () => {
    const { calls } = await openAt('/', { 'GET /api/me': { ...vera, roles: [] } });
    expect(await screen.findByText('Welcome, Vera Viewer')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Sign out' })).toBeInTheDocument();
    expect(calls).toHaveLength(1);
  });

  it('signs out with the anti-forgery header', async () => {
    document.cookie = 'XSRF-TOKEN=abc.def';
    const { calls } = await openAt('/orders', {
      'GET /api/me': vera,
      'POST /auth/sign-out': { signedOutEverywhere: true },
    });
    await userEvent.click(await screen.findByRole('button', { name: 'Sign out' }));
    expect(await screen.findByText('You are signed out.')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Sign in' })).toHaveAttribute(
      'href',
      '/auth/sign-in?returnTo=%2F',
    );
    const post = calls.find((c) => c.method === 'POST')!;
    expect(post.headers['x-xsrf-token']).toBe('abc.def');
    expect(calls.find((c) => c.method === 'GET')!.headers).not.toHaveProperty('x-xsrf-token');
  });

  it('says when Keycloak could not be told, and when signing out did not work', async () => {
    let answer: unknown = { status: 503, body: {} };
    await openAt('/', { 'GET /api/me': vera, 'POST /auth/sign-out': () => answer });
    const button = await screen.findByRole('button', { name: 'Sign out' });
    await userEvent.click(button);
    expect(await screen.findByText(/Signing out did not work/)).toBeInTheDocument();
    answer = { signedOutEverywhere: false };
    await userEvent.click(button);
    expect(await screen.findByText(/close the browser too/)).toBeInTheDocument();
  });

  it('notices on any page that the sign-in has ended', async () => {
    let ended = false;
    await openAt('/orders', {
      'GET /api/me': vera,
      'GET /api/orders': () => (ended ? stranger : { orders }),
    });
    await screen.findByRole('table', { name: 'Orders' });
    ended = true;
    await userEvent.click(screen.getByRole('link', { name: 'Overview' }));
    expect(await screen.findByText(/Your sign-in has ended/)).toBeInTheDocument();
    expect(screen.queryByRole('table')).not.toBeInTheDocument();
  });
});
