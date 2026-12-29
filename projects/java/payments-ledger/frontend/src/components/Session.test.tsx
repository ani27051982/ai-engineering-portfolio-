// Tests for the session gate: signing in and out, an ended sign-in, an account without a role,
// and what the pages offer to each role.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { afterEach, describe, expect, it } from 'vitest';

import type { Me, Role } from '../api/types';
import { authorized, runs, settled } from '../test/fixtures';
import { renderApp } from '../test/render';
import { problem, server } from '../test/server';

const person = (...roles: Role[]): Me => ({
  sign_in: true,
  name: 'ava',
  full_name: 'Ava Auditor',
  roles,
  merchant_id: null,
});
const signedInWith = (...roles: Role[]) =>
  server.use(http.get('/api/v1/me', () => HttpResponse.json(person(...roles))));
const stranger = () => problem(401, 'unauthenticated', 'sign in first');

afterEach(() => {
  document.cookie = 'XSRF-TOKEN=; max-age=0';
});

describe('the session gate', () => {
  it('offers to sign in, comes back to the same page, and asks for nothing else', async () => {
    const asked: string[] = [];
    server.events.on('request:start', ({ request }) => asked.push(new URL(request.url).pathname));
    server.use(http.get('/api/v1/me', stranger));
    renderApp('/payments?state=SETTLED');
    const link = await screen.findByRole('link', { name: 'Sign in' });
    expect(link).toHaveAttribute('href', '/auth/sign-in?returnTo=%2Fpayments%3Fstate%3DSETTLED');
    expect(asked).toEqual(['/api/v1/me']);
    expect(screen.queryByRole('navigation')).not.toBeInTheDocument();
    server.events.removeAllListeners();
  });

  it('says when sign-in is not available, and tries again', async () => {
    server.use(
      http.get('/api/v1/me', () => problem(503, 'sign_in_unavailable', 'sign-in is not available')),
    );
    const { user } = renderApp('/payments');
    expect(await screen.findByRole('alert')).toHaveTextContent('sign-in is not available');
    signedInWith('auditor');
    await user.click(screen.getByRole('button', { name: 'Try again' }));
    expect(await screen.findByText('Ava Auditor')).toBeInTheDocument();
    expect(screen.queryByText(/Sign-in is off/)).not.toBeInTheDocument();
  });

  it('says that sign-in is off on one computer', async () => {
    renderApp('/payments');
    expect(await screen.findByText(/Sign-in is off/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Sign out' })).not.toBeInTheDocument();
  });

  it('greets an account without a role, which can only sign out', async () => {
    signedInWith();
    renderApp('/payments');
    expect(await screen.findByText('Welcome, Ava Auditor')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Sign out' })).toBeInTheDocument();
    expect(screen.queryByRole('navigation')).not.toBeInTheDocument();
  });

  it('signs out with the anti-forgery header', async () => {
    document.cookie = 'XSRF-TOKEN=abc.def';
    signedInWith('auditor');
    let sent: string | null = null;
    server.use(
      http.post('/auth/sign-out', ({ request }) => {
        sent = request.headers.get('X-XSRF-TOKEN');
        return HttpResponse.json({ signedOutEverywhere: true });
      }),
    );
    const { user } = renderApp('/ledger');
    await user.click(await screen.findByRole('button', { name: 'Sign out' }));
    expect(await screen.findByText('You are signed out.')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Sign in' })).toHaveAttribute(
      'href',
      '/auth/sign-in?returnTo=%2F',
    );
    expect(sent).toBe('abc.def');
  });

  it('says when signing out did not work, and when Keycloak could not be told', async () => {
    signedInWith('auditor');
    server.use(http.post('/auth/sign-out', () => problem(503, 'unavailable', 'try again')));
    const { user } = renderApp('/ledger');
    await user.click(await screen.findByRole('button', { name: 'Sign out' }));
    expect(await screen.findByText(/Signing out did not work/)).toBeInTheDocument();
    server.use(
      http.post('/auth/sign-out', () => HttpResponse.json({ signedOutEverywhere: false })),
    );
    await user.click(screen.getByRole('button', { name: 'Sign out' }));
    expect(await screen.findByText(/close the browser too/)).toBeInTheDocument();
  });

  it('counts a session that had ended by itself as signed out', async () => {
    signedInWith('auditor');
    server.use(http.post('/auth/sign-out', stranger));
    const { user } = renderApp('/ledger');
    await user.click(await screen.findByRole('button', { name: 'Sign out' }));
    expect(await screen.findByText('You are signed out.')).toBeInTheDocument();
  });

  it('notices on any page that the sign-in has ended', async () => {
    signedInWith('auditor');
    const { user } = renderApp('/payments');
    await screen.findByRole('table');
    server.use(http.get('/api/v1/ledger/trial-balance', stranger));
    await user.click(screen.getByRole('link', { name: 'Ledger' }));
    expect(await screen.findByText(/Your sign-in has ended/)).toBeInTheDocument();
    expect(screen.queryByRole('table')).not.toBeInTheDocument();
  });
});

describe('what the pages offer', () => {
  it('only the operator can create, capture and void', async () => {
    signedInWith('payments-operator');
    const { unmount } = renderApp(`/payments/${authorized.id}`);
    expect(await screen.findByRole('button', { name: 'Capture' })).toBeInTheDocument();
    unmount();
    signedInWith('finance');
    const second = renderApp(`/payments/${authorized.id}`);
    expect(await screen.findByText(/need the role payments-operator/)).toBeInTheDocument();
    second.unmount();
    renderApp('/payments');
    await screen.findByRole('table');
    expect(screen.queryByText('New payment')).not.toBeInTheDocument();
  });

  it('only finance can refund', async () => {
    signedInWith('payments-operator');
    const { unmount } = renderApp(`/payments/${settled.id}`);
    expect(await screen.findByText('Refunding needs the role finance.')).toBeInTheDocument();
    unmount();
    signedInWith('finance');
    renderApp(`/payments/${settled.id}`);
    expect(await screen.findByRole('button', { name: 'Refund' })).toBeInTheDocument();
  });

  it('only finance can upload a settlement file, and everybody sees who did', async () => {
    signedInWith('auditor');
    server.use(
      http.get('/api/v1/reconciliations', () =>
        HttpResponse.json({ items: [{ ...runs[0], by: 'fiona' }], count: 1 }),
      ),
    );
    renderApp('/reconciliation');
    expect(await screen.findByText(/needs the role finance/)).toBeInTheDocument();
    expect(await screen.findByText(/by fiona/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Reconcile' })).not.toBeInTheDocument();
  });

  it('shows who took each step', async () => {
    const history = (authorized.history ?? []).map((step) => ({ ...step, by: 'omar' }));
    server.use(
      http.get('/api/v1/payments/:id', () => HttpResponse.json({ ...authorized, history })),
    );
    renderApp(`/payments/${authorized.id}`);
    expect(await screen.findAllByText('by omar')).toHaveLength(history.length);
  });
});
