// Tests for the settings page: storing and clearing the admin key and the not-
// found route.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { getAdminKey } from '../lib/adminKey';
import { renderApp } from '../test/render';
import { KEY } from '../test/server';

describe('SettingsPage', () => {
  it('keeps the admin key in session storage and then reads the proxy info', async () => {
    const { user } = renderApp('/settings', { apiKey: '' });
    expect(await screen.findByRole('alert')).toHaveTextContent('Set the admin key in Settings.');
    await user.type(screen.getByLabelText('Admin key'), KEY);
    await user.click(screen.getByRole('button', { name: 'Save' }));
    expect(screen.getByRole('status')).toHaveTextContent('Saved for this tab.');
    expect(getAdminKey()).toBe(KEY);
    expect(sessionStorage.getItem('guard-console.admin-key')).toBe(KEY);
    expect(await screen.findByText('injection-lr-01ecb15078')).toBeInTheDocument();
    expect(screen.getByText('Admin key set for this tab')).toBeInTheDocument();
  });

  it('clears the key', async () => {
    const { user } = renderApp('/settings');
    await user.click(await screen.findByRole('button', { name: 'Clear' }));
    expect(getAdminKey()).toBe('');
    expect(screen.getByRole('status')).toHaveTextContent('Cleared.');
  });

  it('shows a not-found page for unknown paths', async () => {
    renderApp('/nowhere');
    expect(await screen.findByText('Page not found')).toBeInTheDocument();
  });
});
