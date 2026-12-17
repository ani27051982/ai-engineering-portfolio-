// Tests that the settings page saves and clears the API key in session storage,
// and the not found route.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';

describe('SettingsPage', () => {
  it('keeps the key in session storage only and can clear it', async () => {
    const { user } = renderApp('/settings', { apiKey: '' });
    await user.type(screen.getByLabelText('X-API-Key'), 'dev-key');
    await user.click(screen.getByRole('button', { name: 'Save' }));
    expect(sessionStorage.getItem('incident-command.api-key')).toBe('dev-key');
    expect(localStorage.length).toBe(0);
    expect(screen.getByRole('status')).toHaveTextContent('Saved for this tab.');
    expect(screen.getByText('Approver key set for this tab')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Clear' }));
    expect(sessionStorage.getItem('incident-command.api-key')).toBeNull();
  });

  it('shows a not found page for unknown routes', async () => {
    renderApp('/nope');
    expect(await screen.findByText('Page not found')).toBeInTheDocument();
  });
});
