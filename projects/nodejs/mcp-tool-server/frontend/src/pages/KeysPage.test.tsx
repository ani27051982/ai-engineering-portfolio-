// Tests for the keys page, checking that keys go to sessionStorage and display
// masked.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { ADMIN_KEY_STORAGE, CLIENT_KEYS_STORAGE } from '../lib/credentials';
import { renderPage } from '../test/utils';
import { KeysPage } from './KeysPage';

describe('KeysPage', () => {
  it('stores keys in sessionStorage and shows them masked', async () => {
    const user = userEvent.setup();
    renderPage(<KeysPage />);
    await user.type(screen.getByLabelText('Admin key'), 'mcp_admin_key_for_the_test_0001');
    await user.click(screen.getByRole('button', { name: 'Save admin key' }));
    expect(sessionStorage.getItem(ADMIN_KEY_STORAGE)).toBe('mcp_admin_key_for_the_test_0001');
    expect(screen.getByText('mcp_ad...0001')).toBeInTheDocument();
    expect(screen.queryByText('mcp_admin_key_for_the_test_0001')).not.toBeInTheDocument();

    await user.type(screen.getByLabelText('Label'), 'ops-assistant');
    await user.type(screen.getByLabelText('Client API key'), 'mcp_client_key_for_the_test_0002');
    await user.click(screen.getByRole('button', { name: 'Add key' }));
    const table = screen.getByRole('table', { name: 'Stored client keys' });
    expect(within(table).getByText('mcp_cl...0002')).toBeInTheDocument();
    expect(sessionStorage.getItem(CLIENT_KEYS_STORAGE)).toContain('ops-assistant');
    expect(localStorage.length).toBe(0);

    await user.click(screen.getByRole('button', { name: 'Forget all keys' }));
    expect(sessionStorage.length).toBe(0);
    expect(screen.queryByRole('table')).not.toBeInTheDocument();
  });
});
