// Tests for the clients page: admin key required, client details and admin key
// errors.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { setAdminKey } from '../lib/credentials';
import { ADMIN_KEY, clients } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { ClientsPage } from './ClientsPage';

describe('ClientsPage', () => {
  it('needs the admin key and sends no request without it', () => {
    const { fetchMock } = mockApi({});
    renderPage(<ClientsPage />);
    expect(screen.getByText('An admin key is needed for this page')).toBeInTheDocument();
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('shows each client with scopes, limits, tools and revoked state', async () => {
    setAdminKey(ADMIN_KEY);
    const [reader, ...others] = clients.clients;
    const limited = { ...reader!, allowed_tools: ['get_service_status'] };
    mockApi({ 'GET /api/admin/clients': { ...clients, clients: [limited, ...others] } });
    renderPage(<ClientsPage />);
    expect(await screen.findByText('ops-assistant')).toBeInTheDocument();
    expect(screen.getAllByText(/can still read every runbook resource/)).toHaveLength(1);
    expect(screen.getByText('Source: config/clients.json')).toBeInTheDocument();
    expect(screen.getAllByText('incidents:write')).toHaveLength(1);
    expect(screen.getByText(/3 burst, 0.05 per second/)).toBeInTheDocument();
    expect(screen.getByText('revoked')).toBeInTheDocument();
    expect(screen.getByText('none: the key is rejected with 401')).toBeInTheDocument();
    expect(screen.getByText('(server default)')).toBeInTheDocument();
  });

  it('explains a rejected admin key and a switched-off admin API', async () => {
    setAdminKey(ADMIN_KEY);
    mockApi({ 'GET /api/admin/clients': { status: 401, body: { error: 'unauthorized' } } });
    const { unmount } = renderPage(<ClientsPage />);
    expect(await screen.findByRole('alert')).toHaveTextContent('The admin key was rejected');
    unmount();
    mockApi({ 'GET /api/admin/clients': { status: 404, body: '' } });
    renderPage(<ClientsPage />);
    expect(await screen.findByRole('alert')).toHaveTextContent('ADMIN_KEY_SHA256 is not set');
  });
});
