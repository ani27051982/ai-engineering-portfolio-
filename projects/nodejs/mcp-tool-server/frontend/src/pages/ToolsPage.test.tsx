// Tests for the tool catalog page: scopes, hints, redacted fields, clients and
// schemas.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { setAdminKey } from '../lib/credentials';
import { ADMIN_KEY, tools } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { ToolsPage } from './ToolsPage';

describe('ToolsPage', () => {
  it('shows each tool with scope, hints, redacted fields, clients and its schema', async () => {
    setAdminKey(ADMIN_KEY);
    mockApi({ 'GET /api/admin/tools': tools });
    renderPage(<ToolsPage />);
    const args = await screen.findByRole('table', { name: 'create_incident_ticket arguments' });
    expect(within(args).getAllByRole('row')).toHaveLength(7);
    expect(within(args).getByText('min length 5; max length 120')).toBeInTheDocument();
    expect(screen.getByText('redacted in audit: reporter_email')).toBeInTheDocument();
    expect(screen.getByText('writes')).toBeInTheDocument();
    expect(screen.getByText('calls a model')).toBeInTheDocument();
    expect(screen.getByLabelText('summarize_incident input schema')).toHaveTextContent(
      '"pattern": "^INC-\\\\d{4}$"',
    );
    expect(screen.getAllByRole('link', { name: 'Try it' })[0]).toHaveAttribute(
      'href',
      '/playground?tool=get_service_status',
    );
  });
});
