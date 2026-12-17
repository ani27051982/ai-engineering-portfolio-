// Tests for the audit page: listing and filters, broken prev_hash links and
// chain verification.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { setAdminKey } from '../lib/credentials';
import { ADMIN_KEY, audit, auditEntries } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { AuditPage } from './AuditPage';

describe('AuditPage', () => {
  it('lists entries newest first, filters by outcome and shows stored arguments', async () => {
    setAdminKey(ADMIN_KEY);
    mockApi({ 'GET /api/admin/audit?limit=50': audit });
    const user = userEvent.setup();
    renderPage(<AuditPage />, { path: '/audit', route: '/audit' });
    const table = await screen.findByRole('table', { name: 'Audit entries' });
    expect(within(table).getAllByRole('row')).toHaveLength(4);
    expect(screen.getByText(/3 entries in the file store/)).toBeInTheDocument();
    expect(screen.queryByText('link broken')).not.toBeInTheDocument();

    await user.selectOptions(screen.getByLabelText('Outcome'), 'denied');
    expect(within(table).getAllByRole('row')).toHaveLength(2);
    await user.click(screen.getByRole('button', { name: 'Details of entry 2' }));
    expect(screen.getByLabelText('Arguments of entry 2')).toHaveTextContent('[REDACTED]');
  });

  it('marks an entry whose prev_hash does not match the entry before it', async () => {
    setAdminKey(ADMIN_KEY);
    const [newest, middle, oldest] = auditEntries;
    if (!newest || !middle || !oldest) throw new Error('fixture');
    mockApi({
      'GET /api/admin/audit?limit=50': {
        ...audit,
        entries: [newest, { ...middle, hash: 'f'.repeat(64) }, oldest],
      },
    });
    renderPage(<AuditPage />, { path: '/audit', route: '/audit' });
    expect(await screen.findByText('link broken')).toBeInTheDocument();
  });

  it('verifies the whole chain on request and reports intact and broken chains', async () => {
    setAdminKey(ADMIN_KEY);
    let ok = true;
    const { calls } = mockApi({
      'GET /api/admin/audit?limit=50': audit,
      'GET /api/admin/audit/verify': () =>
        ok
          ? { backend: 'file', ok: true, entries: 3, head_hash: '3'.repeat(64), duration_ms: 0.6 }
          : {
              backend: 'file',
              ok: false,
              entries: 1,
              head_hash: '1'.repeat(64),
              error: { position: 2, reason: 'hash does not match the entry contents' },
              duration_ms: 0.4,
            },
    });
    const user = userEvent.setup();
    renderPage(<AuditPage />, { path: '/audit', route: '/audit' });
    await screen.findByRole('table', { name: 'Audit entries' });
    expect(calls.some((c) => c.path === '/api/admin/audit/verify')).toBe(false);

    await user.click(screen.getByRole('button', { name: 'Verify the whole chain' }));
    expect(await screen.findByText('Chain intact')).toBeInTheDocument();
    expect(screen.getByText(/All 3 entries recomputed/)).toBeInTheDocument();

    ok = false;
    await user.click(screen.getByRole('button', { name: 'Verify the whole chain' }));
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('Chain broken');
    expect(alert).toHaveTextContent('At position 2: hash does not match the entry contents');
  });
});
