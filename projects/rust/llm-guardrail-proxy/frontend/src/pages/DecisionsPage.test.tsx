// Tests for the decision log: listing, URL filters, paging, empty results and
// decision details.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { decisionPage } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

function recordQueries(): string[] {
  const seen: string[] = [];
  server.use(
    http.get('/api/admin/decisions', ({ request }) => {
      seen.push(new URL(request.url).search);
      return HttpResponse.json(decisionPage);
    }),
  );
  return seen;
}

describe('DecisionsPage', () => {
  it('lists decisions with outcome, reason, tokens and the stand-in upstream', async () => {
    renderApp('/decisions');
    expect(await screen.findByText('5 decisions')).toBeInTheDocument();
    const rows = screen.getAllByRole('row').slice(1);
    expect(rows).toHaveLength(2);
    const blocked = rows[1] as HTMLElement;
    expect(within(blocked).getByText('Blocked')).toBeInTheDocument();
    expect(within(blocked).getByText('Reply withheld by output scan')).toBeInTheDocument();
    expect(within(blocked).getByText('/v1/chat/completions (stream)')).toBeInTheDocument();
    expect(within(blocked).getByTitle('estimated')).toBeInTheDocument();
    expect(within(blocked).getByText('standin')).toBeInTheDocument();
    expect(screen.getByText('source: memory')).toBeInTheDocument();
  });

  it('sends the filters from the URL and the controls to the API', async () => {
    const seen = recordQueries();
    const { user } = renderApp('/decisions?reason=prompt_injection');
    await screen.findByText('5 decisions');
    expect(seen[0]).toBe('?reason=prompt_injection&limit=25&offset=0');
    expect(screen.getByLabelText('Reason code')).toHaveValue('prompt_injection');

    await user.selectOptions(screen.getByLabelText('Outcome'), 'Blocked');
    await screen.findByText('5 decisions');
    expect(seen.at(-1)).toBe('?outcome=blocked&reason=prompt_injection&limit=25&offset=0');

    await user.click(screen.getByRole('button', { name: 'Clear filters' }));
    await screen.findByText('5 decisions');
    expect(seen.at(-1)).toBe('?limit=25&offset=0');
    expect(screen.getByRole('button', { name: 'Clear filters' })).toBeDisabled();
  });

  it('ignores a date in the URL that cannot be read', async () => {
    const seen = recordQueries();
    renderApp('/decisions?since=abc');
    expect(await screen.findByText('5 decisions')).toBeInTheDocument();
    expect(seen[0]).toBe('?limit=25&offset=0');
  });

  it('pages through older decisions', async () => {
    const seen = recordQueries();
    server.use(
      http.get('/api/admin/decisions', ({ request }) => {
        seen.push(new URL(request.url).search);
        return HttpResponse.json({ ...decisionPage, total: 60 });
      }),
    );
    const { user } = renderApp('/decisions');
    expect(await screen.findByText('1-25 of 60')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Newer' })).toBeDisabled();
    await user.click(screen.getByRole('button', { name: 'Older' }));
    expect(await screen.findByText('26-50 of 60')).toBeInTheDocument();
    expect(seen.at(-1)).toBe('?limit=25&offset=25');
  });

  it('says when no decision matches', async () => {
    server.use(
      http.get('/api/admin/decisions', () =>
        HttpResponse.json({ items: [], total: 0, source: 'postgres' }),
      ),
    );
    renderApp('/decisions?outcome=error');
    expect(await screen.findByText('No decisions match these filters')).toBeInTheDocument();
  });

  it('opens a decision with its findings, usage and prompt hash', async () => {
    const { user } = renderApp('/decisions');
    await screen.findByText('5 decisions');
    const second = decisionPage.items[1];
    const link = screen
      .getAllByRole('link')
      .find((a) => a.getAttribute('href') === `/decisions/${second?.id ?? ''}`);
    await user.click(link as HTMLElement);
    expect(await screen.findByText('Reply findings')).toBeInTheDocument();
    expect(screen.getByText('secret x1')).toBeInTheDocument();
    expect(screen.getByText(second?.prompt_sha256 ?? '')).toBeInTheDocument();
    expect(screen.getByText('13 in, 16 out (estimated)')).toBeInTheDocument();
    expect(screen.getByText(/Offline stand-in\./)).toBeInTheDocument();
  });

  it('reports an unknown decision', async () => {
    renderApp('/decisions/00000000-0000-0000-0000-000000000000');
    expect(await screen.findByRole('alert')).toHaveTextContent('no such decision');
  });
});
