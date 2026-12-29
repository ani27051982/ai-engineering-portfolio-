// Tests for the suggest, dead letter, entities and settings pages and the not
// found route.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { delay, http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { getApiKey } from '../lib/apiKey';
import { entityList } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('SuggestPage', () => {
  it('suggests articles for a new ticket with a cited answer', async () => {
    const { user } = renderApp('/suggest');
    await user.type(screen.getByLabelText('Title'), 'Card charged two times');
    await user.type(screen.getByLabelText('Description'), 'Two identical payments.');
    await user.click(screen.getByRole('button', { name: 'Suggest articles' }));
    expect(await screen.findByText(/Wait for the pending authorisation/)).toBeInTheDocument();
    expect(screen.getAllByRole('link', { name: 'Why was my card charged twice?' }).length).toBe(2);
  });
});

describe('DLQPage', () => {
  it('lists dead letters and shows a record with its error headers', async () => {
    const { user } = renderApp('/dlq');
    expect(await screen.findByText('poison', { selector: 'span' })).toBeInTheDocument();
    expect(screen.getByText('emb.cdc.events/0@31')).toBeInTheDocument();
    expect(screen.getByText('includes records with no tenant')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Show record' }));
    expect(screen.getByText('dlt-original-offset')).toBeInTheDocument();
    expect(screen.getByText(/"entity_id": "TCK-000319"/)).toBeInTheDocument();
  });
});

describe('EntitiesPage', () => {
  it('lists indexed tickets with links', async () => {
    renderApp('/entities');
    expect(
      await screen.findByRole('link', { name: 'Transfer workspace ownership' }),
    ).toHaveAttribute('href', '/entities/TCK-000046');
    expect(screen.getByText('1 to 2 of 334')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Previous' })).toBeDisabled();
  });
});

describe('SettingsPage', () => {
  it('keeps the API key in session storage only', async () => {
    const { user } = renderApp('/settings', { apiKey: '' });
    await user.type(screen.getByLabelText('Key'), 'dev-key-0001');
    await user.click(screen.getByRole('button', { name: 'Save' }));
    expect(getApiKey()).toBe('dev-key-0001');
    expect(sessionStorage.getItem('embedpipe-console.api-key')).toBe('dev-key-0001');
    expect(localStorage.length).toBe(0);
    expect(await screen.findByText('Ready')).toBeInTheDocument();
  });

  it('shows which check fails when the API is up but not ready', async () => {
    server.use(
      http.get('/api/readyz', () =>
        HttpResponse.json(
          { ready: false, checks: { store: 'unavailable', redis: 'ok' } },
          { status: 503 },
        ),
      ),
    );
    renderApp('/settings');
    expect(await screen.findByText('Not ready')).toBeInTheDocument();
    expect(screen.getByText('unavailable')).toBeInTheDocument();
  });

  it('says that the API is not reachable when the proxy answers for it', async () => {
    server.use(http.get('/api/readyz', () => new HttpResponse('Bad Gateway', { status: 503 })));
    renderApp('/settings');
    expect(await screen.findByText('The API is not reachable.')).toBeInTheDocument();
  });
});

describe('changing the API key', () => {
  it('shows nothing of the previous tenant', async () => {
    const { user } = renderApp('/entities');
    expect(await screen.findByText('Transfer workspace ownership')).toBeInTheDocument();
    server.use(
      http.get('/api/v1/entities', async ({ request }) => {
        if (request.headers.get('X-API-Key') !== 'second-key') return HttpResponse.json(entityList);
        await delay('infinite');
        return HttpResponse.json(entityList);
      }),
    );
    const open = async (name: string) => {
      const [link] = screen.getAllByRole('link', { name });
      if (link) await user.click(link);
    };
    await open('Settings');
    const key = screen.getByLabelText('Key');
    await user.clear(key);
    await user.type(key, 'second-key');
    await user.click(screen.getByRole('button', { name: 'Save' }));
    await open('Tickets and articles');
    expect(screen.getByRole('heading', { name: 'Tickets and articles' })).toBeInTheDocument();
    expect(screen.queryByText('Transfer workspace ownership')).not.toBeInTheDocument();
  });
});

describe('routing', () => {
  it('shows a not found page', async () => {
    renderApp('/nope');
    expect(await screen.findByText('This page does not exist.')).toBeInTheDocument();
  });
});
