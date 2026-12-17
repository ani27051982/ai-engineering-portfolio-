// Tests for the suggest, dead letter, entities and settings pages and the not
// found route.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { getApiKey } from '../lib/apiKey';
import { renderApp } from '../test/render';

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
});

describe('routing', () => {
  it('shows a not found page', async () => {
    renderApp('/nope');
    expect(await screen.findByText('This page does not exist.')).toBeInTheDocument();
  });
});
