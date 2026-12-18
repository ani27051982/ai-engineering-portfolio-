// Tests for the remaining page behaviour: the conversation view refreshing on live events, the
// approval tabs, and the page for an unknown route.
//
// Author: Animesh Kumar Dubey

import { screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { renderApp } from '../test/render';
import { server } from '../test/server';

class FakeEventSource {
  static instances: FakeEventSource[] = [];
  onmessage: ((e: MessageEvent) => void) | null = null;
  closed = false;
  constructor(readonly url: string) {
    FakeEventSource.instances.push(this);
  }
  close() {
    this.closed = true;
  }
}

afterEach(() => {
  vi.unstubAllGlobals();
  FakeEventSource.instances = [];
});

describe('conversation page', () => {
  it('refetches the conversation when a live event arrives', async () => {
    vi.stubGlobal('EventSource', FakeEventSource);
    const fetched: string[] = [];
    const onRequest = ({ request }: { request: Request }) => {
      if (new URL(request.url).pathname === '/api/conversations/conv_a1') fetched.push(request.url);
    };
    server.events.on('request:start', onRequest);
    try {
      const { unmount } = renderApp('/conversations/conv_a1');
      expect(await screen.findByText('Conversation conv_a1')).toBeInTheDocument();
      const source = FakeEventSource.instances.at(-1);
      if (!source) throw new Error('no EventSource was opened');
      expect(source.url).toBe('/api/conversations/conv_a1/events');
      const before = fetched.length;
      source.onmessage?.(new MessageEvent('message', { data: '{}' }));
      source.onmessage?.(new MessageEvent('message', { data: '{}' })); // debounced into one refetch
      await waitFor(() => expect(fetched.length).toBe(before + 1));
      unmount();
      expect(source.closed).toBe(true);
    } finally {
      server.events.removeListener('request:start', onRequest);
    }
  });
});

describe('approvals page', () => {
  it('switches between the status tabs', async () => {
    const { user } = renderApp('/approvals');
    expect(await screen.findByText('KE-1005', { exact: false })).toBeInTheDocument();
    await user.click(screen.getByRole('tab', { name: 'Approved' }));
    expect(await screen.findByText('No approved approvals')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: 'Approved' })).toHaveAttribute('aria-selected', 'true');
    await user.click(screen.getByRole('tab', { name: 'Rejected' }));
    expect(await screen.findByText('No rejected approvals')).toBeInTheDocument();
  });
});

describe('unknown routes', () => {
  it('shows not found with a link back to the overview', async () => {
    renderApp('/no-such-page');
    expect(await screen.findByText('Page not found')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Back to the overview' })).toHaveAttribute('href', '/');
  });
});
