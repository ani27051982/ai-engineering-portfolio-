// Tests for the remaining page behaviour: the conversation view refreshing on live events, the
// approval tabs, and the page for an unknown route.
//
// Author: Animesh Kumar Dubey

import { screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { renderApp } from '../test/render';
import { server } from '../test/server';

/** Like a browser: events with a name reach only the listeners of that name, never onmessage. */
class FakeEventSource extends EventTarget {
  static instances: FakeEventSource[] = [];
  closed = false;
  constructor(readonly url: string) {
    super();
    FakeEventSource.instances.push(this);
  }
  receive(name: string) {
    this.dispatchEvent(new MessageEvent(name, { data: '{}' }));
  }
  close() {
    this.closed = true;
  }
}

/** Counts the requests for a path while `run` is going. */
async function countRequests(path: string, run: (count: () => number) => Promise<void>) {
  let n = 0;
  const onRequest = ({ request }: { request: Request }) => {
    if (new URL(request.url).pathname === path) n += 1;
  };
  server.events.on('request:start', onRequest);
  try {
    await run(() => n);
  } finally {
    server.events.removeListener('request:start', onRequest);
  }
}

afterEach(() => {
  vi.unstubAllGlobals();
  FakeEventSource.instances = [];
  sessionStorage.clear();
});

describe('conversation page', () => {
  it('refetches the conversation when a live event arrives', async () => {
    vi.stubGlobal('EventSource', FakeEventSource);
    await countRequests('/api/conversations/conv_a1', async (fetched) => {
      const { unmount } = renderApp('/conversations/conv_a1');
      expect(await screen.findByText('Conversation conv_a1')).toBeInTheDocument();
      const source = FakeEventSource.instances.at(-1);
      if (!source) throw new Error('no EventSource was opened');
      expect(source.url).toBe('/api/conversations/conv_a1/events');
      const before = fetched();
      source.receive('tool.result');
      source.receive('reply'); // debounced into one refetch
      await waitFor(() => expect(fetched()).toBe(before + 1));
      source.receive('open'); // reconnected: something may have been missed
      await waitFor(() => expect(fetched()).toBe(before + 2));
      unmount();
      expect(source.closed).toBe(true);
    });
  });
});

describe('customer chat', () => {
  it('shows the answer of a team lead as soon as it arrives', async () => {
    vi.stubGlobal('EventSource', FakeEventSource);
    sessionStorage.setItem('support.chat.conversation', 'conv_a1');
    await countRequests('/api/conversations/conv_a1', async (fetched) => {
      renderApp('/chat', { consoleKey: '' });
      expect(await screen.findByText(/I have asked a team lead/)).toBeInTheDocument();
      await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));
      const before = fetched();
      FakeEventSource.instances[0]?.receive('reply');
      await waitFor(() => expect(fetched()).toBe(before + 1));
    });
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
