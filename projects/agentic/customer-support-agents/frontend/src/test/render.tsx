// Test helper that renders the whole app at a path with a fresh query cache and
// a console key.
//
// Author: Animesh Kumar Dubey

import { render } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { App } from '../App';
import { setConsoleKey } from '../lib/consoleKey';
import { makeQueryClient } from '../lib/queryClient';
import { KEY } from './server';

/** Renders the whole app at a path with a fresh query cache and, by default, a console key. */
export function renderApp(path: string, { consoleKey = KEY }: { consoleKey?: string } = {}) {
  setConsoleKey(consoleKey);
  const client = makeQueryClient();
  client.setDefaultOptions({ queries: { ...client.getDefaultOptions().queries, retry: false } });
  const user = userEvent.setup();
  return { user, client, ...render(<App initialPath={path} client={client} />) };
}
