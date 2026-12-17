// Test helper that renders the whole app at a path with a fresh query client
// and the admin key.
//
// Author: Animesh Kumar Dubey

import { render } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { App } from '../App';
import { setAdminKey } from '../lib/adminKey';
import { makeQueryClient } from '../lib/queryClient';
import { KEY } from './server';

/** Renders the whole app at a path, with a fresh query cache and (by default) the admin key. */
export function renderApp(path: string, { apiKey = KEY }: { apiKey?: string } = {}) {
  setAdminKey(apiKey);
  const client = makeQueryClient();
  client.setDefaultOptions({ queries: { ...client.getDefaultOptions().queries, retry: false } });
  const user = userEvent.setup();
  return { user, client, ...render(<App initialPath={path} client={client} />) };
}
