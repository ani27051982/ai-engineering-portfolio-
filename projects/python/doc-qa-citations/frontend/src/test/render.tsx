// Test helper that renders the whole app at a path with a fresh query client
// and an optional API key.
//
// Author: Animesh Kumar Dubey

import { render } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { App } from '../App';
import { setApiKey } from '../lib/apiKey';
import { makeQueryClient } from '../lib/queryClient';

/** Renders the whole app at a path with a fresh query cache; optionally with an API key. */
export function renderApp(path: string, { apiKey = '' }: { apiKey?: string } = {}) {
  setApiKey(apiKey);
  const client = makeQueryClient();
  client.setDefaultOptions({ queries: { ...client.getDefaultOptions().queries, retry: false } });
  const user = userEvent.setup();
  return { user, client, ...render(<App initialPath={path} client={client} />) };
}
