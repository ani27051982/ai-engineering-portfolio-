// Vitest setup: jest-dom matchers, the mock API server, a FormData fetch shim
// and cleanup.
//
// Author: Animesh Kumar Dubey

import '@testing-library/jest-dom/vitest';
import { cleanup } from '@testing-library/react';
import { afterAll, afterEach, beforeAll } from 'vitest';

import { server } from './server';

// jsdom has no layout engine.
Element.prototype.scrollIntoView = function scrollIntoView() {
  /* no-op */
};

// Vitest 5.1 cannot read the bytes of a jsdom 31.3 Blob when a jsdom FormData is
// sent through Node's fetch ("Vitest cannot read the bytes of a jsdom Blob").
// Browsers are unaffected, so the client keeps using FormData and File as is; the
// tests copy each part into Node's own FormData before the request leaves.
async function nodeFormData(form: FormData): Promise<FormData> {
  const probe = new Response('', {
    headers: { 'content-type': 'application/x-www-form-urlencoded' },
  });
  const out = await probe.formData();
  for (const [key, value] of form.entries()) {
    if (typeof value === 'string') {
      out.append(key, value);
    } else {
      // Response belongs to Node here, so this Blob is one Node's FormData accepts.
      const blob = await new Response(await value.arrayBuffer(), {
        headers: { 'content-type': value.type },
      }).blob();
      out.append(key, blob, value.name);
    }
  }
  return out;
}

let realFetch: typeof fetch;

beforeAll(() => {
  server.listen({ onUnhandledFrame: 'error' });
  realFetch = globalThis.fetch;
  globalThis.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
    if (init?.body instanceof FormData) {
      return realFetch(input, { ...init, body: await nodeFormData(init.body) });
    }
    return realFetch(input, init);
  };
});
afterEach(() => {
  cleanup();
  server.resetHandlers();
  sessionStorage.clear();
});
afterAll(() => {
  globalThis.fetch = realFetch;
  server.close();
});
