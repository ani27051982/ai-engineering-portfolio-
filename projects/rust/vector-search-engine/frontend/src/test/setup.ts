// Vitest setup that stubs scrollIntoView, starts the mock server and resets
// state after each test.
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

beforeAll(() => {
  server.listen({ onUnhandledFrame: 'error' });
});
afterEach(() => {
  cleanup();
  server.resetHandlers();
  sessionStorage.clear();
});
afterAll(() => {
  server.close();
});
