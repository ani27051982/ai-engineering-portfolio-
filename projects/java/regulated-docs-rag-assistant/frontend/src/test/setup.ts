/**
 * Vitest setup: jest-dom matchers, the mock API server and cleanup between tests.
 *
 * @author Animesh Kumar Dubey
 */
import '@testing-library/jest-dom/vitest';
import { cleanup, configure } from '@testing-library/react';
import { afterAll, afterEach, beforeAll } from 'vitest';

import { server } from './server';

// The screens are tested end to end through user-event and the mock API. On a busy machine a
// typed question and the mocked round trip can take longer than Testing Library's default
// 1 s wait, so findBy* queries wait up to 10 s (they return as soon as the element shows).
configure({ asyncUtilTimeout: 10_000 });

beforeAll(() => {
  server.listen({ onUnhandledFrame: 'error' });
});
afterEach(() => {
  cleanup();
  server.resetHandlers();
});
afterAll(() => {
  server.close();
});
