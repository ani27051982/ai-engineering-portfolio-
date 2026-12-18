// Vitest config for the server tests in the test folder, with a 15 second
// timeout.
//
// Author: Animesh Kumar Dubey

import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['test/**/*.test.ts'],
    testTimeout: 15_000,
    // Line coverage of the server code (src/), written to coverage/ for the CI gate and badge.
    coverage: {
      provider: 'v8',
      include: ['src/**/*.ts'],
      reporter: ['text', 'text-summary', 'lcov'],
    },
  },
});
