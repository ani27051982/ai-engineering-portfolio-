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
      // Process entry points that only read settings, wire the services and start a server or a
      // consumer; the services they wire are tested directly (and stdio.ts end to end in cli.test.ts).
      exclude: ['src/main.ts', 'src/stdio.ts', 'src/workers/verifier.ts', 'src/workers/ticketWorker.ts'],
      reporter: ['text', 'text-summary', 'lcov'],
    },
  },
});
