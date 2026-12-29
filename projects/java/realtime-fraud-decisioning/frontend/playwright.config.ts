// Browser tests of the whole stack, with real sign-ins on a real Keycloak.
//
// Author: Animesh Kumar Dubey

import { defineConfig, devices } from '@playwright/test';

/**
 * Start the stack first, in the project's folder:
 *   docker compose up --build --wait
 * CHROME_PATH uses a browser that is already there instead of Playwright's own.
 */
export default defineConfig({
  testDir: './e2e',
  testMatch: '*.e2e.ts',
  outputDir: './e2e/artifacts',
  timeout: 60_000,
  forbidOnly: Boolean(process.env['CI']),
  reporter: 'list',
  // The tests share one review queue, so they run one after the other.
  workers: 1,
  use: {
    ...devices['Desktop Chrome'],
    baseURL: process.env['BASE_URL'] ?? 'http://localhost:8080',
    screenshot: 'only-on-failure',
    trace: 'retain-on-failure',
    launchOptions: process.env['CHROME_PATH'] ? { executablePath: process.env['CHROME_PATH'] } : {},
  },
});
