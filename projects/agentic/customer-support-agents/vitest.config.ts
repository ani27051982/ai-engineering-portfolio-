// Vitest config for the offline unit tests in tests/unit, run in the Node
// environment.
//
// Author: Animesh Kumar Dubey

import { defineConfig } from "vitest/config";

// Offline tests only: no database, Redis, broker or API key. Integration tests live in
// tests/integration and run with vitest.integration.config.ts.
export default defineConfig({
  test: {
    include: ["tests/unit/**/*.test.ts"],
    environment: "node",
  },
});
