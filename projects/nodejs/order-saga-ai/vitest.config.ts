// Vitest config that runs the backend tests under tests/ in the Node
// environment.
//
// Author: Animesh Kumar Dubey

import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    include: ["tests/**/*.test.ts"],
    environment: "node",
    // Line coverage of the server code (src/), written to coverage/ for the CI gate and badge.
    coverage: {
      provider: "v8",
      include: ["src/**/*.ts"],
      reporter: ["text", "text-summary", "lcov"],
    },
  },
});
