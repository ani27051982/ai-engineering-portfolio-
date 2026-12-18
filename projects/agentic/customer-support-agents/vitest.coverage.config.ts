// Vitest config for the line coverage of src/: the offline unit tests and the integration tests
// against Postgres, Redis and Kafka in one run, one file at a time (the integration tests share one
// database), so every line is counted once.
//
// Author: Animesh Kumar Dubey

import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    include: ["tests/unit/**/*.test.ts", "tests/integration/**/*.test.ts"],
    environment: "node",
    fileParallelism: false,
    testTimeout: 60_000,
    hookTimeout: 90_000,
    coverage: {
      provider: "v8",
      include: ["src/**/*.ts"],
      reporter: ["text", "text-summary", "lcov"],
    },
  },
});
