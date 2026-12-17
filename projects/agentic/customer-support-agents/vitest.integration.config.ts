// Vitest config for integration tests against Postgres, Redis and Kafka, run
// one file at a time.
//
// Author: Animesh Kumar Dubey

import { defineConfig } from "vitest/config";

// Integration tests against real PostgreSQL (pgvector), Redis and Kafka. They read DATABASE_URL,
// REDIS_URL and KAFKA_BOOTSTRAP_SERVERS and share one database, so files run one at a time.
export default defineConfig({
  test: {
    include: ["tests/integration/**/*.test.ts"],
    environment: "node",
    fileParallelism: false,
    testTimeout: 60_000,
    hookTimeout: 90_000,
  },
});
