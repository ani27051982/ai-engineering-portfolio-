// Vitest config that runs the backend tests under tests/ in the Node
// environment.
//
// Author: Animesh Kumar Dubey

import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    include: ["tests/**/*.test.ts"],
    environment: "node",
  },
});
