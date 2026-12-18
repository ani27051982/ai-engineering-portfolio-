// Tests for the API process entry point: it starts the server from the environment on the in-memory
// stores and shuts down cleanly on SIGTERM.
//
// Author: Animesh Kumar Dubey

import { afterEach, expect, it, vi } from "vitest";

const ENV = ["DATABASE_URL", "REDIS_URL", "KAFKA_BOOTSTRAP_SERVERS", "LLM_PROVIDER", "PORT", "HOST", "LOG_LEVEL"];
const saved = Object.fromEntries(ENV.map((k) => [k, process.env[k]]));

afterEach(() => {
  for (const [k, v] of Object.entries(saved)) {
    if (v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
  vi.restoreAllMocks();
});

it("listens on PORT and closes on SIGTERM", async () => {
  for (const k of ["DATABASE_URL", "REDIS_URL", "KAFKA_BOOTSTRAP_SERVERS", "LLM_PROVIDER"]) delete process.env[k];
  Object.assign(process.env, { PORT: "0", HOST: "127.0.0.1", LOG_LEVEL: "silent" });
  const exited = new Promise<number | undefined>((resolve) => {
    vi.spyOn(process, "exit").mockImplementation(((code?: number) => resolve(code)) as typeof process.exit);
  });
  const before = process.listenerCount("SIGTERM");
  await import("../../src/main.js");
  expect(process.listenerCount("SIGTERM")).toBe(before + 1);
  process.emit("SIGTERM");
  process.emit("SIGTERM"); // a second signal while stopping is ignored
  expect(await exited).toBe(0);
  for (const signal of ["SIGINT", "SIGTERM"] as const) {
    const listeners = process.listeners(signal);
    process.removeListener(signal, listeners[listeners.length - 1]!);
  }
});
