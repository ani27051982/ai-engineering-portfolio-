// Entry point that starts the API, the worker or both, depending on the
// configured role.
//
// Author: Animesh Kumar Dubey

import { tokenCheck } from "./auth.js";
import { checkOpenDoors, loadSettings } from "./config.js";
import { buildProbeServer, buildServer } from "./server.js";
import { OrderSystem } from "./system.js";

const settings = loadSettings();
checkOpenDoors(settings);
const system = await OrderSystem.create({ settings });

// "api" serves the order API only; "worker" runs the relay and consumers behind a probe-only
// server; "all" does both in one process (the default, and what `npm start` runs).
const app =
  settings.role === "worker"
    ? buildProbeServer(system, { logger: true })
    : buildServer(system, { logger: true, authenticate: settings.signIn && tokenCheck(settings.signIn) });
if (settings.role !== "api") await system.start();
await app.listen({ port: settings.port, host: settings.host });
app.log.info(
  `role: ${settings.role}, agent provider: ${system.agent.provider.name} (${system.agent.provider.model}), database: ${
    system.store.kind === "postgres" ? "postgres (DATABASE_URL)" : settings.dbPath
  }, redis: ${settings.redis.url ? "on" : "off"}, transport: ${settings.transport}, sign-in: ${settings.signIn ? "on" : "off, for this computer only"}`,
);

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => {
    void (async () => {
      await app.close();
      await system.close();
      process.exit(0);
    })();
  });
}
