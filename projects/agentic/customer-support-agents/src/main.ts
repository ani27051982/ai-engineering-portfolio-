// Author: Animesh Kumar Dubey

/** The API process: `npm start` (compiled) or `npm run dev`. */
import { loadSettings } from "./config.js";
import { buildApp } from "./app.js";
import { buildServer } from "./api/server.js";

const settings = loadSettings();
const app = await buildApp(settings);
const server = buildServer(app);
const meta = app.service.meta();
await server.listen({ port: settings.port, host: settings.host });
app.service.d.log.info("api listening", {
  port: settings.port,
  provider: meta.provider,
  stand_in: meta.stand_in,
  store: meta.store,
  platform: meta.platform,
  events: meta.events,
  ingest_mode: settings.ingestMode,
});

const stopMaintenance = app.service.startMaintenance();
let stopping = false;
for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.on(signal, () => {
    if (stopping) return;
    stopping = true;
    app.service.d.log.info("shutting down", { signal });
    void server
      .close()
      .then(() => stopMaintenance())
      .then(() => app.close())
      .finally(() => process.exit(0));
  });
}
