import { loadSettings } from "./config.js";
import { buildServer } from "./server.js";
import { OrderSystem } from "./system.js";

const settings = loadSettings();
const system = new OrderSystem({ settings });
const app = buildServer(system, { logger: true });

await system.start();
await app.listen({ port: settings.port, host: settings.host });
app.log.info(
  `agent provider: ${system.agent.provider.name} (${system.agent.provider.model}), database: ${settings.dbPath}, transport: ${settings.transport}`,
);

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => {
    void (async () => {
      await app.close();
      await system.stop();
      system.db.close();
      process.exit(0);
    })();
  });
}
