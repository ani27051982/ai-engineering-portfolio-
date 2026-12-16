/** HTTP entrypoint: Streamable HTTP MCP at /mcp, plus /health and /metrics. */
import { createServices } from './app.js';
import { loadSettings } from './config.js';
import { createHttpApp } from './http.js';
import { createKafkajsClients } from './kafka/kafkajs.js';

const settings = loadSettings();
// kafkajs is only loaded in Kafka mode.
const kafkaClients = settings.kafka.enabled ? await createKafkajsClients(settings.kafka) : undefined;
const services = createServices(settings, kafkaClients ? { kafkaClients } : {});
services.kafka?.start();
const allowedHosts = process.env.ALLOWED_HOSTS?.split(',').map((h) => h.trim()).filter(Boolean);
const app = createHttpApp(services, allowedHosts ? { allowedHosts } : {});

const server = app.listen(settings.port, settings.host, () => {
  console.log(
    `mcp-tool-server listening on http://${settings.host}:${settings.port}/mcp ` +
      `(clients=${services.registry.size}, llm=${services.llm.provider}, audit=${settings.auditFile}` +
      `${services.kafka ? `, kafka=${settings.kafka.brokers.join(',')}` : ''})`,
  );
});

let stopping = false;
for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => {
    if (stopping) return;
    stopping = true;
    // Stop taking requests, then flush buffered Kafka events (bounded wait) and disconnect.
    server.close(() => {
      void (services.kafka?.close(5000) ?? Promise.resolve()).finally(() => process.exit(0));
    });
    server.closeAllConnections();
  });
}
