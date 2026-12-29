// Author: Animesh Kumar Dubey

/** HTTP entrypoint: Streamable HTTP MCP at /mcp, plus /health and /metrics. */
import { loadSettings } from './config.js';
import { createHttpApp } from './http.js';
import { createKafkajsClients } from './kafka/kafkajs.js';
import { createPlatformServices } from './platform.js';
import { drainHttp } from './shutdown.js';

const settings = loadSettings();
// kafkajs is only loaded in Kafka mode.
const kafkaClients = settings.kafka.enabled ? await createKafkajsClients(settings.kafka) : undefined;
const services = await createPlatformServices(settings, kafkaClients ? { kafkaClients } : {});
services.kafka?.start();
const allowedHosts = process.env.ALLOWED_HOSTS?.split(',').map((h) => h.trim()).filter(Boolean);
const app = createHttpApp(services, allowedHosts ? { allowedHosts } : {});

const server = app.listen(settings.port, settings.host, () => {
  console.log(
    `mcp-tool-server listening on http://${settings.host}:${settings.port}/mcp ` +
      `(clients=${services.registry ? services.registry.size : 'postgres'}, llm=${services.llm.provider}, ` +
      `audit=${services.auditLog ? settings.auditFile : 'postgres'}` +
      `${services.limiter.backend === 'redis' ? ', rate_limit=redis' : ''}` +
      `${services.kafka ? `, kafka=${settings.kafka.brokers.join(',')}` : ''})`,
  );
});

let stopping = false;
for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => {
    if (stopping) return;
    stopping = true;
    // Stop taking requests and answer the ones in progress (bounded wait), then flush buffered Kafka
    // events (bounded wait) and disconnect.
    void drainHttp(server)
      .then(() => services.kafka?.close(5000))
      .then(() => services.closeStores())
      .catch((err: unknown) => console.error('shutdown error:', err))
      .finally(() => process.exit(0));
  });
}
