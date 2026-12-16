/** HTTP entrypoint: Streamable HTTP MCP at /mcp, plus /health and /metrics. */
import { createServices } from './app.js';
import { loadSettings } from './config.js';
import { createHttpApp } from './http.js';

const settings = loadSettings();
const services = createServices(settings);
const allowedHosts = process.env.ALLOWED_HOSTS?.split(',').map((h) => h.trim()).filter(Boolean);
const app = createHttpApp(services, allowedHosts ? { allowedHosts } : {});

const server = app.listen(settings.port, settings.host, () => {
  console.log(
    `mcp-tool-server listening on http://${settings.host}:${settings.port}/mcp ` +
      `(clients=${services.registry.size}, llm=${services.llm.provider}, audit=${settings.auditFile})`,
  );
});

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => server.close(() => process.exit(0)));
}
