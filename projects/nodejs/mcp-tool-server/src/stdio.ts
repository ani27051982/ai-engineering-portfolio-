/**
 * stdio entrypoint for desktop MCP clients that launch the server as a child process.
 * The client is identified by MCP_API_KEY, checked against the same clients file as HTTP,
 * so scopes, rate limits and the audit log apply unchanged. stdout carries the protocol;
 * everything else goes to stderr.
 */
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { createServices } from './app.js';
import { loadSettings } from './config.js';
import { createKafkajsClients } from './kafka/kafkajs.js';
import { buildMcpServer } from './mcp.js';

const settings = loadSettings();
const kafkaClients = settings.kafka.enabled ? await createKafkajsClients(settings.kafka) : undefined;
const services = createServices(settings, kafkaClients ? { kafkaClients } : {});
const principal = process.env.MCP_API_KEY ? services.registry.authenticate(process.env.MCP_API_KEY) : undefined;
if (!principal) {
  console.error('mcp-tool-server (stdio): MCP_API_KEY is missing or not a registered, enabled client key');
  process.exit(1);
}

services.kafka?.start();
const server = buildMcpServer(services.gateway, principal, 'stdio');
const kafka = services.kafka;
if (kafka) {
  // Flush buffered tool-call events when the client closes the connection.
  server.server.onclose = () => {
    void kafka.close(5000).finally(() => process.exit(0));
  };
}
await server.connect(new StdioServerTransport());
console.error(`mcp-tool-server (stdio) ready for client ${principal.clientId} (llm=${services.llm.provider})`);
