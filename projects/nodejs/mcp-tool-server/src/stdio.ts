// Author: Animesh Kumar Dubey

/**
 * stdio entrypoint for desktop MCP clients that launch the server as a child process.
 * The client is identified by MCP_API_KEY, checked against the same clients file as HTTP,
 * so scopes, rate limits and the audit log apply unchanged. stdout carries the protocol;
 * everything else goes to stderr.
 */
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { loadSettings } from './config.js';
import { createKafkajsClients } from './kafka/kafkajs.js';
import { buildMcpServer } from './mcp.js';
import { createPlatformServices } from './platform.js';
import { trackRequests } from './shutdown.js';

const settings = loadSettings();
const kafkaClients = settings.kafka.enabled ? await createKafkajsClients(settings.kafka) : undefined;
// stdout carries the protocol, so platform messages go to stderr.
const services = await createPlatformServices(settings, { ...(kafkaClients ? { kafkaClients } : {}), log: (m) => console.error(m) });
const apiKey = process.env.MCP_API_KEY ?? '';
const principal = apiKey ? await services.auth.authenticate(apiKey) : undefined;
if (!principal) {
  console.error('mcp-tool-server (stdio): MCP_API_KEY is missing or not a registered, enabled client key');
  process.exit(1);
}

services.kafka?.start();
// The key is looked up again for every request: this process can outlive a revoke by days.
const server = buildMcpServer(services.gateway, principal, 'stdio', async () => services.auth.authenticate(apiKey));
const transport = new StdioServerTransport();
await server.connect(transport);
const requestsAnswered = trackRequests(transport);

// The client went away (end of input, a closed pipe) or asked the process to stop: answer what is in
// progress, flush buffered tool-call events, close the stores and exit.
let stopping = false;
const shutdown = (): void => {
  if (stopping) return;
  stopping = true;
  void requestsAnswered()
    .then(() => services.kafka?.close(5000))
    .then(() => services.closeStores())
    .catch((err: unknown) => console.error('shutdown error:', err))
    .finally(() => {
      setTimeout(() => process.exit(0), 1000);
      process.stdout.write('', () => process.exit(0)); // after the last answer left the pipe
    });
};
// The SDK's transport does not watch for the end of its input.
process.stdin.on('end', shutdown).on('close', shutdown);
process.stdout.on('error', shutdown);
process.on('SIGINT', shutdown).on('SIGTERM', shutdown);
server.server.onclose = shutdown;
console.error(`mcp-tool-server (stdio) ready for client ${principal.clientId} (llm=${services.llm.provider})`);
