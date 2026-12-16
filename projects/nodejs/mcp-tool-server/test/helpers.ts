import { mkdtempSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import { createServices, type ServiceOverrides, type Services } from '../src/app.js';
import { hashKey, type ClientConfig } from '../src/clients.js';
import { loadSettings, type Settings } from '../src/config.js';
import { createHttpApp } from '../src/http.js';
import { loadKafkaSettings } from '../src/kafka/config.js';
import type { KafkaClients } from '../src/kafka/types.js';
import { StubClient } from '../src/llm/stub.js';
import { buildMcpServer } from '../src/mcp.js';

export const READER_KEY = 'test-reader-key-0001';
export const OPS_KEY = 'test-ops-key-0002';
export const RETIRED_KEY = 'test-retired-key-0003';

export function testClients(overrides: Partial<Record<string, Partial<ClientConfig>>> = {}): ClientConfig[] {
  const base: ClientConfig[] = [
    {
      id: 'reader',
      description: '',
      keySha256: hashKey(READER_KEY),
      scopes: ['runbooks:read', 'status:read', 'metrics:read'],
      disabled: false,
      toolRateLimits: {},
    },
    {
      id: 'ops',
      description: '',
      keySha256: hashKey(OPS_KEY),
      scopes: ['runbooks:read', 'status:read', 'metrics:read', 'incidents:read', 'incidents:write'],
      disabled: false,
      toolRateLimits: {},
    },
    {
      id: 'retired',
      description: '',
      keySha256: hashKey(RETIRED_KEY),
      scopes: ['status:read'],
      disabled: true,
      toolRateLimits: {},
    },
  ];
  return base.map((c) => ({ ...c, ...overrides[c.id] }));
}

export function tempDir(): string {
  return mkdtempSync(join(tmpdir(), 'mcp-tool-server-'));
}

export function makeServices(
  opts: { settings?: Partial<Settings>; clients?: ClientConfig[] } & Omit<ServiceOverrides, 'clients'> = {},
): Services {
  const settings: Settings = {
    ...loadSettings({}),
    auditFile: join(tempDir(), 'audit.jsonl'),
    ...opts.settings,
  };
  return createServices(settings, {
    clients: opts.clients ?? testClients(),
    llm: opts.llm ?? new StubClient(),
    ...(opts.clock ? { clock: opts.clock } : {}),
    ...(opts.kafkaClients ? { kafkaClients: opts.kafkaClients } : {}),
    ...(opts.kafkaStatusGroup ? { kafkaStatusGroup: opts.kafkaStatusGroup } : {}),
  });
}

export function principalFor(services: Services, id: string) {
  const key = { reader: READER_KEY, ops: OPS_KEY }[id];
  const p = key ? services.registry.authenticate(key) : undefined;
  if (!p) throw new Error(`no principal ${id}`);
  return p;
}


/** An SDK Client connected to a server for one principal over an in-memory transport pair. */
export async function connectInMemory(services: Services, clientId: string): Promise<Client> {
  const server = buildMcpServer(services.gateway, principalFor(services, clientId), 'memory');
  const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
  await server.connect(serverSide);
  const client = new Client({ name: 'test-client', version: '1.0.0' });
  await client.connect(clientSide);
  return client;
}

export async function startHttp(services: Services): Promise<{ url: string; close: () => Promise<void> }> {
  const app = createHttpApp(services);
  const server = app.listen(0, '127.0.0.1');
  await new Promise<void>((resolve) => server.once('listening', () => resolve()));
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}`,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}

export async function connectHttp(baseUrl: string, key: string): Promise<Client> {
  const transport = new StreamableHTTPClientTransport(new URL(`${baseUrl}/mcp`), {
    requestInit: { headers: { Authorization: `Bearer ${key}` } },
  });
  const client = new Client({ name: 'test-http-client', version: '1.0.0' });
  await client.connect(transport);
  return client;
}

/** Parses the JSON text of a tool result (success or error). */
export function resultJson(result: CallToolResult | Record<string, unknown>): Record<string, any> {
  const content = (result as CallToolResult).content;
  const first = content[0];
  if (!first || first.type !== 'text') throw new Error('expected text content');
  return JSON.parse(first.text) as Record<string, any>;
}

/** Services in Kafka mode on the in-memory broker, with small buffers for tests. */
export function makeKafkaServices(
  kafka: KafkaClients,
  env: Record<string, string> = {},
  opts: Omit<Parameters<typeof makeServices>[0] & object, 'kafkaClients' | 'settings'> = {},
): Services {
  return makeServices({
    ...opts,
    settings: { kafka: loadKafkaSettings({ KAFKA_ENABLED: 'true', ...env }) },
    kafkaClients: kafka,
    kafkaStatusGroup: opts.kafkaStatusGroup ?? 'status-test',
  });
}
