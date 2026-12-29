// Tests for stopping: calls in progress are answered and audited before the HTTP
// server or the stdio process exits, and a revoked key loses an open connection.
//
// Author: Animesh Kumar Dubey

import { spawn, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { Agent, createServer, request, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { afterEach, describe, expect, it } from 'vitest';
import { verifyAuditFile } from '../src/audit.js';
import { buildMcpServer } from '../src/mcp.js';
import { drainHttp, trackRequests } from '../src/shutdown.js';
import { makeServices, principalFor, tempDir } from './helpers.js';

const OPS_KEY = 'mcp_nRYh79y58_HVsxrxU8_4cVN1IW_h2zPerR3VJYQlgFA'; // the demo key in config/clients.json
const rpc = (id: number, method: string, params: unknown = {}) => ({ jsonrpc: '2.0', id, method, params });
const SUMMARY = rpc(2, 'tools/call', { name: 'summarize_incident', arguments: { incident_id: 'INC-2042' } });

const cleanup: (() => unknown)[] = [];
afterEach(async () => {
  for (const fn of cleanup.splice(0)) await fn();
});

/** A model API that answers after a while with a valid summary. */
async function slowModel(ms: number): Promise<{ url: string; asked: Promise<unknown> }> {
  const summary = { impact: 'Invoices are late.', timeline: [{ at: '08:40 UTC', event: 'alert' }], suspected_cause: 'A slow query.', next_steps: ['Add the index.'] };
  const server = createServer((_req, res) => {
    setTimeout(() => res.setHeader('content-type', 'application/json').end(JSON.stringify({ choices: [{ message: { content: JSON.stringify(summary) } }] })), ms);
  });
  const asked = once(server, 'request');
  cleanup.push(() => server.close());
  return { url: `http://127.0.0.1:${await listen(server)}`, asked };
}

async function listen(server: Server): Promise<number> {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return (server.address() as AddressInfo).port;
}

function start(file: string, env: Record<string, string>): { child: ChildProcess; output: () => string; exited: Promise<number | null> } {
  const child = spawn(process.execPath, ['--import', 'tsx', file], { env: { PATH: process.env.PATH ?? '', ...env }, stdio: 'pipe' });
  let text = '';
  for (const stream of [child.stdout, child.stderr]) stream!.on('data', (d: Buffer) => (text += d.toString()));
  cleanup.push(() => child.kill('SIGKILL'));
  return { child, output: () => text, exited: once(child, 'exit').then(([code]) => code as number | null) };
}

async function shows(output: () => string, text: string): Promise<void> {
  for (let i = 0; i < 200 && !output().includes(text); i++) await new Promise((r) => setTimeout(r, 50));
  expect(output()).toContain(text);
}

describe('stopping the HTTP server', () => {
  it('answers and audits the call in progress on SIGTERM, then exits', async () => {
    const model = await slowModel(1500);
    const audit = join(tempDir(), 'audit.jsonl');
    const probe = createServer();
    const port = await listen(probe);
    probe.close();
    const server = start('src/main.ts', { PORT: String(port), AUDIT_LOG_FILE: audit, OPENAI_API_KEY: 'test', OPENAI_BASE_URL: model.url });
    await shows(server.output, 'listening on');
    const answer = fetch(`http://127.0.0.1:${port}/mcp`, {
      method: 'POST',
      headers: { authorization: `Bearer ${OPS_KEY}`, 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
      body: JSON.stringify(SUMMARY),
    });
    await model.asked;
    server.child.kill('SIGTERM');
    const res = await answer;
    expect(res.status).toBe(200);
    expect(await res.text()).toContain('Invoices are late.');
    expect(await server.exited).toBe(0);
    expect(verifyAuditFile(audit)).toMatchObject({ ok: true, entries: 1 });
  }, 30_000);

  it('cuts connections that are still open after the limit', async () => {
    const server = createServer(() => undefined); // never answers
    const port = await listen(server);
    const answer = fetch(`http://127.0.0.1:${port}/`).catch(() => 'cut');
    await once(server, 'request');
    const started = Date.now();
    await drainHttp(server, 200);
    expect(await answer).toBe('cut');
    expect(Date.now() - started).toBeLessThan(5_000);
  });
});

describe('stopping while clients keep their connections busy', () => {
  it('answers what still arrives with Connection: close and ends soon', async () => {
    const server = createServer((_req, res) => void setTimeout(() => res.end('ok'), 100));
    const port = await listen(server);
    let stopping = false;
    let late = 0;
    const failures: string[] = [];
    const busyClient = async (): Promise<void> => {
      const agent = new Agent({ keepAlive: true, maxSockets: 1 });
      for (;;) {
        const code = await new Promise<string | undefined>((resolve) => {
          if (stopping) late += 1;
          request({ port, agent, method: 'POST' }, (res) => void res.resume().on('end', () => resolve(undefined)))
            .on('error', (err: NodeJS.ErrnoException) => resolve(err.code))
            .end('x');
        });
        if (code === 'ECONNREFUSED') return;
        if (code) failures.push(code);
      }
    };
    const clients = Array.from({ length: 5 }, busyClient);
    await new Promise((r) => setTimeout(r, 300));
    stopping = true;
    const started = Date.now();
    await drainHttp(server, 3_000);
    expect(Date.now() - started).toBeLessThan(2_000);
    await Promise.all(clients);
    expect(failures).toEqual([]);
    expect(late).toBeLessThanOrEqual(10); // each client: one more answer, then a refused connection
  });
});

describe('stopping the stdio server', () => {
  // A Redis that is not there: its reconnecting client keeps a process alive until it is closed.
  const base = { MCP_API_KEY: OPS_KEY, REDIS_URL: 'redis://127.0.0.1:1/0' };
  const INIT = rpc(1, 'initialize', { protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'test', version: '1' } });

  it.each(['end of input', 'SIGTERM'])('answers what was asked and exits on %s', async (how) => {
    const model = await slowModel(1000);
    const audit = join(tempDir(), 'audit.jsonl');
    const server = start('src/stdio.ts', { ...base, AUDIT_LOG_FILE: audit, OPENAI_API_KEY: 'test', OPENAI_BASE_URL: model.url });
    server.child.stdin!.write([INIT, { jsonrpc: '2.0', method: 'notifications/initialized' }, SUMMARY].map((m) => `${JSON.stringify(m)}\n`).join(''));
    await model.asked;
    if (how === 'SIGTERM') server.child.kill('SIGTERM');
    else server.child.stdin!.end();
    expect(await server.exited).toBe(0);
    expect(server.output()).toContain('Invoices are late.');
    expect(verifyAuditFile(audit)).toMatchObject({ ok: true, entries: 1 });
  }, 30_000);
});

describe('a long-lived connection', () => {
  async function connect(recheck?: () => Promise<ReturnType<typeof principalFor> | undefined>) {
    const services = makeServices();
    const server = buildMcpServer(services.gateway, principalFor(services, 'ops'), 'stdio', recheck);
    const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
    await server.connect(serverSide);
    const client = new Client({ name: 'test-client', version: '1.0.0' });
    await client.connect(clientSide);
    return { client, services, serverSide };
  }

  it('loses its tools, runbooks and prompt when the key is revoked', async () => {
    let revoked = false;
    const { client, services } = await connect(async () => (revoked ? undefined : principalFor(makeServices(), 'ops')));
    const status = () => client.callTool({ name: 'get_service_status', arguments: { service: 'billing-worker' } });
    const others = [
      () => client.listTools(),
      () => client.listResources(),
      () => client.readResource({ uri: 'runbook://rb-high-latency' }),
      () => client.getPrompt({ name: 'incident_review', arguments: { incident_id: 'INC-2041' } }),
    ];
    expect((await status()).isError).toBeUndefined();
    for (const request of others) await expect(request()).resolves.toBeDefined();
    revoked = true;
    for (const request of [status, ...others]) await expect(request()).rejects.toThrow(/revoked/);
    expect(services.audit.entries).toBe(1);
  });

  it('reports when every request was answered, without waiting for a cancelled one', async () => {
    const { serverSide } = await connect();
    const done = trackRequests(serverSide);
    await done(); // nothing open
    serverSide.onmessage!(rpc(91, 'tools/list') as never);
    serverSide.onmessage!(rpc(92, 'tools/list') as never);
    await done();
    const slow = trackRequests({ start: async () => undefined, close: async () => undefined, send: async () => undefined });
    await slow();
    const started = Date.now();
    const silent = { start: async () => undefined, close: async () => undefined, send: async () => undefined, onmessage: () => undefined };
    const wait = trackRequests(silent);
    (silent.onmessage as (m: unknown) => void)(rpc(1, 'tools/call'));
    await wait(100); // never answered: the limit ends the wait
    expect(Date.now() - started).toBeGreaterThanOrEqual(90);
    (silent.onmessage as (m: unknown) => void)({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 1 } });
    await wait();
  });
});
