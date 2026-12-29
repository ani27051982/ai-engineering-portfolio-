// Tests for the HTTP transport: authentication, scopes, request limits, rate
// limiting and audit chain.
//
// Author: Animesh Kumar Dubey

import { execFile } from 'node:child_process';
import { readFileSync, writeFileSync } from 'node:fs';
import { request } from 'node:http';
import { promisify } from 'node:util';
import { StreamableHTTPError } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { afterEach, describe, expect, it } from 'vitest';
import { connectHttp, makeServices, type FileServices, OPS_KEY, READER_KEY, RETIRED_KEY, resultJson, startHttp, testClients } from './helpers.js';

const run = promisify(execFile);
const INIT = {
  jsonrpc: '2.0',
  id: 1,
  method: 'initialize',
  params: { protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'curl', version: '1' } },
};

let stop: (() => Promise<void>) | undefined;
afterEach(async () => {
  await stop?.();
  stop = undefined;
});

async function serve(services: FileServices = makeServices()) {
  const http = await startHttp(services);
  stop = http.close;
  return { ...http, services };
}

function post(url: string, headers: Record<string, string>, body: unknown = INIT) {
  return fetch(`${url}/mcp`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', accept: 'application/json, text/event-stream', ...headers },
    body: typeof body === 'string' ? body : JSON.stringify(body),
  });
}

describe('HTTP transport and authentication', () => {
  it('reports health with the audit head hash', async () => {
    const { url } = await serve();
    const health = await (await fetch(`${url}/health`)).json();
    expect(health).toMatchObject({ status: 'ok', clients: 3, llm: { provider: 'stub' }, audit: { entries: 0 } });
  });

  it('returns 401 for a missing, malformed, wrong or revoked key without touching MCP', async () => {
    const { url, services } = await serve();
    const cases: Record<string, string>[] = [{}, { authorization: `Basic ${READER_KEY}` }, { authorization: 'Bearer wrong-key-123456' }, { authorization: `Bearer ${RETIRED_KEY}` }];
    for (const headers of cases) {
      const res = await post(url, headers);
      expect(res.status).toBe(401);
      expect(res.headers.get('www-authenticate')).toBe('Bearer realm="mcp"');
      expect(await res.json()).toEqual({ error: 'unauthorized', message: 'Send Authorization: Bearer <api key>' });
    }
    expect(services.audit.entries).toBe(0);
    expect(services.metrics.value('mcp_auth_failures_total', { reason: 'invalid_key' })).toBe(2);
    expect(services.metrics.value('mcp_auth_failures_total', { reason: 'missing_or_malformed' })).toBe(2);
  });

  it('makes the SDK client fail to connect with a wrong key', async () => {
    const { url } = await serve();
    const err = await connectHttp(url, 'not-a-real-key-000').catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StreamableHTTPError);
    expect((err as StreamableHTTPError).code).toBe(401);
  });

  it('serves scoped tool lists and denies out-of-scope calls over HTTP', async () => {
    const { url } = await serve();
    const reader = await connectHttp(url, READER_KEY);
    expect((await reader.listTools()).tools).toHaveLength(3);
    const denied = await reader.callTool({ name: 'create_incident_ticket', arguments: {} });
    expect(denied.isError).toBe(true);
    expect(resultJson(denied).error).toBe('tool_not_available');
    const ops = await connectHttp(url, OPS_KEY);
    expect((await ops.listTools()).tools).toHaveLength(5);
    await Promise.all([reader.close(), ops.close()]);
  });

  it('rejects GET, oversized bodies and foreign Host headers', async () => {
    const { url } = await serve(makeServices({ settings: { maxRequestBytes: '1kb' } }));
    const get = await fetch(`${url}/mcp`, { headers: { authorization: `Bearer ${READER_KEY}` } });
    expect(get.status).toBe(405);
    const big = await post(url, { authorization: `Bearer ${READER_KEY}` }, { ...INIT, padding: 'x'.repeat(2048) });
    expect(big.status).toBe(413);
    const status = await new Promise<number>((resolve, reject) => {
      const req = request(
        `${url}/mcp`,
        { method: 'POST', headers: { host: 'attacker.example', authorization: `Bearer ${READER_KEY}` } },
        (res) => resolve(res.statusCode ?? 0),
      );
      req.on('error', reject);
      req.end('{}');
    });
    expect(status).toBe(403);
  });
});

describe('rate limiting over HTTP', () => {
  it('returns a rate_limited tool error with a retry delay once the bucket is empty', async () => {
    const clients = testClients({ reader: { rateLimit: { capacity: 3, refillPerSecond: 0.01 } } });
    const { url, services } = await serve(makeServices({ clients }));
    const reader = await connectHttp(url, READER_KEY);
    await reader.listTools();
    const results = [];
    for (let i = 0; i < 4; i++) {
      results.push(await reader.callTool({ name: 'get_service_status', arguments: { service: 'tracking-web' } }));
    }
    expect(results.slice(0, 3).every((r) => !r.isError)).toBe(true);
    const limited = resultJson(results[3]!);
    expect(limited).toMatchObject({ error: 'rate_limited', limit: { scope: 'client', capacity: 3 } });
    expect(limited.retry_after_ms).toBeGreaterThan(90_000);
    expect(services.metrics.value('mcp_tool_calls_total', { client: 'reader', tool: 'get_service_status', outcome: 'rate_limited' })).toBe(1);
    await reader.close();
  });
});

describe('audit chain end to end', () => {
  it('records every call over HTTP, verifies, and the CLI detects tampering', async () => {
    const { url, services } = await serve();
    const ops = await connectHttp(url, OPS_KEY);
    await ops.listTools();
    await ops.callTool({ name: 'search_runbooks', arguments: { query: 'queue backlog' } });
    await ops.callTool({ name: 'get_service_status', arguments: { service: 'nope' } });
    await ops.callTool({ name: 'summarize_incident', arguments: { incident_id: 'INC-2042' } });
    await ops.close();

    const path = services.audit.path;
    const entries = readFileSync(path, 'utf8').trimEnd().split('\n').map((l) => JSON.parse(l));
    expect(entries.map((e) => [e.client_id, e.transport, e.tool, e.outcome])).toEqual([
      ['ops', 'http', 'search_runbooks', 'ok'],
      ['ops', 'http', 'get_service_status', 'invalid'],
      ['ops', 'http', 'summarize_incident', 'ok'],
    ]);

    const metrics = await (await fetch(`${url}/metrics`)).text();
    expect(metrics).toContain('mcp_tool_calls_total{client="ops",outcome="invalid",tool="get_service_status"} 1');
    expect(metrics).toContain('mcp_audit_entries 3');

    const ok = await run('node_modules/.bin/tsx', ['scripts/verify-audit.ts', path]);
    expect(ok.stdout).toBe(`OK: 3 entries, chain intact, head ${entries[2].hash}\n`);

    writeFileSync(path, readFileSync(path, 'utf8').replace('"outcome":"invalid"', '"outcome":"ok"'));
    const bad = await run('node_modules/.bin/tsx', ['scripts/verify-audit.ts', path]).catch((e: { code: number; stdout: string }) => e);
    expect((bad as { code: number }).code).toBe(1);
    expect((bad as { stdout: string }).stdout).toBe(
      'TAMPERED: line 2: hash does not match the entry contents (1 entries verified before it)\n',
    );
  });

  it('names the client of a valid key in a header, and nobody without one', async () => {
    const { url } = await serve();
    expect((await post(url, { authorization: `Bearer ${READER_KEY}` })).headers.get('x-mcp-client')).toBe('reader');
    expect((await post(url, { authorization: `Bearer ${RETIRED_KEY}` })).headers.get('x-mcp-client')).toBeNull();
  });

  it('tells a caller of /health that a store is down, but not where it is', async () => {
    const services = makeServices();
    services.auth.count = () => Promise.reject(new Error('connect ECONNREFUSED 10.1.2.3:5432'));
    const { url } = await serve(services);
    const res = await fetch(`${url}/health`);
    expect(res.status).toBe(503);
    expect(await res.text()).toBe('{"status":"unavailable","error":"the audit log or the clients cannot be read; see the server log"}');
  });
});
