// Author: Animesh Kumar Dubey

/** The read-only admin API that the web UI reads: off by default, its own key, nothing it can change. */
import { writeFileSync, readFileSync } from 'node:fs';
import { afterEach, describe, expect, it } from 'vitest';
import { hashKey } from '../src/clients.js';
import { loadSettings } from '../src/config.js';
import { RateLimiter } from '../src/rateLimit.js';
import { makeServices, OPS_KEY, principalFor, READER_KEY, startHttp, testClients, type FileServices } from './helpers.js';

const ADMIN_KEY = 'test-admin-key-0009';

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const json = async (res: Promise<Response>): Promise<any> => (await res).json();

let stop: (() => Promise<void>) | undefined;
afterEach(async () => {
  await stop?.();
  stop = undefined;
});

async function serve(services: FileServices = makeServices({ settings: { adminKeySha256: hashKey(ADMIN_KEY) } })) {
  const http = await startHttp(services);
  stop = http.close;
  const get = (path: string, key: string | null = ADMIN_KEY) =>
    fetch(`${http.url}${path}`, { headers: key ? { authorization: `Bearer ${key}` } : {} });
  return { ...http, services, get };
}

describe('admin API settings', () => {
  it('reads ADMIN_KEY_SHA256 as a digest and refuses a plaintext key', () => {
    expect(loadSettings({}).adminKeySha256).toBeUndefined();
    const digest = hashKey(ADMIN_KEY);
    expect(loadSettings({ ADMIN_KEY_SHA256: digest.toUpperCase() }).adminKeySha256).toBe(digest);
    expect(() => loadSettings({ ADMIN_KEY_SHA256: ADMIN_KEY })).toThrow(/SHA-256 hex digest/);
  });
});

describe('admin API authentication', () => {
  it('does not exist when no admin key is configured', async () => {
    const { get } = await serve(makeServices());
    expect((await get('/admin/clients')).status).toBe(404);
  });

  it('answers 401 to no key, a wrong key and a client key, and counts the failures', async () => {
    const { get, services } = await serve();
    for (const key of [null, 'not-the-admin-key-1', READER_KEY, OPS_KEY]) {
      const res = await get('/admin/clients', key);
      expect(res.status).toBe(401);
      expect(res.headers.get('www-authenticate')).toBe('Bearer realm="mcp-admin"');
    }
    expect(services.metrics.value('mcp_admin_auth_failures_total', {})).toBe(4);
  });

  it('the admin key is not a client key: /mcp still answers 401 to it', async () => {
    const { url } = await serve();
    const res = await fetch(`${url}/mcp`, { method: 'POST', headers: { authorization: `Bearer ${ADMIN_KEY}`, 'content-type': 'application/json' }, body: '{}' });
    expect(res.status).toBe(401);
  });

  it('only reads: POST to an admin path is 404 and responses are not cacheable', async () => {
    const { url, get } = await serve();
    const res = await fetch(`${url}/admin/clients`, { method: 'POST', headers: { authorization: `Bearer ${ADMIN_KEY}` } });
    expect(res.status).toBe(404);
    expect((await get('/admin/clients')).headers.get('cache-control')).toBe('no-store');
  });
});

describe('admin API listings', () => {
  it('/admin/clients lists every client with scopes, effective limits and the tools it can call, without key digests', async () => {
    const services = makeServices({
      settings: { adminKeySha256: hashKey(ADMIN_KEY) },
      clients: testClients({ ops: { rateLimit: { capacity: 20, refillPerSecond: 2 }, toolRateLimits: { summarize_incident: { capacity: 3, refillPerSecond: 0.05 } } } }),
    });
    const { get } = await serve(services);
    const body = await json(get('/admin/clients'));
    expect(body.backend).toBe('file');
    expect(body.clients.map((c: { id: string }) => c.id)).toEqual(['reader', 'ops', 'retired']);
    const [reader, ops, retired] = body.clients;
    expect(reader).toMatchObject({
      scopes: ['runbooks:read', 'status:read', 'metrics:read'],
      allowed_tools: null,
      disabled: false,
      rate_limit: { capacity: 20, refill_per_sec: 2, source: 'default' },
      tools: ['search_runbooks', 'get_service_status', 'query_metrics'],
    });
    expect(ops.rate_limit.source).toBe('client');
    expect(ops.tool_rate_limits).toEqual({ summarize_incident: { capacity: 3, refill_per_sec: 0.05 } });
    expect(ops.tools).toHaveLength(5);
    expect(retired).toMatchObject({ disabled: true, tools: [] });
    expect(JSON.stringify(body)).not.toContain(hashKey(READER_KEY));
  });

  it('/admin/tools returns the catalog with scope, JSON Schemas, redacted fields and the clients allowed to call each tool', async () => {
    const { get } = await serve();
    const { tools } = await json(get('/admin/tools'));
    expect(tools.map((t: { name: string }) => t.name)).toEqual([
      'search_runbooks',
      'get_service_status',
      'query_metrics',
      'create_incident_ticket',
      'summarize_incident',
    ]);
    const ticket = tools.find((t: { name: string }) => t.name === 'create_incident_ticket');
    expect(ticket).toMatchObject({ scope: 'incidents:write', sensitive_fields: ['reporter_email'], clients: ['ops'] });
    expect(ticket.input_schema).toMatchObject({ type: 'object', additionalProperties: false });
    expect(Object.keys(ticket.input_schema.properties)).toContain('dry_run');
    const status = tools.find((t: { name: string }) => t.name === 'get_service_status');
    expect(status.clients).toEqual(['reader', 'ops']);
    expect(status.output_schema).toMatchObject({ type: 'object' });
  });

  it('/admin/audit returns the newest entries first and /admin/audit/verify checks the whole chain', async () => {
    const { get, services } = await serve();
    const reader = principalFor(services, 'reader');
    await services.gateway.call(reader, 'test', 'get_service_status', { service: 'billing-worker' });
    await services.gateway.call(reader, 'test', 'create_incident_ticket', { service: 'billing-worker' });
    await services.gateway.call(reader, 'test', 'query_metrics', { service: 'billing-worker', metric: 'nope' });

    const page = await json(get('/admin/audit?limit=2'));
    expect(page).toMatchObject({ backend: 'file', chain_length: 3 });
    expect(page.head_hash).toMatch(/^[0-9a-f]{64}$/);
    expect(page.entries.map((e: { seq: number }) => e.seq)).toEqual([3, 2]);
    expect(page.entries[0]).toMatchObject({ client_id: 'reader', tool: 'query_metrics', outcome: 'invalid' });
    expect(page.entries[1]).toMatchObject({ tool: 'create_incident_ticket', outcome: 'denied', reason: 'missing_scope' });
    expect(page.entries[0].hash).toBe(page.head_hash);
    expect(page.entries[0].prev_hash).toBe(page.entries[1].hash);
    expect((await json(get('/admin/audit'))).entries).toHaveLength(3);
    const verify = await json(get('/admin/audit/verify'));
    expect(verify).toMatchObject({ backend: 'file', ok: true, entries: 3, head_hash: page.head_hash });
    expect(verify.duration_ms).toBeGreaterThanOrEqual(0);
  });

  it('/admin/audit rejects a limit outside 1 to 500', async () => {
    const { get } = await serve();
    for (const q of ['0', '501', 'abc', '2.5']) expect((await get(`/admin/audit?limit=${q}`)).status).toBe(400);
  });

  it('/admin/audit/verify reports the first entry that does not fit after the file is edited', async () => {
    const { get, services } = await serve();
    const reader = principalFor(services, 'reader');
    for (let i = 0; i < 3; i++) await services.gateway.call(reader, 'test', 'get_service_status', { service: 'billing-worker' });
    const lines = readFileSync(services.auditLog.path, 'utf8').trimEnd().split('\n');
    lines[1] = lines[1]!.replace('"outcome":"ok"', '"outcome":"denied"');
    writeFileSync(services.auditLog.path, `${lines.join('\n')}\n`);
    const verify = await json(get('/admin/audit/verify'));
    expect(verify).toMatchObject({ ok: false, entries: 1, error: { position: 2, reason: 'hash does not match the entry contents' } });
  });

  it('/admin/rate-limits shows full buckets before any call and the level after calls, per client and per tool', async () => {
    let now = 1_000_000;
    const clock = () => now;
    const clients = testClients({ ops: { rateLimit: { capacity: 4, refillPerSecond: 1 }, toolRateLimits: { summarize_incident: { capacity: 2, refillPerSecond: 0.5 } } } });
    const services = makeServices({ settings: { adminKeySha256: hashKey(ADMIN_KEY) }, clients, limiter: new RateLimiter({ capacity: 20, refillPerSecond: 2 }, clock) });
    const { get } = await serve(services);

    const before = await json(get('/admin/rate-limits'));
    expect(before.backend).toBe('memory');
    expect(before.defaults).toEqual({ capacity: 20, refill_per_sec: 2 });
    const opsBefore = before.clients.find((c: { client_id: string }) => c.client_id === 'ops');
    expect(opsBefore.buckets).toEqual([
      { scope: 'client', capacity: 4, refill_per_sec: 1, tokens: 4 },
      { scope: 'tool', tool: 'summarize_incident', capacity: 2, refill_per_sec: 0.5, tokens: 2 },
    ]);

    const ops = principalFor(services, 'ops');
    await services.gateway.call(ops, 'test', 'summarize_incident', { incident_id: 'INC-2042' });
    await services.gateway.call(ops, 'test', 'summarize_incident', { incident_id: 'INC-2042' });
    const after = await json(get('/admin/rate-limits'));
    const opsAfter = after.clients.find((c: { client_id: string }) => c.client_id === 'ops');
    expect(opsAfter.buckets.map((b: { tokens: number }) => b.tokens)).toEqual([2, 0]);

    now += 1000; // one second refills one client token and half a tool token
    const later = await json(get('/admin/rate-limits'));
    expect(later.clients.find((c: { client_id: string }) => c.client_id === 'ops').buckets.map((b: { tokens: number }) => b.tokens)).toEqual([3, 0.5]);
    expect(later.clients.find((c: { client_id: string }) => c.client_id === 'retired')).toMatchObject({ disabled: true });
  });

  it('answers 503 with the reason when a store the listing needs fails', async () => {
    const services = makeServices({ settings: { adminKeySha256: hashKey(ADMIN_KEY) } });
    services.auth.list = () => Promise.reject(new Error('connection refused'));
    const { get } = await serve(services);
    const res = await get('/admin/clients');
    expect(res.status).toBe(503);
    expect(await res.json()).toEqual({ error: 'unavailable', message: 'connection refused' });
  });
});
