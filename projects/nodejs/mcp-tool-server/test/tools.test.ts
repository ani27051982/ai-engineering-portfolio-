// Tests for the MCP tools: scoped listing, read tools, validation, tickets,
// summaries and output caps.
//
// Author: Animesh Kumar Dubey

import { readFileSync } from 'node:fs';
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import { describe, expect, it } from 'vitest';
import type { LlmClient } from '../src/llm/adapter.js';
import { connectInMemory, makeServices, resultJson, testClients } from './helpers.js';

async function call(clientId: string, name: string, args: Record<string, unknown>, services = makeServices()) {
  const client = await connectInMemory(services, clientId);
  await client.listTools();
  const result = (await client.callTool({ name, arguments: args })) as CallToolResult;
  await client.close();
  return { result, json: resultJson(result), services };
}

function auditEntries(services: ReturnType<typeof makeServices>) {
  return readFileSync(services.audit.path, 'utf8').trimEnd().split('\n').map((l) => JSON.parse(l));
}

describe('tool listing and scopes', () => {
  it('lists only the tools a client has scopes for', async () => {
    const services = makeServices();
    const reader = await connectInMemory(services, 'reader');
    const ops = await connectInMemory(services, 'ops');
    expect((await reader.listTools()).tools.map((t) => t.name)).toEqual(['search_runbooks', 'get_service_status', 'query_metrics']);
    expect((await ops.listTools()).tools.map((t) => t.name)).toEqual([
      'search_runbooks',
      'get_service_status',
      'query_metrics',
      'create_incident_ticket',
      'summarize_incident',
    ]);
  });

  it('narrows the listing further with an allowedTools list', async () => {
    const services = makeServices({ clients: testClients({ ops: { allowedTools: ['get_service_status', 'summarize_incident'] } }) });
    const ops = await connectInMemory(services, 'ops');
    expect((await ops.listTools()).tools.map((t) => t.name)).toEqual(['get_service_status', 'summarize_incident']);
    const { json } = await call('ops', 'search_runbooks', { query: 'latency' }, services);
    expect(json.error).toBe('tool_not_available');
  });

  it('publishes JSON Schemas derived from the zod limits', async () => {
    const ops = await connectInMemory(makeServices(), 'ops');
    const tools = (await ops.listTools()).tools;
    const search = tools.find((t) => t.name === 'search_runbooks')!;
    expect(search.inputSchema).toMatchObject({
      type: 'object',
      additionalProperties: false,
      required: ['query'],
      properties: { query: { maxLength: 200, minLength: 2 }, limit: { maximum: 10, default: 5 } },
    });
    const ticket = tools.find((t) => t.name === 'create_incident_ticket')!;
    expect((ticket.inputSchema.properties as any).dry_run.default).toBe(true);
    expect(ticket.annotations?.readOnlyHint).toBe(false);
    expect(search.outputSchema?.type).toBe('object');
  });

  it('answers hidden and unknown tools the same way and audits them as denied', async () => {
    const services = makeServices();
    const hidden = await call('reader', 'create_incident_ticket', { service: 'route-planner' }, services);
    const unknown = await call('reader', 'drop_database', {}, services);
    expect(hidden.result.isError).toBe(true);
    expect(hidden.json).toEqual({ error: 'tool_not_available', message: 'Tool not available: create_incident_ticket' });
    expect(unknown.json.error).toBe('tool_not_available');
    expect(auditEntries(services).map((e) => [e.outcome, e.reason])).toEqual([
      ['denied', 'missing_scope'],
      ['denied', 'unknown_tool'],
    ]);
  });
});

describe('calls to tools the client cannot use', () => {
  it('are rate limited by the client bucket, without a hint that a hidden tool exists', async () => {
    const services = makeServices({
      clients: testClients({
        reader: { rateLimit: { capacity: 3, refillPerSecond: 0.001 }, toolRateLimits: { create_incident_ticket: { capacity: 1, refillPerSecond: 0.001 } } },
      }),
    });
    const codes: string[] = [];
    for (const tool of ['create_incident_ticket', 'create_incident_ticket', 'constructor', 'create_incident_ticket', 'nope']) {
      const { json } = await call('reader', tool, {}, services);
      codes.push(json.error);
      if (json.limit) expect(json.limit.scope).toBe('client');
    }
    expect(codes).toEqual(['tool_not_available', 'tool_not_available', 'tool_not_available', 'rate_limited', 'rate_limited']);
  });

  it('are audited without the arguments any tool marks sensitive', async () => {
    const services = makeServices();
    await call('ops', 'create_incident_tickets', { reporter_email: 'jane.doe@corp.example', title: 'x' }, services);
    expect(auditEntries(services)[0].args).toEqual({ reporter_email: '[REDACTED]', title: 'x' });
  });

  it('are audited under a name that every store can hold', async () => {
    const services = makeServices();
    await call('reader', `${'a'.repeat(99)}\u{1F600}`, {}, services);
    await call('reader', 'x\u0000y', {}, services);
    expect(auditEntries(services).map((e) => e.tool)).toEqual([`${'a'.repeat(99)}\uFFFD`, 'x\uFFFDy']);
  });
});

describe('read tools', () => {
  it('search_runbooks ranks by title, tag and body matches', async () => {
    const { json, result } = await call('reader', 'search_runbooks', { query: 'latency rollback' });
    expect(result.structuredContent).toEqual(json);
    expect(json.results.map((r: any) => [r.id, r.score])).toEqual([
      ['rb-high-latency', 7],
      ['rb-deploy-rollback', 4],
    ]);
    expect(json.results[0].uri).toBe('runbook://rb-high-latency');
  });

  it('search_runbooks filters by service', async () => {
    const { json } = await call('reader', 'search_runbooks', { query: 'latency rollback', service: 'billing-worker' });
    expect(json.results.map((r: any) => r.id)).toEqual(['rb-deploy-rollback']);
  });

  it('get_service_status returns the synthetic status', async () => {
    const { json } = await call('reader', 'get_service_status', { service: 'billing-worker' });
    expect(json).toMatchObject({ status: 'degraded', version: '3.4.5', open_incidents: ['INC-2042'] });
  });

  it('query_metrics returns a deterministic series with consistent stats', async () => {
    const services = makeServices();
    const a = await call('reader', 'query_metrics', { service: 'route-planner', metric: 'latency_p95_ms' }, services);
    const b = await call('reader', 'query_metrics', { service: 'route-planner', metric: 'latency_p95_ms' }, services);
    expect(a.json).toEqual(b.json);
    expect(a.json.points).toHaveLength(13);
    const { min, mean, max, p95 } = a.json.stats;
    expect(min).toBeLessThanOrEqual(mean);
    expect(mean).toBeLessThanOrEqual(p95);
    expect(p95).toBeLessThanOrEqual(max);
    expect(max).toBeGreaterThan(1000); // the INC-2041 latency spike is inside the last hour
  });

  it('query_metrics returns at most 120 points and the same value for the same minute in every window', async () => {
    const services = makeServices();
    const query = async (window_minutes: number, step_minutes: number) =>
      (await call('reader', 'query_metrics', { service: 'billing-worker', metric: 'cpu_pct', window_minutes, step_minutes }, services)).json;
    expect((await query(120, 1)).error).toBe('invalid_arguments'); // both ends count: 121 points
    expect((await query(119, 1)).points).toHaveLength(120);
    const values = (points: { t: string; v: number }[]) => new Map(points.map((p) => [p.t, p.v]));
    const hour = values((await query(60, 5)).points);
    for (const [t, v] of values((await query(30, 5)).points)) expect(hour.get(t), t).toBe(v);
  });
});

describe('input validation', () => {
  it('rejects bad enums, unknown keys, long strings and oversized windows', async () => {
    const services = makeServices();
    const cases: [string, Record<string, unknown>, string][] = [
      ['get_service_status', { service: 'payroll' }, 'service'],
      ['get_service_status', { service: 'route-planner', verbose: true }, ''],
      ['search_runbooks', { query: 'x'.repeat(201) }, 'query'],
      ['query_metrics', { service: 'route-planner', metric: 'cpu_pct', window_minutes: 1440, step_minutes: 1 }, 'step_minutes'],
    ];
    for (const [tool, args, path] of cases) {
      const { json } = await call('reader', tool, args, services);
      expect(json.error).toBe('invalid_arguments');
      expect(json.issues[0].path).toBe(path);
    }
    expect(auditEntries(services).every((e) => e.outcome === 'invalid')).toBe(true);
  });
});

describe('create_incident_ticket', () => {
  const args = { service: 'billing-worker', severity: 'sev3', title: 'Invoice queue backlog', reporter_email: 'oncall@tidewell.example' };

  it('defaults to a dry run that creates nothing', async () => {
    const { json, services } = await call('ops', 'create_incident_ticket', args);
    expect(json).toMatchObject({ dry_run: true, ticket_id: null, ticket: { created_by: 'ops', description: '' } });
    expect(services.tickets.size).toBe(0);
  });

  it('creates a ticket when dry_run is false and redacts the reporter in the audit log', async () => {
    const { json, services } = await call('ops', 'create_incident_ticket', { ...args, dry_run: false });
    expect(json.ticket_id).toBe('INC-3001');
    expect(services.tickets.get('INC-3001')?.title).toBe('Invoice queue backlog');
    const [entry] = auditEntries(services);
    expect(entry.args.reporter_email).toBe('[REDACTED]');
    expect(readFileSync(services.audit.path, 'utf8')).not.toContain('oncall@tidewell.example');
  });
});

describe('summarize_incident', () => {
  it('summarises a timeline with the stand-in and returns validated structure', async () => {
    const { json, result } = await call('ops', 'summarize_incident', { incident_id: 'INC-2041' });
    expect(result.isError).toBeFalsy();
    expect(json.generated_by).toEqual({ provider: 'stub', model: 'stub-summariser', stand_in: true });
    expect(json.summary.suspected_cause).toMatch(/^Deploy 14 minutes before the first alert: route-planner 2\.9\.0/);
    expect(json.summary.impact).toContain('Resolved after 28 minutes');
    expect(json.summary.timeline).toHaveLength(5);
  });

  it('names a config change as the cause and flags an open incident', async () => {
    const { json } = await call('ops', 'summarize_incident', { incident_id: 'INC-2042' });
    expect(json.summary.suspected_cause).toMatch(/^Config change 30 minutes before the first alert/);
    expect(json.summary.next_steps[0]).toMatch(/still open/);
  });

  it('turns invalid model output and model failures into tool errors', async () => {
    const garbage: LlmClient = { provider: 'openai', model: 'm', complete: async () => '{"impact": "x"}' };
    const failing: LlmClient = { provider: 'openai', model: 'm', complete: async () => Promise.reject(new Error('HTTP 503')) };
    const bad = await call('ops', 'summarize_incident', { incident_id: 'INC-2041' }, makeServices({ llm: garbage }));
    expect(bad.json.error).toBe('llm_output_invalid');
    const down = await call('ops', 'summarize_incident', { incident_id: 'INC-2041' }, makeServices({ llm: failing }));
    expect(down.json).toEqual({ error: 'llm_unavailable', message: 'summariser failed: HTTP 503' });
    const missing = await call('ops', 'summarize_incident', { incident_id: 'INC-9999' });
    expect(missing.json.error).toBe('not_found');
  });
});

describe('output cap, resources and prompts', () => {
  it('refuses results larger than MAX_OUTPUT_BYTES', async () => {
    const services = makeServices({ settings: { maxOutputBytes: 400 } });
    const { json } = await call('reader', 'query_metrics', { service: 'shipment-api', metric: 'cpu_pct' }, services);
    expect(json.error).toBe('output_too_large');
    expect(auditEntries(services)[0]).toMatchObject({ outcome: 'error', reason: 'output_too_large' });
  });

  it('exposes runbooks as resources and the review prompt only with incidents:read', async () => {
    const services = makeServices();
    const reader = await connectInMemory(services, 'reader');
    const { resources } = await reader.listResources();
    expect(resources).toHaveLength(6);
    const doc = await reader.readResource({ uri: 'runbook://rb-deploy-rollback' });
    expect((doc.contents[0] as { text: string }).text).toMatch(/^# Rolling back a bad deploy\n/);
    expect(reader.getServerCapabilities()?.prompts).toBeUndefined();

    const ops = await connectInMemory(services, 'ops');
    const prompt = await ops.getPrompt({ name: 'incident_review', arguments: { incident_id: 'INC-2041' } });
    expect((prompt.messages[0]!.content as { text: string }).text).toContain('summarize_incident');
  });
});
