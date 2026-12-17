// Tests for the MCP client: JSON-RPC tool calls with the client key and tool
// error parsing.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';
import { opsToolsList, rateLimitedResult, statusResult } from '../test/fixtures';
import { mockApi } from '../test/utils';
import { mcp, toolError } from './mcp';

describe('MCP client', () => {
  it('sends tools/call as JSON-RPC with the client key and the Accept header the transport needs', async () => {
    const { calls } = mockApi({ 'POST /api/mcp': statusResult });
    const x = await mcp.callTool('client-key', 'get_service_status', { service: 'billing-worker' });
    expect(calls[0]?.headers).toMatchObject({
      authorization: 'Bearer client-key',
      accept: 'application/json, text/event-stream',
      'content-type': 'application/json',
    });
    expect(calls[0]?.body).toMatchObject({
      jsonrpc: '2.0',
      method: 'tools/call',
      params: { name: 'get_service_status', arguments: { service: 'billing-worker' } },
    });
    expect(x.status).toBe(200);
    expect(x.transportError).toBeUndefined();
    expect(x.result?.structuredContent).toEqual({ service: 'billing-worker', status: 'degraded' });
    expect(toolError(x.result)).toBeNull();
  });

  it('lists tools and reports a refused key as a transport error', async () => {
    mockApi({ 'POST /api/mcp': opsToolsList });
    const listed = await mcp.listTools('k');
    expect(listed.result?.tools.map((t) => t.name)).toEqual([
      'get_service_status',
      'summarize_incident',
    ]);
    mockApi({
      'POST /api/mcp': {
        status: 401,
        body: { error: 'unauthorized', message: 'Send Authorization: Bearer <api key>' },
        headers: { 'www-authenticate': 'Bearer realm="mcp"' },
      },
    });
    const refused = await mcp.listTools('wrong');
    expect(refused.status).toBe(401);
    expect(refused.transportError).toBe('Send Authorization: Bearer <api key>');
    expect(refused.headers).toContainEqual(['www-authenticate', 'Bearer realm="mcp"']);
  });

  it('reads the error code, retry time and bucket from an isError result', () => {
    expect(toolError(rateLimitedResult.result)).toMatchObject({
      error: 'rate_limited',
      retry_after_ms: 18809,
      limit: { scope: 'tool', capacity: 3 },
    });
    expect(
      toolError({ isError: true, content: [{ type: 'text', text: 'plain failure' }] }),
    ).toEqual({ error: 'unknown', message: 'plain failure' });
  });
});
