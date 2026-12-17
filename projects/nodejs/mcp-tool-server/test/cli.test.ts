// Tests for the CLI scripts: hash-key, verify-audit and the stdio entrypoint.
//
// Author: Animesh Kumar Dubey

import { execFile } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { promisify } from 'node:util';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js';
import { describe, expect, it } from 'vitest';
import { verifyAuditFile } from '../src/audit.js';
import { hashKey } from '../src/clients.js';
import { OPS_KEY, tempDir, testClients } from './helpers.js';

const run = promisify(execFile);
const tsx = 'node_modules/.bin/tsx';

describe('scripts', () => {
  it('hash-key generates a key with its digest, or hashes a given key', async () => {
    const generated = (await run(tsx, ['scripts/hash-key.ts'])).stdout;
    const [, key, digest] = /key: +(mcp_[A-Za-z0-9_-]{43})\nkeySha256: ([0-9a-f]{64})/.exec(generated) ?? [];
    expect(digest).toBe(hashKey(key!));
    expect((await run(tsx, ['scripts/hash-key.ts', 'a-key-that-is-long-enough'])).stdout.trim()).toBe(hashKey('a-key-that-is-long-enough'));
    const short = await run(tsx, ['scripts/hash-key.ts', 'short']).catch((e: { code: number }) => e);
    expect((short as { code: number }).code).toBe(2);
  });

  it('verify-audit exits 2 when the file does not exist', async () => {
    const err = await run(tsx, ['scripts/verify-audit.ts', '/nonexistent/audit.jsonl']).catch((e: { code: number; stderr: string }) => e);
    expect((err as { code: number }).code).toBe(2);
    expect((err as { stderr: string }).stderr).toContain('audit log not found');
  });

  it('runs the stdio entrypoint with the same scopes and audit log', async () => {
    const dir = tempDir();
    writeFileSync(join(dir, 'clients.json'), JSON.stringify({ clients: testClients() }));
    const env = { PATH: process.env.PATH ?? '', CLIENTS_FILE: join(dir, 'clients.json'), AUDIT_LOG_FILE: join(dir, 'audit.jsonl') };
    const client = new Client({ name: 'stdio-test', version: '1.0.0' });
    await client.connect(new StdioClientTransport({ command: tsx, args: ['src/stdio.ts'], env: { ...env, MCP_API_KEY: OPS_KEY }, stderr: 'pipe' }));
    expect((await client.listTools()).tools).toHaveLength(5);
    const result = await client.callTool({ name: 'get_service_status', arguments: { service: 'label-service' } });
    expect(result.structuredContent).toMatchObject({ status: 'operational' });
    await client.close();
    const audit = verifyAuditFile(join(dir, 'audit.jsonl'));
    expect(audit).toMatchObject({ ok: true, entries: 1 });

    const refused = await run(tsx, ['src/stdio.ts'], { env: { ...env, MCP_API_KEY: 'wrong-key-000000' } }).catch((e: { code: number }) => e);
    expect((refused as { code: number }).code).toBe(1);
  });
});
