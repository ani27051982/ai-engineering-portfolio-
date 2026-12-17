// Tests for the audit log: redaction, canonical hashing, chaining and tamper
// detection.
//
// Author: Animesh Kumar Dubey

import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { AuditLog, canonicalJson, GENESIS_HASH, redactArgs, verifyAuditFile, type AuditRecord } from '../src/audit.js';
import { tempDir } from './helpers.js';

const record = (tool: string, args: unknown = {}): AuditRecord => ({
  client_id: 'ops',
  transport: 'memory',
  tool,
  args,
  outcome: 'ok',
  latency_ms: 1.5,
});

function logWith(n: number): { path: string; lines: string[] } {
  const path = join(tempDir(), 'audit.jsonl');
  const log = new AuditLog(path, () => new Date('2026-12-01T12:00:00Z'));
  for (let i = 0; i < n; i++) log.append(record(`tool_${i}`, { i }));
  return { path, lines: readFileSync(path, 'utf8').trimEnd().split('\n') };
}

describe('audit log', () => {
  it('redacts sensitive and credential-like fields and shortens long values', () => {
    const out = redactArgs(
      { reporter_email: 'a@b.example', api_key: 'k', nested: { password: 'p', note: 'x'.repeat(300) }, list: Array(25).fill(1) },
      new Set(['reporter_email']),
    ) as Record<string, any>;
    expect(out.reporter_email).toBe('[REDACTED]');
    expect(out.api_key).toBe('[REDACTED]');
    expect(out.nested.password).toBe('[REDACTED]');
    expect(out.nested.note).toMatch(/^x{256}\.\.\.\[44 more chars\]$/);
    expect(out.list).toHaveLength(21);
  });

  it('hashes canonical JSON, independent of key order', () => {
    expect(canonicalJson({ b: 1, a: { d: [2, { f: 1, e: 0 }], c: null } })).toBe('{"a":{"c":null,"d":[2,{"e":0,"f":1}]},"b":1}');
  });

  it('chains each entry to the previous one and verifies', () => {
    const { path, lines } = logWith(3);
    const entries = lines.map((l) => JSON.parse(l));
    expect(entries[0].prev_hash).toBe(GENESIS_HASH);
    expect(entries[1].prev_hash).toBe(entries[0].hash);
    expect(entries.map((e) => e.seq)).toEqual([1, 2, 3]);
    expect(verifyAuditFile(path)).toEqual({ ok: true, entries: 3, headHash: entries[2].hash });
  });

  it('detects an edited field', () => {
    const { path, lines } = logWith(4);
    lines[1] = lines[1]!.replace('"outcome":"ok"', '"outcome":"denied"');
    writeFileSync(path, `${lines.join('\n')}\n`);
    expect(verifyAuditFile(path)).toMatchObject({ ok: false, entries: 1, error: { line: 2, reason: 'hash does not match the entry contents' } });
  });

  it('detects a deleted line and reordered lines', () => {
    const { path, lines } = logWith(4);
    writeFileSync(path, `${[lines[0], lines[2], lines[3]].join('\n')}\n`);
    expect(verifyAuditFile(path).error).toEqual({ line: 2, reason: 'expected seq 2, found 3' });
    writeFileSync(path, `${[lines[1], lines[0], lines[2], lines[3]].join('\n')}\n`);
    expect(verifyAuditFile(path).error).toEqual({ line: 1, reason: 'expected seq 1, found 2' });
  });

  it('detects an entry recomputed with a forged hash but a broken link', () => {
    const { path, lines } = logWith(3);
    const forged = { ...JSON.parse(lines[1]!), seq: 2, prev_hash: 'f'.repeat(64) };
    lines[1] = JSON.stringify(forged);
    writeFileSync(path, `${lines.join('\n')}\n`);
    expect(verifyAuditFile(path).error).toEqual({ line: 2, reason: 'prev_hash does not match the previous entry' });
    writeFileSync(path, `${lines[0]}\nnot json\n`);
    expect(verifyAuditFile(path).error).toEqual({ line: 2, reason: 'line is not valid JSON' });
  });

  it('continues the chain after a restart', () => {
    const { path } = logWith(2);
    const reopened = new AuditLog(path);
    expect(reopened.entries).toBe(2);
    expect(reopened.append(record('after_restart')).seq).toBe(3);
    expect(verifyAuditFile(path)).toMatchObject({ ok: true, entries: 3 });
  });
});
