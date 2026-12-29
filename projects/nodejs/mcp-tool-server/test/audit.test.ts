// Tests for the audit log: redaction, canonical hashing, chaining, tamper
// detection, several writers on one file and writes cut off by a crash.
//
// Author: Animesh Kumar Dubey

import { execFile, spawn } from 'node:child_process';
import { appendFileSync, existsSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { basename, dirname, join } from 'node:path';
import { promisify } from 'node:util';
import { describe, expect, it, vi } from 'vitest';
import { AuditLog, auditToolName, canonicalJson, GENESIS_HASH, redactArgs, verifyAuditFile, verifyAuditText, type AuditRecord } from '../src/audit.js';
import { FileLock } from '../src/fileLock.js';
import { tempDir } from './helpers.js';

const run = promisify(execFile);
const tsx = 'node_modules/.bin/tsx';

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

  it('still verifies and continues a file written by the earlier version, odd characters included', () => {
    const path = join(tempDir(), 'audit.jsonl');
    writeFileSync(path, OLD_FILE);
    expect(verifyAuditFile(path)).toMatchObject({ ok: true, entries: 2 });
    expect(new AuditLog(path).append(record('after_upgrade')).seq).toBe(3);
    expect(verifyAuditFile(path)).toMatchObject({ ok: true, entries: 3 });
  });

  it('records argument names in another spelling and an argument called __proto__', () => {
    const args = JSON.parse('{"reporterEmail":"a@b.example","Reporter-Email":"c@d.example","__proto__":{"x":1}}');
    const out = JSON.stringify(redactArgs(args, new Set(['reporter_email'])));
    expect(out).toBe('{"reporterEmail":"[REDACTED]","Reporter-Email":"[REDACTED]","__proto__":{"x":1}}');
  });

  it('cleans a tool name of what Postgres cannot store, without a cut through a character', () => {
    expect(auditToolName('get_service_status')).toBe('get_service_status');
    expect(auditToolName('x\u0000y \ud800 \u{1F600}')).toBe('x\uFFFDy \uFFFD \u{1F600}');
    expect(auditToolName(`${'a'.repeat(99)}\u{1F600}`)).toBe(`${'a'.repeat(99)}\uFFFD`);
  });
});

describe('one audit file, several writers', () => {
  it('two logs on one path keep one chain and one chain per client', () => {
    const path = join(tempDir(), 'audit.jsonl');
    const [http, stdio] = [new AuditLog(path), new AuditLog(path)];
    http.append(record('a'));
    const second = stdio.appendLinked(record('b'));
    const third = http.appendLinked(record('c'));
    expect(second.link).toEqual({ clientSeq: 2, clientPrevHash: second.entry.prev_hash });
    expect(third.link).toEqual({ clientSeq: 3, clientPrevHash: second.entry.hash });
    expect(verifyAuditFile(path)).toMatchObject({ ok: true, entries: 3 });
    expect(stdio.status()).toEqual({ entries: 3, head_hash: third.entry.hash });
  });

  it('processes appending at the same time, one of them killed, leave an intact chain, also while it is checked', async () => {
    const path = join(tempDir(), 'audit.jsonl');
    const victim = spawn(tsx, ['test/auditWriter.ts', path, 'victim', '1000000'], { detached: true, stdio: 'ignore' });
    try {
      await vi.waitFor(() => expect(readFileSync(path, 'utf8')).toContain('victim'), 10_000);
      const writers = Promise.all(['one', 'two', 'three'].map((c) => run(tsx, ['test/auditWriter.ts', path, c, '200'])));
      const log = new AuditLog(path);
      let checks = 0;
      const during = setInterval(() => {
        checks += 1;
        log.append(record('checking'));
        const result = log.verify();
        if (!result.ok) throw new Error(JSON.stringify(result));
      }, 20);
      await vi.waitFor(() => expect(readFileSync(path, 'utf8')).toContain('two'), 10_000);
      process.kill(-victim.pid!, 'SIGKILL');
      await writers;
      clearInterval(during);
      expect(checks).toBeGreaterThan(0);
      const lines = readFileSync(path, 'utf8').trimEnd().split('\n').map((l) => JSON.parse(l) as { client_id: string });
      for (const c of ['one', 'two', 'three']) expect(lines.filter((l) => l.client_id === c)).toHaveLength(200);
      expect(log.verify()).toMatchObject({ ok: true, entries: lines.length });
    } finally {
      try {
        process.kill(-victim.pid!, 'SIGKILL');
      } catch {
        // already gone
      }
    }
  }, 60_000);

  it('processes that reach the file by different names take one lock', async () => {
    const path = join(tempDir(), 'audit.jsonl');
    const link = join(tempDir(), 'link.jsonl');
    symlinkSync(path, link); // also before the file exists
    new AuditLog(link).append(record('first'));
    expect([existsSync(`${path}.lock`), existsSync(`${link}.lock`)]).toEqual([true, false]);
    await Promise.all([path, link].map((p) => run(tsx, ['test/auditWriter.ts', p, 'writer', '1000'])));
    expect(verifyAuditFile(path)).toMatchObject({ ok: true, entries: 2001 });
    expect([path, link].flatMap((p) => readdirSync(dirname(p))).filter((f) => f.includes('.torn-'))).toEqual([]);
  }, 60_000);

  it('reads what is already in the file before it takes the lock', () => {
    const { path } = logWith(50);
    const parse = vi.spyOn(JSON, 'parse');
    const readUnderLock: number[] = [];
    const lock = vi.spyOn(FileLock.prototype, 'run').mockImplementation(function (this: FileLock, fn) {
      const before = parse.mock.calls.length;
      const result = fn();
      readUnderLock.push(parse.mock.calls.length - before);
      return result;
    });
    try {
      expect(new AuditLog(path).entries).toBe(50);
      expect(readUnderLock).toEqual([0]);
    } finally {
      lock.mockRestore();
      parse.mockRestore();
    }
  });

  it('gives up on a lock that is held too long, and gets it again afterwards', () => {
    const path = join(tempDir(), 'x.lock');
    const [a, b] = [new FileLock(path), new FileLock(path, 50)];
    a.run(() => expect(() => b.run(() => undefined)).toThrow(/x\.lock is held by another process: database is locked/));
    expect(b.run(() => 'mine')).toBe('mine');
    expect(() => b.run(() => { throw new Error('inside'); })).toThrow('inside');
    expect(a.run(() => 'free')).toBe('free');
  });

  it('goes on after the directory with the lock was deleted', () => {
    const path = join(tempDir(), 'audit.jsonl');
    const [a, b] = [new AuditLog(path), new AuditLog(path)];
    a.append(record('a'));
    rmSync(`${path}.lock`);
    b.append(record('b'));
    a.append(record('c'));
    expect(verifyAuditFile(path)).toMatchObject({ ok: true, entries: 3 });
  });
});

describe('a write cut off by a crash or a full disk', () => {
  const torn = (path: string) => readdirSync(dirname(path)).filter((f) => f.startsWith(`${basename(path)}.torn-`));

  it.each([
    ['half a line', '{"seq":3,"ts":"2026-12'],
    ['a few bytes', '{"s'],
    ['a start and the zero bytes some file systems leave', `{"seq":3,"ts":"2026${'\0'.repeat(50)}`],
  ])('%s: the log is intact, the server starts, and the fragment is set aside', (_name, fragment) => {
    const { path } = logWith(2);
    appendFileSync(path, fragment);
    expect(verifyAuditFile(path)).toMatchObject({ ok: true, entries: 2, unfinishedBytes: fragment.length });
    const log = new AuditLog(path);
    expect(log.entries).toBe(2);
    expect(torn(path)).toHaveLength(1);
    expect(readFileSync(join(dirname(path), torn(path)[0]!), 'utf8')).toBe(fragment);
    expect(log.append(record('next')).seq).toBe(3);
    expect(verifyAuditFile(path)).toEqual({ ok: true, entries: 3, headHash: log.headHash });
  });

  it('a running server that finds half a line of another process sets it aside too', () => {
    const { path } = logWith(1);
    const log = new AuditLog(path);
    appendFileSync(path, '{"seq":2,"ts":"2026');
    expect(log.verify()).toMatchObject({ ok: true, entries: 1 });
    expect(log.append(record('next')).seq).toBe(2);
    expect(verifyAuditFile(path)).toMatchObject({ ok: true, entries: 2 });
    expect(torn(path)).toHaveLength(1);
  });

  it('a line that somebody is still writing without the lock is not cut', () => {
    const { path } = logWith(1);
    const other = join(tempDir(), 'other.jsonl');
    writeFileSync(other, readFileSync(path));
    new AuditLog(other).append(record('slow'));
    const line = readFileSync(other, 'utf8').split('\n')[1]!;
    const rest = [line.slice(100), '\n'];
    const log = new AuditLog(path, undefined, () => appendFileSync(path, rest.shift() ?? ''));
    appendFileSync(path, line.slice(0, 100));
    expect(log.append(record('next')).seq).toBe(3);
    expect(verifyAuditFile(path)).toMatchObject({ ok: true, entries: 3 });
    expect(torn(path)).toEqual([]);

    // One that never stops: the call is refused, and nothing is lost.
    const busy = new AuditLog(path, undefined, () => appendFileSync(path, 'x'));
    appendFileSync(path, '{"seq":4');
    expect(() => busy.append(record('refused'))).toThrow(/being written by a process that does not hold .*audit\.jsonl\.lock/);
    expect(readFileSync(path, 'utf8')).toMatch(/\{"seq":4x+$/);
    expect(torn(path)).toEqual([]);
  });

  it('a complete entry that only lost its newline stays in the log', () => {
    const { path, lines } = logWith(2);
    writeFileSync(path, lines.join('\n'));
    expect(verifyAuditFile(path)).toMatchObject({ ok: true, entries: 2 });
    expect(new AuditLog(path).append(record('next')).seq).toBe(3);
    expect(verifyAuditFile(path)).toMatchObject({ ok: true, entries: 3 });
    expect(torn(path)).toEqual([]);
  });

  it('a damaged line does not stop the server and is still reported', () => {
    const { path, lines } = logWith(2);
    writeFileSync(path, `${lines[0]}\n${lines[1]!.slice(0, 40)}\n`);
    const log = new AuditLog(path);
    log.append(record('next'));
    expect(verifyAuditFile(path).error).toEqual({ line: 2, reason: 'line is not valid JSON' });
    writeFileSync(path, `${lines[0]}\nnull\n`);
    expect(verifyAuditFile(path).error).toEqual({ line: 2, reason: 'line is not an audit entry' });
  });

  it('text at the end that is not the start of the next entry is damage, not a cut-off write', () => {
    const { path, lines } = logWith(2);
    for (const tail of ['garbage', '{"seq":9,"ts":"2026', lines[1]!.replace('tool_1', 'tool_x')]) {
      expect(verifyAuditText(`${readFileSync(path, 'utf8')}${tail}`), tail).toMatchObject({ ok: false, entries: 2, error: { line: 3 } });
    }
  });
});

describe('changes made while the server runs', () => {
  it('finds a tail cut off, at once and after further calls, although the file alone looks fine', () => {
    const { path, lines } = logWith(3);
    const log = new AuditLog(path);
    writeFileSync(path, `${lines[0]}\n${lines[1]}\n`);
    expect(verifyAuditFile(path).ok).toBe(true);
    expect(log.verify().error).toEqual({ line: 3, reason: 'the file ends at entry 2, but this server has recorded entry 3' });
    log.append(record('next'));
    expect(verifyAuditFile(path).error).toEqual({ line: 3, reason: 'expected seq 3, found 4' });
    rmSync(path);
    expect(log.verify().ok).toBe(false);
  });

  it('finds a cut in the middle of a line after the next call', () => {
    const { path, lines } = logWith(3);
    const log = new AuditLog(path);
    writeFileSync(path, `${lines[0]}\n${lines[1]!.slice(0, 50)}`);
    expect(log.verify().ok).toBe(false);
    log.append(record('next'));
    expect(verifyAuditFile(path).error).toEqual({ line: 2, reason: 'line is not valid JSON' });
  });

  it('finds a chain that was computed again with every hash fitting', () => {
    const { path } = logWith(3);
    const log = new AuditLog(path);
    const forged = join(tempDir(), 'forged.jsonl');
    const other = new AuditLog(forged);
    for (let i = 0; i < 4; i++) other.append(record('forged'));
    writeFileSync(path, readFileSync(forged));
    expect(verifyAuditFile(path)).toMatchObject({ ok: true, entries: 4 });
    expect(log.verify().error).toEqual({ line: 3, reason: 'the chain was computed again: entry 3 is not the one this server recorded' });
    log.append(record('next'));
    expect(verifyAuditFile(path)).toMatchObject({ ok: false, entries: 4 });
  });
});

const OLD_FILE = String.raw`{"seq":1,"ts":"2026-12-01T12:00:00.000Z","client_id":"ops","transport":"http","tool":"get_service_status","args":{"service":"billing-worker"},"outcome":"ok","latency_ms":0.299,"prev_hash":"0000000000000000000000000000000000000000000000000000000000000000","hash":"04c850338f622cbcc168028021807d4a65ea38306b75659cf8b2501d1b5b1034"}
{"seq":2,"ts":"2026-12-01T12:00:00.000Z","client_id":"reader","transport":"stdio","tool":"x\ud83d\u0000","args":{"note":"café \ud800","n":0},"outcome":"denied","reason":"unknown_tool","latency_ms":1,"prev_hash":"04c850338f622cbcc168028021807d4a65ea38306b75659cf8b2501d1b5b1034","hash":"457c0c9dcafac2ddd2bf90b1498347e2bb336dd086ddc02fa7f62a62899c5b98"}
`;
