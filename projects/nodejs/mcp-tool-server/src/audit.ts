/**
 * Tamper-evident audit log: one JSON line per tool call, hash chained.
 *
 * Each entry stores the hash of the previous entry (`prev_hash`) and its own `hash`, which is the
 * SHA-256 of the canonical JSON of every other field. Editing, deleting, inserting or reordering a
 * line breaks the chain at that point. Truncating the tail is only detectable against a head hash
 * recorded elsewhere, which is why /health reports the current head.
 */
import { createHash } from 'node:crypto';
import { appendFileSync, existsSync, mkdirSync, readFileSync } from 'node:fs';
import { dirname } from 'node:path';

export const GENESIS_HASH = '0'.repeat(64);
export const OUTCOMES = ['ok', 'denied', 'rate_limited', 'invalid', 'error'] as const;
export type Outcome = (typeof OUTCOMES)[number];

export interface AuditRecord {
  client_id: string;
  transport: string;
  tool: string;
  args: unknown;
  outcome: Outcome;
  reason?: string;
  latency_ms: number;
}

export interface AuditEntry extends AuditRecord {
  seq: number;
  ts: string;
  prev_hash: string;
  hash: string;
}

const REDACTED = '[REDACTED]';
const SECRET_KEY_PATTERN = /pass(word)?|secret|token|api[_-]?key|authorization|credential/i;
const MAX_STRING = 256;
const MAX_ARRAY = 20;
const MAX_DEPTH = 4;

/**
 * Copies tool arguments for the audit log: fields the tool marks sensitive, and any key that looks
 * like a credential, are replaced with "[REDACTED]"; long strings and arrays are shortened.
 */
export function redactArgs(value: unknown, sensitive: ReadonlySet<string> = new Set(), depth = 0): unknown {
  if (typeof value === 'string') {
    return value.length > MAX_STRING ? `${value.slice(0, MAX_STRING)}...[${value.length - MAX_STRING} more chars]` : value;
  }
  if (value === null || typeof value !== 'object') return value;
  if (depth >= MAX_DEPTH) return '[TRUNCATED]';
  if (Array.isArray(value)) {
    const items = value.slice(0, MAX_ARRAY).map((v) => redactArgs(v, sensitive, depth + 1));
    if (value.length > MAX_ARRAY) items.push(`[${value.length - MAX_ARRAY} more items]`);
    return items;
  }
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value)) {
    out[k] = sensitive.has(k) || SECRET_KEY_PATTERN.test(k) ? REDACTED : redactArgs(v, sensitive, depth + 1);
  }
  return out;
}

/** JSON with object keys sorted at every level, so the same entry always hashes the same way. */
export function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value) ?? 'null';
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  const keys = Object.keys(value).sort();
  const obj = value as Record<string, unknown>;
  return `{${keys
    .filter((k) => obj[k] !== undefined)
    .map((k) => `${JSON.stringify(k)}:${canonicalJson(obj[k])}`)
    .join(',')}}`;
}

export function entryHash(entry: Omit<AuditEntry, 'hash'>): string {
  return createHash('sha256').update(canonicalJson(entry)).digest('hex');
}

export class AuditLog {
  private seq = 0;
  private head = GENESIS_HASH;
  private readonly clientHeads = new Map<string, { count: number; hash: string }>();

  constructor(
    readonly path: string,
    private readonly clock: () => Date = () => new Date(),
  ) {
    mkdirSync(dirname(path), { recursive: true });
    if (existsSync(path)) {
      const lines = readFileSync(path, 'utf8').split('\n').filter((l) => l.trim() !== '');
      const last = lines.at(-1);
      if (last) {
        const parsed = JSON.parse(last) as AuditEntry;
        this.seq = parsed.seq;
        this.head = parsed.hash;
      }
      // Per-client heads, so the per-client chain in Kafka events continues across restarts.
      for (const line of lines) {
        try {
          const e = JSON.parse(line) as AuditEntry;
          const cur = this.clientHeads.get(e.client_id);
          this.clientHeads.set(e.client_id, { count: (cur?.count ?? 0) + 1, hash: e.hash });
        } catch {
          // a damaged line is reported by verify-audit; it does not stop the server
        }
      }
    }
  }

  get entries(): number {
    return this.seq;
  }

  get headHash(): string {
    return this.head;
  }

  /** Appends synchronously, so entries from concurrent requests are chained in a single order. */
  append(record: AuditRecord): AuditEntry {
    return this.appendLinked(record).entry;
  }

  /** Like append, and also returns the entry's place in its client's own chain. */
  appendLinked(record: AuditRecord): { entry: AuditEntry; link: ClientLink } {
    const base: Omit<AuditEntry, 'hash'> = {
      seq: this.seq + 1,
      ts: this.clock().toISOString(),
      ...record,
      prev_hash: this.head,
    };
    const entry: AuditEntry = { ...base, hash: entryHash(base) };
    appendFileSync(this.path, `${JSON.stringify(entry)}\n`, { encoding: 'utf8', mode: 0o600 });
    this.seq = entry.seq;
    this.head = entry.hash;
    const prev = this.clientHeads.get(entry.client_id);
    const link: ClientLink = { clientSeq: (prev?.count ?? 0) + 1, clientPrevHash: prev?.hash ?? GENESIS_HASH };
    this.clientHeads.set(entry.client_id, { count: link.clientSeq, hash: entry.hash });
    return { entry, link };
  }
}

/** Where an entry sits in its client's own sequence: the per-client chain published with Kafka events. */
export interface ClientLink {
  clientSeq: number;
  /** Hash of the previous entry by the same client, or the genesis hash for its first entry. */
  clientPrevHash: string;
}

export interface VerifyResult {
  ok: boolean;
  entries: number;
  headHash: string;
  error?: { line: number; reason: string };
}

/** Re-computes the chain over the whole file and reports the first line that does not fit. */
export function verifyAuditText(text: string): VerifyResult {
  const lines = text.split('\n');
  if (lines.at(-1) === '') lines.pop();
  let prev = GENESIS_HASH;
  let count = 0;
  for (const [i, line] of lines.entries()) {
    const lineNo = i + 1;
    const fail = (reason: string): VerifyResult => ({ ok: false, entries: count, headHash: prev, error: { line: lineNo, reason } });
    let entry: AuditEntry;
    try {
      entry = JSON.parse(line) as AuditEntry;
    } catch {
      return fail('line is not valid JSON');
    }
    if (entry.seq !== count + 1) return fail(`expected seq ${count + 1}, found ${String(entry.seq)}`);
    if (entry.prev_hash !== prev) return fail('prev_hash does not match the previous entry');
    const { hash, ...rest } = entry;
    if (entryHash(rest) !== hash) return fail('hash does not match the entry contents');
    prev = hash;
    count += 1;
  }
  return { ok: true, entries: count, headHash: prev };
}

export function verifyAuditFile(path: string): VerifyResult {
  return verifyAuditText(readFileSync(path, 'utf8'));
}
