// Author: Animesh Kumar Dubey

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

export type MaybePromise<T> = T | Promise<T>;

/**
 * Where audit entries go: the JSON Lines file (default) or the Postgres audit_log table
 * (DATABASE_URL set). Both keep one hash chain and give each entry its place in its client's chain.
 */
export interface AuditStore {
  readonly backend: 'file' | 'postgres';
  appendLinked(record: AuditRecord): MaybePromise<{ entry: AuditEntry; link: ClientLink }>;
  /** Chain length and head hash, read from the store (for /health). */
  status(): MaybePromise<{ entries: number; head_hash: string }>;
  /** Chain length as last seen by this process (for the metrics gauge). */
  readonly entries: number;
  /** The newest entries, newest first (read-only admin listing). */
  recent(limit: number): MaybePromise<AuditEntry[]>;
  /** Re-checks the whole chain from the genesis hash. */
  verify(): MaybePromise<VerifyResult>;
}

export class AuditLog implements AuditStore {
  readonly backend = 'file' as const;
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

  status(): { entries: number; head_hash: string } {
    return { entries: this.seq, head_hash: this.head };
  }

  recent(limit: number): AuditEntry[] {
    if (!existsSync(this.path)) return [];
    const lines = readFileSync(this.path, 'utf8').split('\n').filter((l) => l.trim() !== '');
    const out: AuditEntry[] = [];
    for (const line of lines.slice(-limit).reverse()) {
      try {
        out.push(JSON.parse(line) as AuditEntry);
      } catch {
        // a damaged line is reported by verify(); the listing skips it
      }
    }
    return out;
  }

  verify(): VerifyResult {
    return existsSync(this.path) ? verifyAuditFile(this.path) : { ok: true, entries: 0, headHash: GENESIS_HASH };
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

/**
 * Follows one chain entry by entry: the global chain (seq, prev_hash, hash) and, when the entries
 * carry it, each client's own chain (client_seq, client_prev_hash). Used for the file and for rows
 * read from Postgres, so both are checked by the same code.
 */
export class ChainChecker {
  private prev = GENESIS_HASH;
  private count = 0;
  private readonly clients = new Map<string, { seq: number; hash: string }>();

  get entries(): number {
    return this.count;
  }

  get headHash(): string {
    return this.prev;
  }

  /** Returns why the entry does not fit, or undefined when it does (and advances the chain). */
  push(entry: AuditEntry, clientLink?: { client_seq: number; client_prev_hash: string }): string | undefined {
    if (entry.seq !== this.count + 1) return `expected seq ${this.count + 1}, found ${String(entry.seq)}`;
    if (entry.prev_hash !== this.prev) return 'prev_hash does not match the previous entry';
    const { hash, ...rest } = entry;
    if (entryHash(rest) !== hash) return 'hash does not match the entry contents';
    if (clientLink) {
      const cur = this.clients.get(entry.client_id) ?? { seq: 0, hash: GENESIS_HASH };
      if (clientLink.client_seq !== cur.seq + 1) return `client ${entry.client_id}: expected client_seq ${cur.seq + 1}, found ${clientLink.client_seq}`;
      if (clientLink.client_prev_hash !== cur.hash) return `client ${entry.client_id}: client_prev_hash does not match its previous entry`;
      this.clients.set(entry.client_id, { seq: clientLink.client_seq, hash });
    }
    this.prev = hash;
    this.count += 1;
    return undefined;
  }
}

/** Re-computes the chain over the whole file and reports the first line that does not fit. */
export function verifyAuditText(text: string): VerifyResult {
  const lines = text.split('\n');
  if (lines.at(-1) === '') lines.pop();
  const checker = new ChainChecker();
  for (const [i, line] of lines.entries()) {
    const fail = (reason: string): VerifyResult => ({
      ok: false,
      entries: checker.entries,
      headHash: checker.headHash,
      error: { line: i + 1, reason },
    });
    let entry: AuditEntry;
    try {
      entry = JSON.parse(line) as AuditEntry;
    } catch {
      return fail('line is not valid JSON');
    }
    const problem = checker.push(entry);
    if (problem) return fail(problem);
  }
  return { ok: true, entries: checker.entries, headHash: checker.headHash };
}

export function verifyAuditFile(path: string): VerifyResult {
  return verifyAuditText(readFileSync(path, 'utf8'));
}
