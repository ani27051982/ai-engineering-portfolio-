// Author: Animesh Kumar Dubey

/**
 * Tamper-evident audit log: one JSON line per tool call, hash chained.
 *
 * Each entry stores the hash of the previous entry (`prev_hash`) and its own `hash`, which is the
 * SHA-256 of the canonical JSON of every other field. Editing, deleting, inserting or reordering a
 * line breaks the chain at that point. Truncating the tail is only detectable against a head hash
 * recorded elsewhere, which is why /health reports the current head. The hash has no secret in it, so
 * whoever can write the file can add an entry at its end that fits: only the file permissions (0600),
 * or the Postgres store, keep that out.
 *
 * Several processes may write one file (the HTTP server and desktop clients over stdio): an append
 * holds a lock on `<file>.lock` and first reads what the others added.
 */
import { createHash } from 'node:crypto';
import { closeSync, existsSync, fstatSync, mkdirSync, openSync, readFileSync, realpathSync } from 'node:fs';
import { dirname } from 'node:path';
import { FileLock } from './fileLock.js';
import { appendWhole, isSettled, readRange, setTailAside } from './jsonl.js';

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
const MAX_TOOL_NAME = 100;

/**
 * A tool name as the audit log stores it. The caller chooses this text, so it is cleaned before it is
 * hashed: Postgres text cannot hold a NUL or half of a surrogate pair, and a stored name that differs
 * from the hashed one would read as tampering.
 */
export function auditToolName(name: string): string {
  return name.slice(0, MAX_TOOL_NAME).replace(/[\0\p{Surrogate}]/gu, '\uFFFD');
}

/** Argument names are compared without case and punctuation, so reporterEmail is reporter_email. */
const plainName = (name: string): string => name.toLowerCase().replace(/[^a-z0-9]/g, '');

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
  const names = new Set([...sensitive].map(plainName));
  // fromEntries, not assignment: an argument called __proto__ is recorded like any other.
  return Object.fromEntries(
    Object.entries(value).map(([k, v]) => [k, names.has(plainName(k)) || SECRET_KEY_PATTERN.test(k) ? REDACTED : redactArgs(v, sensitive, depth + 1)]),
  );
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
  /** How far this process has read or written the file, and the last line up to there. */
  private end = 0;
  private lastLine = Buffer.alloc(0);
  private lock: FileLock | undefined;

  constructor(
    readonly path: string,
    private readonly clock: () => Date = () => new Date(),
    /** Waits a moment, to see whether an unfinished last line is still being written. */
    private readonly pause?: () => void,
  ) {
    mkdirSync(dirname(path), { recursive: true });
    if (!existsSync(path)) return;
    // The long first read is made without the lock: complete lines do not change any more.
    this.withOpen('r', (fd) => this.refresh(fd));
    this.withFile((fd) => {
      const intact = this.refresh(fd);
      try {
        this.repairTail(fd, intact);
      } catch (err) {
        // A full disk, for example. The next append tries again and is refused if it still cannot.
        console.warn(`audit log ${path}: the unfinished last line could not be set aside yet:`, err);
      }
    });
  }

  /** Opens the file and holds the lock that keeps other processes from appending meanwhile. */
  private withFile<T>(fn: (fd: number) => T): T {
    this.withOpen('a', () => undefined); // creates it: only a file that exists has a real path
    // The lock belongs to the file, not to the name: a process that comes through a symlink takes it too.
    const lockPath = `${realpathSync(this.path)}.lock`;
    if (this.lock?.path !== lockPath) this.lock = new FileLock(lockPath);
    return this.lock.run(() => this.withOpen('a+', fn));
  }

  private withOpen<T>(flags: string, fn: (fd: number) => T): T {
    const fd = openSync(this.path, flags, 0o600);
    try {
      return fn(fd);
    } finally {
      closeSync(fd);
    }
  }

  /**
   * Reads the lines other processes appended since the last look. Returns false when the file no
   * longer continues what this process knows (it was cut, or its last line was changed): the known
   * head is kept then, so the next entry does not fit and verification finds the place.
   */
  private refresh(fd: number): boolean {
    const size = fstatSync(fd).size;
    if (size < this.end) return false;
    if (size === this.end) return true;
    const buf = readRange(fd, this.end - this.lastLine.length, size);
    let from = this.lastLine.length;
    if (!buf.subarray(0, from).equals(this.lastLine)) return false;
    for (let nl = buf.indexOf(10, from); nl !== -1; nl = buf.indexOf(10, from)) {
      this.adopt(buf.subarray(from, nl + 1));
      from = nl + 1;
    }
    return true;
  }

  /** Makes one complete line of the file the head of the chain. */
  private adopt(line: Buffer): void {
    this.end += line.length;
    this.lastLine = Buffer.from(line);
    const entry = parseEntry(line.toString('utf8'));
    if (!entry) return; // a damaged line is reported by verify-audit; it does not stop the server
    this.seq = entry.seq;
    this.head = entry.hash;
    // Per-client heads, so the per-client chain in Kafka events continues across restarts.
    this.clientHeads.set(entry.client_id, { count: (this.clientHeads.get(entry.client_id)?.count ?? 0) + 1, hash: entry.hash });
  }

  /**
   * Leaves the file ending in a newline. After a crash or a full disk it can end in half a line: that
   * is moved to `<file>.torn-<time>`, because an entry that was never complete is not part of the log.
   * A tail that still changes belongs to a live writer that does not take this lock (an earlier version,
   * another mount of the same file): nothing is cut then, and the append is refused if it goes on.
   */
  private repairTail(fd: number, intact: boolean): void {
    let size = fstatSync(fd).size;
    if (!intact) {
      if (size > 0 && readRange(fd, size - 1, size)[0] !== 10) appendWhole(fd, '\n');
      return;
    }
    for (let tries = 0; size !== this.end && !isSettled(fd, this.end, this.pause); tries += 1) {
      if (tries === 5) throw new Error(`${this.path} is being written by a process that does not hold ${this.lock?.path}`);
      if (!this.refresh(fd)) return this.repairTail(fd, false);
      size = fstatSync(fd).size;
    }
    if (size === this.end) return;
    if (parseEntry(readRange(fd, this.end, size).toString('utf8'))) {
      appendWhole(fd, '\n'); // only the newline was missing
      this.refresh(fd);
      return;
    }
    const aside = setTailAside(fd, this.path, this.end);
    console.warn(`audit log ${this.path}: a write was cut off after entry ${this.seq}; the unfinished line was moved to ${aside}`);
  }

  /** Chain length as of the last entry this process wrote or read. */
  get entries(): number {
    return this.seq;
  }

  get headHash(): string {
    return this.head;
  }

  status(): { entries: number; head_hash: string } {
    if (existsSync(this.path)) this.withFile((fd) => this.refresh(fd));
    return { entries: this.seq, head_hash: this.head };
  }

  recent(limit: number): AuditEntry[] {
    if (!existsSync(this.path)) return [];
    const lines = readFileSync(this.path, 'utf8').split('\n').filter((l) => l.trim() !== '');
    // a damaged line is reported by verify(); the listing skips it
    return lines
      .slice(-limit)
      .reverse()
      .map(parseEntry)
      .filter((e) => e !== undefined);
  }

  /**
   * Checks the file, and that it still holds the head this process knows: a tail cut off or a chain
   * computed again while the server runs is found without a head hash stored elsewhere.
   */
  verify(): VerifyResult {
    const known = this.status();
    return existsSync(this.path) ? verifyAuditFile(this.path, known) : verifyAuditText('', known);
  }

  /** Appends synchronously, so entries from concurrent requests are chained in a single order. */
  append(record: AuditRecord): AuditEntry {
    return this.appendLinked(record).entry;
  }

  /** Like append, and also returns the entry's place in its client's own chain. */
  appendLinked(record: AuditRecord): { entry: AuditEntry; link: ClientLink } {
    return this.withFile((fd) => {
      this.repairTail(fd, this.refresh(fd));
      const base: Omit<AuditEntry, 'hash'> = {
        seq: this.seq + 1,
        ts: this.clock().toISOString(),
        ...record,
        prev_hash: this.head,
      };
      const entry: AuditEntry = { ...base, hash: entryHash(base) };
      const line = `${JSON.stringify(entry)}\n`;
      appendWhole(fd, line);
      const prev = this.clientHeads.get(entry.client_id);
      const link: ClientLink = { clientSeq: (prev?.count ?? 0) + 1, clientPrevHash: prev?.hash ?? GENESIS_HASH };
      this.adopt(Buffer.from(line, 'utf8'));
      this.end = fstatSync(fd).size;
      return { entry, link };
    });
  }
}

/** The entry on one line, or undefined when the line is not one. */
function parseEntry(line: string): AuditEntry | undefined {
  try {
    const value = JSON.parse(line) as AuditEntry | null;
    return typeof value?.seq === 'number' && typeof value.hash === 'string' ? value : undefined;
  } catch {
    return undefined;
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
  /** Bytes of an unfinished last line (a write in progress or cut off by a crash); not an entry. */
  unfinishedBytes?: number;
}

export const HASH_MISMATCH = 'hash does not match the entry contents';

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
    if (entryHash(rest) !== hash) return HASH_MISMATCH;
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

/**
 * True for the start of the entry with this seq: what a crash leaves when it cuts a write off. Some
 * file systems fill the lost part with zero bytes. Anything else at the end of a file is damage.
 */
function isUnfinishedEntry(rest: string, seq: number): boolean {
  const text = rest.replace(/\0+$/, '');
  const start = `{"seq":${seq},"ts":"`;
  return !parseEntry(rest) && (text.startsWith(start) || start.startsWith(text));
}

/**
 * Re-computes the chain over the whole file and reports the first line that does not fit. With
 * `known`, a head seen earlier, the file must also contain that entry.
 */
export function verifyAuditText(text: string, known?: { entries: number; head_hash: string }): VerifyResult {
  const lines = text.split('\n');
  const rest = lines.pop() ?? ''; // what follows the last newline
  const checker = new ChainChecker();
  const fail = (line: number, reason: string): VerifyResult => ({
    ok: false,
    entries: checker.entries,
    headHash: checker.headHash,
    error: { line, reason },
  });
  const unfinished = rest !== '' && isUnfinishedEntry(rest, lines.length + 1);
  if (rest !== '' && !unfinished) lines.push(rest);
  for (const [i, line] of lines.entries()) {
    let entry: AuditEntry | null;
    try {
      entry = JSON.parse(line) as AuditEntry | null;
    } catch {
      return fail(i + 1, 'line is not valid JSON');
    }
    if (entry === null || typeof entry !== 'object') return fail(i + 1, 'line is not an audit entry');
    const problem = checker.push(entry);
    if (problem) return fail(i + 1, problem);
    if (checker.entries === known?.entries && checker.headHash !== known.head_hash) {
      return fail(i + 1, `the chain was computed again: entry ${known.entries} is not the one this server recorded`);
    }
  }
  if (known && checker.entries < known.entries) {
    return fail(lines.length + 1, `the file ends at entry ${checker.entries}, but this server has recorded entry ${known.entries}`);
  }
  return {
    ok: true,
    entries: checker.entries,
    headHash: checker.headHash,
    ...(unfinished ? { unfinishedBytes: Buffer.byteLength(rest, 'utf8') } : {}),
  };
}

export function verifyAuditFile(path: string, known?: { entries: number; head_hash: string }): VerifyResult {
  const result = verifyAuditText(readFileSync(path, 'utf8'), known);
  // The file may be in use: a half line can be replaced while it is being read. Real damage is still
  // there on a second look.
  return result.ok ? result : verifyAuditText(readFileSync(path, 'utf8'), known);
}
