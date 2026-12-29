// Author: Animesh Kumar Dubey

/**
 * The audit log in Postgres: every replica appends to one hash chain in the audit_log table.
 *
 * An append is one transaction: lock the single audit_chain_head row (SELECT ... FOR UPDATE), read
 * the client's last entry, insert the new row, move the head. The row lock puts concurrent appends
 * from all replicas in one order, and a BEFORE INSERT trigger rejects any row that does not link to
 * the row before it. Triggers also reject UPDATE, DELETE and TRUNCATE. The entry hash is computed
 * here with the same canonical JSON as the file, and `verify-audit --db` recomputes it from the rows.
 */
import { createHash } from 'node:crypto';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { canonicalJson, GENESIS_HASH, HASH_MISMATCH, ChainChecker, entryHash, type AuditEntry, type AuditRecord, type AuditStore, type ClientLink, type Outcome, type VerifyResult } from '../audit.js';
import { withSnapshot, withTransaction, type Pool, type PoolClient } from './pool.js';

interface AuditRow {
  seq: number;
  ts: Date;
  client_id: string;
  transport: string;
  tool: string;
  args: unknown;
  outcome: Outcome;
  reason: string | null;
  latency_ms: number;
  prev_hash: string;
  hash: string;
  client_seq: number;
  client_prev_hash: string;
}

/** Rebuilds the entry exactly as it was hashed (an absent reason is left out, not null). */
export function rowToEntry(row: AuditRow): AuditEntry {
  return {
    seq: row.seq,
    ts: row.ts.toISOString(),
    client_id: row.client_id,
    transport: row.transport,
    tool: row.tool,
    args: row.args,
    outcome: row.outcome,
    ...(row.reason !== null ? { reason: row.reason } : {}),
    latency_ms: row.latency_ms,
    prev_hash: row.prev_hash,
    hash: row.hash,
  };
}

export class PgAuditStore implements AuditStore {
  readonly backend = 'postgres' as const;
  private lastSeq = 0;

  constructor(
    private readonly pool: Pool,
    private readonly clock: () => Date = () => new Date(),
  ) {}

  get entries(): number {
    return this.lastSeq;
  }

  async appendLinked(record: AuditRecord): Promise<{ entry: AuditEntry; link: ClientLink }> {
    const result = await withTransaction(this.pool, async (c) => {
      const head = await c.query<{ seq: number; hash: string }>('SELECT seq, hash FROM audit_chain_head WHERE id FOR UPDATE');
      const h = head.rows[0];
      if (!h) throw new Error('audit_chain_head is empty; run the migrations');
      const prev = await c.query<{ client_seq: number; hash: string }>(
        'SELECT client_seq, hash FROM audit_log WHERE client_id = $1 ORDER BY client_seq DESC LIMIT 1',
        [record.client_id],
      );
      const base: Omit<AuditEntry, 'hash'> = { seq: h.seq + 1, ts: this.clock().toISOString(), ...record, prev_hash: h.hash };
      const entry: AuditEntry = { ...base, hash: entryHash(base) };
      const link: ClientLink = { clientSeq: (prev.rows[0]?.client_seq ?? 0) + 1, clientPrevHash: prev.rows[0]?.hash ?? GENESIS_HASH };
      await c.query(
        `INSERT INTO audit_log (seq, ts, client_id, transport, tool, args, outcome, reason, latency_ms, prev_hash, hash, client_seq, client_prev_hash)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`,
        [
          entry.seq,
          entry.ts,
          entry.client_id,
          entry.transport,
          entry.tool,
          JSON.stringify(entry.args),
          entry.outcome,
          entry.reason ?? null,
          entry.latency_ms,
          entry.prev_hash,
          entry.hash,
          link.clientSeq,
          link.clientPrevHash,
        ],
      );
      await c.query('UPDATE audit_chain_head SET seq = $1, hash = $2 WHERE id', [entry.seq, entry.hash]);
      return { entry, link };
    });
    this.lastSeq = Math.max(this.lastSeq, result.entry.seq);
    return result;
  }

  async recent(limit: number): Promise<AuditEntry[]> {
    const { rows } = await this.pool.query<AuditRow>(
      `SELECT seq, ts, client_id, transport, tool, args, outcome, reason, latency_ms, prev_hash, hash, client_seq, client_prev_hash
       FROM audit_log ORDER BY seq DESC LIMIT $1`,
      [limit],
    );
    return rows.map(rowToEntry);
  }

  verify(): Promise<VerifyResult> {
    return verifyAuditTable(this.pool);
  }

  async status(): Promise<{ entries: number; head_hash: string }> {
    const { rows } = await this.pool.query<{ seq: number; hash: string }>('SELECT seq, hash FROM audit_chain_head WHERE id');
    const seq = rows[0]?.seq ?? 0;
    this.lastSeq = Math.max(this.lastSeq, seq);
    return { entries: seq, head_hash: rows[0]?.hash ?? GENESIS_HASH };
  }
}

/** A tool name with more U+FFFD than this is not tried. */
const MAX_REPLACED = 3;

/**
 * The entry as an earlier version of this server hashed it, for a row it could not store unchanged.
 * That version hashed a tool name with half a surrogate pair in it (such as a name cut in the middle
 * of an emoji), and the driver wrote U+FFFD in its place. The hash itself proves which half it was;
 * undefined when none fits, so any other difference is still a mismatch.
 *
 * A caller chooses the name and the arguments, so the work is bounded: the text before the name is
 * hashed once, and a name with more than MAX_REPLACED marks is not tried.
 */
function asFirstHashed(entry: AuditEntry): AuditEntry | undefined {
  const { hash, ...rest } = entry;
  const parts = entry.tool.split('\uFFFD');
  if (parts.length - 1 > MAX_REPLACED) return undefined;
  // Only ts and transport follow the name, and a quote inside a value is escaped: the last match is it.
  const text = canonicalJson({ ...rest, tool: '' });
  const at = text.lastIndexOf('"tool":""') + '"tool":"'.length;
  const beforeName = createHash('sha256').update(text.slice(0, at));
  const escaped = (s: string): string => JSON.stringify(s).slice(1, -1);
  for (let i = 1; i < parts.length; i += 1) {
    const [start, end] = [parts.slice(0, i).join('\uFFFD'), parts.slice(i).join('\uFFFD')];
    const beforeHalf = beforeName.copy().update(escaped(start));
    const afterHalf = escaped(end) + text.slice(at);
    for (let half = 0xd800; half <= 0xdfff; half += 1) {
      const digest = beforeHalf.copy().update(`\\u${half.toString(16)}${afterHalf}`).digest('hex');
      if (digest === hash) return { ...entry, tool: start + String.fromCharCode(half) + end };
    }
  }
  return undefined;
}

/**
 * Reads audit_log in seq order (keyset pages) and checks it with the same ChainChecker as the file,
 * plus each client's chain, then checks that audit_chain_head points at the last row (a deleted tail
 * would show up there). All of it is read from one snapshot, because the servers go on appending.
 * Errors report the seq as the "line". Takes a pool, or one connection to read inside its transaction.
 */
export function verifyAuditTable(db: Pool | PoolClient, pageSize = 1000): Promise<VerifyResult> {
  return 'release' in db ? verifyRows(db, pageSize) : withSnapshot(db, (c) => verifyRows(c, pageSize));
}

async function verifyRows(client: PoolClient, pageSize: number): Promise<VerifyResult> {
  const checker = new ChainChecker();
  let after = 0;
  for (;;) {
    const { rows } = await client.query<AuditRow>(
      `SELECT seq, ts, client_id, transport, tool, args, outcome, reason, latency_ms, prev_hash, hash, client_seq, client_prev_hash
       FROM audit_log WHERE seq > $1 ORDER BY seq LIMIT $2`,
      [after, pageSize],
    );
    for (const row of rows) {
      const link = { client_seq: row.client_seq, client_prev_hash: row.client_prev_hash };
      const entry = rowToEntry(row);
      let problem = checker.push(entry, link);
      if (problem === HASH_MISMATCH) {
        const original = asFirstHashed(entry);
        if (original) problem = checker.push(original, link);
        await nextTurn(); // many such rows must not keep the server from answering
      }
      if (problem) return { ok: false, entries: checker.entries, headHash: checker.headHash, error: { line: row.seq, reason: problem } };
      after = row.seq;
    }
    if (rows.length < pageSize) break;
  }
  const { rows } = await client.query<{ seq: number; hash: string }>('SELECT seq, hash FROM audit_chain_head WHERE id');
  const head = rows[0];
  if (!head || head.seq !== checker.entries || head.hash !== checker.headHash) {
    return {
      ok: false,
      entries: checker.entries,
      headHash: checker.headHash,
      error: { line: checker.entries + 1, reason: `audit_chain_head says seq ${String(head?.seq)}, the table ends at seq ${checker.entries}` },
    };
  }
  return { ok: true, entries: checker.entries, headHash: checker.headHash };
}
