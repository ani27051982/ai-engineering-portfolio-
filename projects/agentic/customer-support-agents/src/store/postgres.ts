// Postgres support store for conversations, messages, checkpoints, actions,
// approvals and audit entries.
//
// Author: Animesh Kumar Dubey

import type pg from "pg";
import { inTransaction, iso } from "../db/pool.js";
import { storable, storableJson } from "../util/text.js";
import { ConversationStateSchema, TurnStateSchema } from "../agents/state.js";
import { auditHash, prepareAudit, verifyChain } from "./audit.js";
import { SupersededError } from "./types.js";
import type {
  ActionRecord,
  Approval,
  ApprovalStatus,
  AuditEntry,
  AuditInput,
  Checkpoint,
  Conversation,
  EvalRunRecord,
  Message,
  OutboxEvent,
  Stats,
  SupportStore,
  TraceEvent,
} from "./types.js";

type Row = Record<string, unknown>;

function toConversation(r: Row): Conversation {
  return {
    id: String(r.id),
    status: r.status as Conversation["status"],
    channel: String(r.channel),
    ...(r.customer_name ? { customerName: String(r.customer_name) } : {}),
    ...(r.customer_id ? { customerId: String(r.customer_id) } : {}),
    state: ConversationStateSchema.parse(r.state),
    createdAt: iso(r.created_at),
    updatedAt: iso(r.updated_at),
  };
}

function toMessage(r: Row): Message {
  return {
    id: String(r.id),
    conversationId: String(r.conversation_id),
    turn: Number(r.turn),
    role: r.role as Message["role"],
    ...(r.agent ? { agent: String(r.agent) } : {}),
    text: String(r.text),
    ...(r.client_message_id ? { clientMessageId: String(r.client_message_id) } : {}),
    createdAt: iso(r.created_at),
  };
}

function toCheckpoint(r: Row): Checkpoint {
  return {
    conversationId: String(r.conversation_id),
    seq: Number(r.seq),
    turn: Number(r.turn),
    node: r.node as Checkpoint["node"],
    turnState: TurnStateSchema.parse(r.turn_state),
    state: ConversationStateSchema.parse(r.state),
    createdAt: iso(r.created_at),
  };
}

function toTrace(r: Row): TraceEvent {
  return {
    conversationId: String(r.conversation_id),
    seq: Number(r.seq),
    turn: Number(r.turn),
    type: r.type as TraceEvent["type"],
    ...(r.agent ? { agent: String(r.agent) } : {}),
    data: r.data as Record<string, unknown>,
    at: iso(r.at),
  };
}

function toAction(r: Row): ActionRecord {
  return {
    id: String(r.id),
    conversationId: String(r.conversation_id),
    turn: Number(r.turn),
    agent: String(r.agent),
    tool: String(r.tool),
    args: r.args as Record<string, unknown>,
    idempotencyKey: String(r.idempotency_key),
    status: r.status as ActionRecord["status"],
    ...(r.amount_cents !== null ? { amountCents: Number(r.amount_cents) } : {}),
    rules: r.rules as string[],
    reasons: r.reasons as string[],
    ...(r.result ? { result: r.result as Record<string, unknown> } : {}),
    ...(r.approval_id ? { approvalId: String(r.approval_id) } : {}),
    createdAt: iso(r.created_at),
    ...(r.executed_at ? { executedAt: iso(r.executed_at) } : {}),
  };
}

function toApproval(r: Row): Approval {
  return {
    id: String(r.id),
    conversationId: String(r.conversation_id),
    actionId: String(r.action_id),
    tool: String(r.tool),
    args: r.args as Record<string, unknown>,
    amountCents: Number(r.amount_cents),
    reasons: r.reasons as string[],
    requestedBy: String(r.requested_by),
    status: r.status as ApprovalStatus,
    createdAt: iso(r.created_at),
    ...(r.decided_at ? { decidedAt: iso(r.decided_at) } : {}),
    ...(r.reviewer ? { reviewer: String(r.reviewer) } : {}),
    ...(r.note ? { note: String(r.note) } : {}),
    ...(r.settled_at ? { settledAt: iso(r.settled_at) } : {}),
    ...(r.failure ? { failure: String(r.failure) } : {}),
  };
}

function toAudit(r: Row): AuditEntry {
  return {
    seq: Number(r.seq),
    ts: iso(r.ts),
    ...(r.conversation_id ? { conversationId: String(r.conversation_id) } : {}),
    actor: String(r.actor),
    event: String(r.event),
    data: r.data as Record<string, unknown>,
    prevHash: String(r.prev_hash),
    hash: String(r.hash),
  };
}

const isDuplicate = (err: unknown): boolean => (err as { code?: string }).code === "23505";

/** Appends one entry in the caller's transaction. The head row's lock serialises every writer. */
async function appendEntry(c: pg.PoolClient, input: AuditInput, at: string): Promise<AuditEntry> {
  const e = prepareAudit(input);
  const head = await c.query<{ seq: string; hash: string }>("SELECT seq, hash FROM audit_head WHERE id FOR UPDATE");
  const prev = head.rows[0]!;
  const base = { ...e, seq: Number(prev.seq) + 1, ts: new Date(at).toISOString(), prevHash: prev.hash };
  const entry: AuditEntry = { ...base, hash: auditHash(base) };
  await c.query(
    `INSERT INTO audit_log (seq, ts, conversation_id, actor, event, data, prev_hash, hash) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
    [
      entry.seq,
      entry.ts,
      entry.conversationId ?? null,
      entry.actor,
      entry.event,
      JSON.stringify(entry.data),
      entry.prevHash,
      entry.hash,
    ],
  );
  await c.query("UPDATE audit_head SET seq = $1, hash = $2 WHERE id", [entry.seq, entry.hash]);
  return entry;
}

async function insertEvent(q: Pick<pg.PoolClient, "query">, e: OutboxEvent): Promise<void> {
  await q.query("INSERT INTO outbox (id, topic, key, payload) VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO NOTHING", [
    e.id,
    e.topic,
    e.key,
    storableJson(e.payload),
  ]);
}

/** The support store in Postgres. Sequence numbers per conversation are assigned inside the insert. */
export class PostgresSupportStore implements SupportStore {
  readonly kind = "postgres" as const;
  constructor(private readonly pool: pg.Pool) {}

  async createConversation(c: Conversation): Promise<void> {
    await this.pool.query(
      `INSERT INTO conversations (id, status, channel, customer_name, customer_id, state, created_at, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
      [
        c.id,
        c.status,
        c.channel,
        c.customerName ?? null,
        c.customerId ?? null,
        storableJson(c.state),
        c.createdAt,
        c.updatedAt,
      ],
    );
  }

  async getConversation(id: string): Promise<Conversation | undefined> {
    const { rows } = await this.pool.query<Row>("SELECT * FROM conversations WHERE id = $1", [id]);
    return rows[0] && toConversation(rows[0]);
  }

  async saveConversation(c: Conversation): Promise<void> {
    await this.pool.query(
      `UPDATE conversations SET status = $2, customer_name = $3, customer_id = $4, state = $5, updated_at = $6 WHERE id = $1`,
      [
        c.id,
        c.status,
        c.customerName ?? null,
        c.state.customer.customerId ?? c.customerId ?? null,
        storableJson(c.state),
        c.updatedAt,
      ],
    );
  }

  async listConversations(filter: { status?: string; limit?: number }): Promise<Conversation[]> {
    const { rows } = await this.pool.query<Row>(
      `SELECT * FROM conversations WHERE ($1::text IS NULL OR status = $1) ORDER BY updated_at DESC, id DESC LIMIT $2`,
      [filter.status ?? null, filter.limit ?? 50],
    );
    return rows.map(toConversation);
  }

  addCustomerMessage(m: Omit<Message, "turn" | "role">): Promise<{ message: Message; duplicate: boolean }> {
    return inTransaction(this.pool, async (c) => {
      // Locks the conversation: messages that arrive together get their turn numbers one after the other.
      const locked = await c.query("SELECT 1 FROM conversations WHERE id = $1 FOR NO KEY UPDATE", [m.conversationId]);
      if (locked.rowCount !== 1) throw new Error(`conversation ${m.conversationId} not found`);
      if (m.clientMessageId) {
        const seen = await c.query<Row>(
          "SELECT * FROM messages WHERE conversation_id = $1 AND client_message_id = $2",
          [m.conversationId, storable(m.clientMessageId)],
        );
        if (seen.rows[0]) return { message: toMessage(seen.rows[0]), duplicate: true };
      }
      const { rows } = await c.query<Row>(
        `INSERT INTO messages (id, conversation_id, turn, role, text, client_message_id, created_at)
         VALUES ($1, $2, (SELECT coalesce(max(turn), 0) + 1 FROM messages WHERE conversation_id = $2 AND role = 'customer'),
                 'customer', $3, $4, $5) RETURNING *`,
        [m.id, m.conversationId, storable(m.text), m.clientMessageId ? storable(m.clientMessageId) : null, m.createdAt],
      );
      await c.query("UPDATE conversations SET updated_at = $2 WHERE id = $1", [m.conversationId, m.createdAt]);
      return { message: toMessage(rows[0]!), duplicate: false };
    });
  }

  async addMessage(m: Message): Promise<{ message: Message; duplicate: boolean }> {
    const { rows } = await this.pool.query<Row>(
      `INSERT INTO messages (id, conversation_id, turn, role, agent, text, client_message_id, created_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
       ON CONFLICT DO NOTHING RETURNING *`,
      [
        m.id,
        m.conversationId,
        m.turn,
        m.role,
        m.agent ? storable(m.agent) : null,
        storable(m.text),
        m.clientMessageId ? storable(m.clientMessageId) : null,
        m.createdAt,
      ],
    );
    if (rows[0]) return { message: toMessage(rows[0]), duplicate: false };
    const existing = await this.pool.query<Row>(
      "SELECT * FROM messages WHERE id = $1 OR (conversation_id = $2 AND client_message_id = $3) LIMIT 1",
      [m.id, m.conversationId, m.clientMessageId ? storable(m.clientMessageId) : null],
    );
    return { message: toMessage(existing.rows[0]!), duplicate: true };
  }

  async getMessage(id: string): Promise<Message | undefined> {
    const { rows } = await this.pool.query<Row>("SELECT * FROM messages WHERE id = $1", [id]);
    return rows[0] && toMessage(rows[0]);
  }

  async listMessages(conversationId: string): Promise<Message[]> {
    const { rows } = await this.pool.query<Row>("SELECT * FROM messages WHERE conversation_id = $1 ORDER BY seq", [
      conversationId,
    ]);
    return rows.map(toMessage);
  }

  async saveCheckpoint(cp: Omit<Checkpoint, "seq">, after?: number): Promise<Checkpoint> {
    try {
      const { rows } = await this.pool.query<Row>(
        `INSERT INTO checkpoints (conversation_id, seq, turn, node, turn_state, state, created_at)
         VALUES ($1, coalesce($7::integer, (SELECT coalesce(max(seq), 0) FROM checkpoints WHERE conversation_id = $1)) + 1,
                 $2, $3, $4, $5, $6)
         RETURNING *`,
        [
          cp.conversationId,
          cp.turn,
          cp.node,
          storableJson(cp.turnState),
          storableJson(cp.state),
          cp.createdAt,
          after ?? null,
        ],
      );
      return toCheckpoint(rows[0]!);
    } catch (err) {
      if (isDuplicate(err))
        throw new SupersededError(`conversation ${cp.conversationId} was continued by another process`);
      throw err;
    }
  }

  async latestCheckpoint(conversationId: string): Promise<Checkpoint | undefined> {
    const { rows } = await this.pool.query<Row>(
      "SELECT * FROM checkpoints WHERE conversation_id = $1 ORDER BY seq DESC LIMIT 1",
      [conversationId],
    );
    return rows[0] && toCheckpoint(rows[0]);
  }

  async listInterrupted(): Promise<Checkpoint[]> {
    const { rows } = await this.pool.query<Row>(
      `SELECT * FROM (SELECT DISTINCT ON (conversation_id) * FROM checkpoints ORDER BY conversation_id, seq DESC) latest
       WHERE node <> 'done' ORDER BY created_at`,
    );
    return rows.map(toCheckpoint);
  }

  async countCheckpoints(conversationId: string): Promise<number> {
    const { rows } = await this.pool.query<{ n: string }>(
      "SELECT count(*) AS n FROM checkpoints WHERE conversation_id = $1",
      [conversationId],
    );
    return Number(rows[0]?.n ?? 0);
  }

  async addTrace(e: Omit<TraceEvent, "seq">): Promise<TraceEvent> {
    // Two writers of one conversation are rare (the turn lock), and then the primary key refuses the
    // second one's number: it takes the next.
    for (let attempt = 1; ; attempt++) {
      try {
        const { rows } = await this.pool.query<Row>(
          `INSERT INTO trace_events (conversation_id, seq, turn, type, agent, data, at)
           VALUES ($1, (SELECT coalesce(max(seq), 0) + 1 FROM trace_events WHERE conversation_id = $1), $2, $3, $4, $5, $6)
           RETURNING *`,
          [e.conversationId, e.turn, e.type, e.agent ?? null, storableJson(e.data), e.at],
        );
        return toTrace(rows[0]!);
      } catch (err) {
        if (!isDuplicate(err) || attempt >= 50) throw err;
      }
    }
  }

  async listTrace(conversationId: string): Promise<TraceEvent[]> {
    const { rows } = await this.pool.query<Row>("SELECT * FROM trace_events WHERE conversation_id = $1 ORDER BY seq", [
      conversationId,
    ]);
    return rows.map(toTrace);
  }

  async recordAction(a: ActionRecord): Promise<{ action: ActionRecord; replayed: boolean }> {
    const { rows } = await this.pool.query<Row>(
      `INSERT INTO actions (id, conversation_id, turn, agent, tool, args, idempotency_key, status, amount_cents, rules, reasons, result, approval_id, created_at, executed_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
       ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`,
      [
        a.id,
        a.conversationId,
        a.turn,
        a.agent,
        a.tool,
        storableJson(a.args),
        a.idempotencyKey,
        a.status,
        a.amountCents ?? null,
        a.rules,
        a.reasons,
        a.result ? storableJson(a.result) : null,
        a.approvalId ?? null,
        a.createdAt,
        a.executedAt ?? null,
      ],
    );
    if (rows[0]) return { action: toAction(rows[0]), replayed: false };
    const existing = await this.pool.query<Row>("SELECT * FROM actions WHERE idempotency_key = $1", [a.idempotencyKey]);
    return { action: toAction(existing.rows[0]!), replayed: true };
  }

  async findActionByKey(key: string): Promise<ActionRecord | undefined> {
    const { rows } = await this.pool.query<Row>("SELECT * FROM actions WHERE idempotency_key = $1", [key]);
    return rows[0] && toAction(rows[0]);
  }

  async updateAction(
    id: string,
    patch: Partial<Pick<ActionRecord, "status" | "result" | "executedAt">>,
  ): Promise<void> {
    await this.pool.query(
      `UPDATE actions SET status = coalesce($2, status), result = coalesce($3, result), executed_at = coalesce($4, executed_at) WHERE id = $1`,
      [id, patch.status ?? null, patch.result ? storableJson(patch.result) : null, patch.executedAt ?? null],
    );
  }

  completeAction(
    id: string,
    done: { result: Record<string, unknown>; executedAt: string },
    audit: AuditInput,
    event?: OutboxEvent,
  ): Promise<boolean> {
    return inTransaction(this.pool, async (c) => {
      const { rowCount } = await c.query(
        `UPDATE actions SET status = 'executed', result = $2, executed_at = $3
         WHERE id = $1 AND NOT (status = 'executed' AND result IS NOT NULL AND executed_at IS NOT NULL)`,
        [id, storableJson(done.result), done.executedAt],
      );
      if (rowCount !== 1) return false;
      if (event) await insertEvent(c, event);
      await appendEntry(c, audit, done.executedAt);
      return true;
    });
  }

  async listUnfinishedActions(after?: Pick<ActionRecord, "id" | "createdAt">): Promise<ActionRecord[]> {
    const { rows } = await this.pool.query<Row>(
      `SELECT * FROM actions WHERE approval_id IS NULL
         AND (status = 'executing' OR (status = 'executed' AND (result IS NULL OR executed_at IS NULL)))
         AND ($1::timestamptz IS NULL OR (created_at, id) > ($1, $2))
       ORDER BY created_at, id LIMIT 100`,
      [after?.createdAt ?? null, after?.id ?? null],
    );
    return rows.map(toAction);
  }

  async getAction(id: string): Promise<ActionRecord | undefined> {
    const { rows } = await this.pool.query<Row>("SELECT * FROM actions WHERE id = $1", [id]);
    return rows[0] && toAction(rows[0]);
  }

  async listActions(filter: { conversationId?: string; limit?: number }): Promise<ActionRecord[]> {
    const { rows } = await this.pool.query<Row>(
      `SELECT * FROM (SELECT * FROM actions WHERE ($1::text IS NULL OR conversation_id = $1) ORDER BY created_at DESC, id DESC LIMIT $2) a
       ORDER BY created_at, id`,
      [filter.conversationId ?? null, filter.limit ?? 500],
    );
    return rows.map(toAction);
  }

  createApproval(a: Approval): Promise<Approval | undefined> {
    return inTransaction(this.pool, async (c) => {
      const { rows } = await c.query<Row>(
        `INSERT INTO approvals (id, conversation_id, action_id, tool, args, amount_cents, reasons, requested_by, status, created_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
         ON CONFLICT (conversation_id) WHERE status = 'pending' DO NOTHING RETURNING *`,
        [
          a.id,
          a.conversationId,
          a.actionId,
          a.tool,
          storableJson(a.args),
          a.amountCents,
          a.reasons,
          a.requestedBy,
          a.status,
          a.createdAt,
        ],
      );
      if (rows[0]) await c.query("UPDATE actions SET approval_id = $2 WHERE id = $1", [a.actionId, a.id]);
      return rows[0] && toApproval(rows[0]);
    });
  }

  async getApproval(id: string): Promise<Approval | undefined> {
    const { rows } = await this.pool.query<Row>("SELECT * FROM approvals WHERE id = $1", [id]);
    return rows[0] && toApproval(rows[0]);
  }

  async listApprovals(filter: {
    status?: ApprovalStatus;
    conversationId?: string;
    limit?: number;
  }): Promise<Approval[]> {
    const { rows } = await this.pool.query<Row>(
      `SELECT * FROM approvals WHERE ($1::text IS NULL OR status = $1) AND ($2::text IS NULL OR conversation_id = $2)
       ORDER BY created_at DESC, id DESC LIMIT $3`,
      [filter.status ?? null, filter.conversationId ?? null, filter.limit ?? 100],
    );
    return rows.map(toApproval);
  }

  decideApproval(
    id: string,
    status: "approved" | "rejected",
    reviewer: string,
    note: string | undefined,
    at: string,
    audit?: AuditInput,
  ): Promise<Approval | undefined> {
    // The status guard makes the decision a compare-and-set: two reviewers cannot both decide.
    return inTransaction(this.pool, async (c) => {
      const { rows } = await c.query<Row>(
        `UPDATE approvals SET status = $2, reviewer = $3, note = $4, decided_at = $5 WHERE id = $1 AND status = 'pending' RETURNING *`,
        [id, status, storable(reviewer), note ? storable(note) : null, at],
      );
      if (!rows[0]) return undefined;
      if (audit) await appendEntry(c, audit, at);
      return toApproval(rows[0]);
    });
  }

  async settleApproval(id: string, at: string, failure?: string): Promise<void> {
    await this.pool.query("UPDATE approvals SET settled_at = $2, failure = $3 WHERE id = $1", [
      id,
      at,
      failure ?? null,
    ]);
  }

  async listUnsettledApprovals(): Promise<Approval[]> {
    const { rows } = await this.pool.query<Row>(
      "SELECT * FROM approvals WHERE status <> 'pending' AND settled_at IS NULL ORDER BY decided_at LIMIT 100",
    );
    return rows.map(toApproval);
  }

  async enqueueEvent(e: OutboxEvent): Promise<void> {
    await insertEvent(this.pool, e);
  }

  drainEvents(publish: (e: OutboxEvent) => Promise<void>): Promise<number> {
    return inTransaction(this.pool, async (c) => {
      // One drainer at a time across all processes, so events of one key keep their order.
      const lock = await c.query<{ ok: boolean }>(
        "SELECT pg_try_advisory_xact_lock(hashtext('customer-support-agents.outbox')) AS ok",
      );
      if (!lock.rows[0]?.ok) return 0;
      const { rows } = await c.query<Row>("SELECT * FROM outbox ORDER BY seq LIMIT 100");
      let sent = 0;
      for (const r of rows) {
        const event = { id: r.id, topic: r.topic, key: r.key, payload: r.payload } as OutboxEvent;
        try {
          await publish(event);
        } catch (err) {
          if (sent === 0) throw err;
          break; // keep what was sent; the rest is tried again
        }
        await c.query("DELETE FROM outbox WHERE seq = $1", [r.seq]);
        sent += 1;
      }
      return sent;
    });
  }

  appendAudit(input: AuditInput, at: string): Promise<AuditEntry> {
    return inTransaction(this.pool, (c) => appendEntry(c, input, at));
  }

  async listAudit(filter: { conversationId?: string; limit?: number }): Promise<AuditEntry[]> {
    const { rows } = await this.pool.query<Row>(
      `SELECT * FROM (SELECT * FROM audit_log WHERE ($1::text IS NULL OR conversation_id = $1) ORDER BY seq DESC LIMIT $2) a ORDER BY seq`,
      [filter.conversationId ?? null, filter.limit ?? 500],
    );
    return rows.map(toAudit);
  }

  async verifyAudit(): Promise<{ ok: boolean; entries: number; brokenAt?: number }> {
    // One snapshot for both tables: entries appended meanwhile are in neither.
    return inTransaction(
      this.pool,
      async (c) => {
        const { rows } = await c.query<Row>("SELECT * FROM audit_log ORDER BY seq");
        const head = await c.query<{ seq: string; hash: string }>("SELECT seq, hash FROM audit_head WHERE id");
        const h = head.rows[0];
        return verifyChain(rows.map(toAudit), h && { seq: Number(h.seq), hash: h.hash });
      },
      "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
    );
  }

  async saveEvalRun(r: EvalRunRecord): Promise<void> {
    await this.pool.query("INSERT INTO eval_runs (id, created_at, report) VALUES ($1, $2, $3)", [
      r.id,
      r.createdAt,
      storableJson(r.report),
    ]);
  }

  async latestEvalRun(): Promise<EvalRunRecord | undefined> {
    const { rows } = await this.pool.query<Row>("SELECT * FROM eval_runs ORDER BY created_at DESC LIMIT 1");
    const r = rows[0];
    return r && { id: String(r.id), createdAt: iso(r.created_at), report: r.report as Record<string, unknown> };
  }

  async stats(): Promise<Stats> {
    const [conv, msgs, actions, approvals, handoffs, avg] = await Promise.all([
      this.pool.query<{ status: string; n: string }>("SELECT status, count(*) AS n FROM conversations GROUP BY status"),
      this.pool.query<{ n: string }>("SELECT count(*) AS n FROM messages"),
      this.pool.query<{ status: string; n: string }>("SELECT status, count(*) AS n FROM actions GROUP BY status"),
      this.pool.query<{ status: string; n: string }>("SELECT status, count(*) AS n FROM approvals GROUP BY status"),
      this.pool.query<{ n: string }>("SELECT count(*) AS n FROM conversations WHERE state ? 'handoff'"),
      this.pool.query<{ avg: string | null }>(
        "SELECT avg((state->>'turn')::numeric) AS avg FROM conversations WHERE status = 'resolved'",
      ),
    ]);
    const group = (rows: { status: string; n: string }[]) =>
      Object.fromEntries(rows.map((r) => [r.status, Number(r.n)]));
    const a = avg.rows[0]?.avg;
    return {
      conversations: group(conv.rows),
      messages: Number(msgs.rows[0]?.n ?? 0),
      actions: group(actions.rows),
      approvals: group(approvals.rows),
      handoffs: Number(handoffs.rows[0]?.n ?? 0),
      avgTurnsResolved: a === null || a === undefined ? null : Number(Number(a).toFixed(2)),
    };
  }

  async ping(): Promise<void> {
    await this.pool.query("SELECT 1");
  }
}
