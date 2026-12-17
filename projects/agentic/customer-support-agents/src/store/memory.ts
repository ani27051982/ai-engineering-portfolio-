// In-memory support store for conversations, messages, checkpoints, actions,
// approvals and audit log.
//
// Author: Animesh Kumar Dubey

import { auditHash, GENESIS_HASH, prepareAudit, verifyChain } from "./audit.js";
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
  Stats,
  SupportStore,
  TraceEvent,
} from "./types.js";

const clone = <T>(v: T): T => structuredClone(v);

/** The support store in memory: offline runs, unit tests and every evaluation scenario. */
export class MemorySupportStore implements SupportStore {
  readonly kind = "memory" as const;
  private readonly conversations = new Map<string, Conversation>();
  private readonly messages: Message[] = [];
  private readonly checkpoints: Checkpoint[] = [];
  private readonly trace: TraceEvent[] = [];
  private readonly actions = new Map<string, ActionRecord>();
  private readonly approvals = new Map<string, Approval>();
  private readonly audit: AuditEntry[] = [];
  private readonly evalRuns: EvalRunRecord[] = [];

  async createConversation(c: Conversation): Promise<void> {
    if (this.conversations.has(c.id)) throw new Error(`conversation ${c.id} exists`);
    this.conversations.set(c.id, clone(c));
  }

  async getConversation(id: string): Promise<Conversation | undefined> {
    const c = this.conversations.get(id);
    return c && clone(c);
  }

  async saveConversation(c: Conversation): Promise<void> {
    this.conversations.set(c.id, clone(c));
  }

  async listConversations(filter: { status?: string; limit?: number }): Promise<Conversation[]> {
    return [...this.conversations.values()]
      .filter((c) => !filter.status || c.status === filter.status)
      .sort((a, b) => b.updatedAt.localeCompare(a.updatedAt) || b.id.localeCompare(a.id))
      .slice(0, filter.limit ?? 50)
      .map(clone);
  }

  async addMessage(m: Message): Promise<{ message: Message; duplicate: boolean }> {
    if (m.clientMessageId) {
      const existing = this.messages.find(
        (x) => x.conversationId === m.conversationId && x.clientMessageId === m.clientMessageId,
      );
      if (existing) return { message: clone(existing), duplicate: true };
    }
    this.messages.push(clone(m));
    return { message: clone(m), duplicate: false };
  }

  async getMessage(id: string): Promise<Message | undefined> {
    const m = this.messages.find((x) => x.id === id);
    return m && clone(m);
  }

  async listMessages(conversationId: string): Promise<Message[]> {
    return this.messages.filter((m) => m.conversationId === conversationId).map(clone);
  }

  async saveCheckpoint(cp: Omit<Checkpoint, "seq">): Promise<Checkpoint> {
    const seq = this.checkpoints.filter((c) => c.conversationId === cp.conversationId).length + 1;
    const full = { ...clone(cp), seq };
    this.checkpoints.push(full);
    return clone(full);
  }

  async latestCheckpoint(conversationId: string): Promise<Checkpoint | undefined> {
    const list = this.checkpoints.filter((c) => c.conversationId === conversationId);
    const last = list[list.length - 1];
    return last && clone(last);
  }

  async countCheckpoints(conversationId: string): Promise<number> {
    return this.checkpoints.filter((c) => c.conversationId === conversationId).length;
  }

  async addTrace(e: Omit<TraceEvent, "seq">): Promise<TraceEvent> {
    const seq = this.trace.filter((t) => t.conversationId === e.conversationId).length + 1;
    const full = { ...clone(e), seq };
    this.trace.push(full);
    return clone(full);
  }

  async listTrace(conversationId: string): Promise<TraceEvent[]> {
    return this.trace.filter((t) => t.conversationId === conversationId).map(clone);
  }

  async recordAction(a: ActionRecord): Promise<{ action: ActionRecord; replayed: boolean }> {
    for (const existing of this.actions.values()) {
      if (existing.idempotencyKey === a.idempotencyKey) return { action: clone(existing), replayed: true };
    }
    this.actions.set(a.id, clone(a));
    return { action: clone(a), replayed: false };
  }

  async findActionByKey(key: string): Promise<ActionRecord | undefined> {
    for (const a of this.actions.values()) if (a.idempotencyKey === key) return clone(a);
    return undefined;
  }

  async updateAction(
    id: string,
    patch: Partial<Pick<ActionRecord, "status" | "result" | "executedAt">>,
  ): Promise<void> {
    const a = this.actions.get(id);
    if (a) Object.assign(a, clone(patch));
  }

  async getAction(id: string): Promise<ActionRecord | undefined> {
    const a = this.actions.get(id);
    return a && clone(a);
  }

  async listActions(filter: { conversationId?: string; limit?: number }): Promise<ActionRecord[]> {
    return [...this.actions.values()]
      .filter((a) => !filter.conversationId || a.conversationId === filter.conversationId)
      .sort((a, b) => a.createdAt.localeCompare(b.createdAt))
      .slice(-(filter.limit ?? 500))
      .map(clone);
  }

  async createApproval(a: Approval): Promise<Approval | undefined> {
    for (const existing of this.approvals.values()) {
      if (existing.conversationId === a.conversationId && existing.status === "pending") return undefined;
    }
    this.approvals.set(a.id, clone(a));
    const action = this.actions.get(a.actionId);
    if (action) action.approvalId = a.id;
    return clone(a);
  }

  async getApproval(id: string): Promise<Approval | undefined> {
    const a = this.approvals.get(id);
    return a && clone(a);
  }

  async listApprovals(filter: {
    status?: ApprovalStatus;
    conversationId?: string;
    limit?: number;
  }): Promise<Approval[]> {
    return [...this.approvals.values()]
      .filter(
        (a) =>
          (!filter.status || a.status === filter.status) &&
          (!filter.conversationId || a.conversationId === filter.conversationId),
      )
      .sort((a, b) => b.createdAt.localeCompare(a.createdAt))
      .slice(0, filter.limit ?? 100)
      .map(clone);
  }

  async decideApproval(
    id: string,
    status: "approved" | "rejected",
    reviewer: string,
    note: string | undefined,
    at: string,
  ): Promise<Approval | undefined> {
    const a = this.approvals.get(id);
    if (!a || a.status !== "pending") return undefined;
    Object.assign(a, { status, reviewer, decidedAt: at, ...(note ? { note } : {}) });
    return clone(a);
  }

  async appendAudit(input: AuditInput, at: string): Promise<AuditEntry> {
    const e = prepareAudit(input);
    const prev = this.audit[this.audit.length - 1];
    const base = {
      ...e,
      seq: (prev?.seq ?? 0) + 1,
      ts: at,
      prevHash: prev?.hash ?? GENESIS_HASH,
    };
    const entry: AuditEntry = { ...base, hash: auditHash(base) };
    this.audit.push(entry);
    return clone(entry);
  }

  async listAudit(filter: { conversationId?: string; limit?: number }): Promise<AuditEntry[]> {
    return this.audit
      .filter((e) => !filter.conversationId || e.conversationId === filter.conversationId)
      .slice(-(filter.limit ?? 500))
      .map(clone);
  }

  async verifyAudit(): Promise<{ ok: boolean; entries: number; brokenAt?: number }> {
    return verifyChain(this.audit);
  }

  /** Test hook: lets a test tamper with an entry to prove verification catches it. */
  tamperAudit(seq: number, data: Record<string, unknown>): void {
    const e = this.audit.find((x) => x.seq === seq);
    if (e) e.data = data;
  }

  async saveEvalRun(r: EvalRunRecord): Promise<void> {
    this.evalRuns.push(clone(r));
  }

  async latestEvalRun(): Promise<EvalRunRecord | undefined> {
    const r = this.evalRuns[this.evalRuns.length - 1];
    return r && clone(r);
  }

  async stats(): Promise<Stats> {
    const conversations: Record<string, number> = {};
    for (const c of this.conversations.values()) conversations[c.status] = (conversations[c.status] ?? 0) + 1;
    const actions: Record<string, number> = {};
    for (const a of this.actions.values()) actions[a.status] = (actions[a.status] ?? 0) + 1;
    const approvals: Record<string, number> = {};
    for (const a of this.approvals.values()) approvals[a.status] = (approvals[a.status] ?? 0) + 1;
    const resolved = [...this.conversations.values()].filter((c) => c.status === "resolved");
    return {
      conversations,
      messages: this.messages.length,
      actions,
      approvals,
      handoffs: [...this.conversations.values()].filter((c) => c.state.handoff).length,
      avgTurnsResolved: resolved.length
        ? Number((resolved.reduce((s, c) => s + c.state.turn, 0) / resolved.length).toFixed(2))
        : null,
    };
  }

  async ping(): Promise<void> {}
}
