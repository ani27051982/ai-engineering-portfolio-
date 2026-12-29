// In-memory support store for conversations, messages, checkpoints, actions,
// approvals and audit log.
//
// Author: Animesh Kumar Dubey

import { type AuditHead, auditHash, GENESIS_HASH, prepareAudit, verifyChain } from "./audit.js";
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
  private auditHead: AuditHead = { seq: 0, hash: GENESIS_HASH };
  private readonly outbox: OutboxEvent[] = [];
  private draining = false;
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

  async addCustomerMessage(m: Omit<Message, "turn" | "role">): Promise<{ message: Message; duplicate: boolean }> {
    const existing = this.repeated(m);
    if (existing) return { message: clone(existing), duplicate: true };
    const conversation = this.conversations.get(m.conversationId);
    if (!conversation) throw new Error(`conversation ${m.conversationId} not found`);
    const turns = this.messages.filter((x) => x.conversationId === m.conversationId && x.role === "customer");
    const message: Message = { ...clone(m), role: "customer", turn: Math.max(0, ...turns.map((x) => x.turn)) + 1 };
    this.messages.push(message);
    conversation.updatedAt = m.createdAt;
    return { message: clone(message), duplicate: false };
  }

  private repeated(m: Pick<Message, "id" | "conversationId" | "clientMessageId">): Message | undefined {
    return this.messages.find(
      (x) =>
        x.id === m.id ||
        (m.clientMessageId !== undefined &&
          x.conversationId === m.conversationId &&
          x.clientMessageId === m.clientMessageId),
    );
  }

  async addMessage(m: Message): Promise<{ message: Message; duplicate: boolean }> {
    const existing = this.repeated(m);
    if (existing) return { message: clone(existing), duplicate: true };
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

  async saveCheckpoint(cp: Omit<Checkpoint, "seq">, after?: number): Promise<Checkpoint> {
    const seq = this.checkpoints.filter((c) => c.conversationId === cp.conversationId).length + 1;
    if (after !== undefined && seq !== after + 1)
      throw new SupersededError(`conversation ${cp.conversationId} was continued by another process`);
    const full = { ...clone(cp), seq };
    this.checkpoints.push(full);
    return clone(full);
  }

  async latestCheckpoint(conversationId: string): Promise<Checkpoint | undefined> {
    const list = this.checkpoints.filter((c) => c.conversationId === conversationId);
    const last = list[list.length - 1];
    return last && clone(last);
  }

  async listInterrupted(): Promise<Checkpoint[]> {
    const latest = new Map(this.checkpoints.map((c) => [c.conversationId, c]));
    return [...latest.values()].filter((c) => c.node !== "done").map(clone);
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

  async completeAction(
    id: string,
    done: { result: Record<string, unknown>; executedAt: string },
    audit: AuditInput,
    event?: OutboxEvent,
  ): Promise<boolean> {
    const a = this.actions.get(id);
    if (!a || (a.status === "executed" && a.result && a.executedAt)) return false;
    Object.assign(a, { status: "executed", result: clone(done.result), executedAt: done.executedAt });
    this.append(audit, done.executedAt);
    if (event) this.push(event);
    return true;
  }

  async listUnfinishedActions(after?: Pick<ActionRecord, "id" | "createdAt">): Promise<ActionRecord[]> {
    const order = (a: Pick<ActionRecord, "id" | "createdAt">, b: Pick<ActionRecord, "id" | "createdAt">) =>
      a.createdAt.localeCompare(b.createdAt) || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
    return [...this.actions.values()]
      .filter((a) => !a.approvalId)
      .filter((a) => a.status === "executing" || (a.status === "executed" && !(a.result && a.executedAt)))
      .filter((a) => !after || order(a, after) > 0)
      .sort(order)
      .slice(0, 100)
      .map(clone);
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
    audit?: AuditInput,
  ): Promise<Approval | undefined> {
    const a = this.approvals.get(id);
    if (!a || a.status !== "pending") return undefined;
    Object.assign(a, { status, reviewer, decidedAt: at, ...(note ? { note } : {}) });
    if (audit) this.append(audit, at);
    return clone(a);
  }

  async settleApproval(id: string, at: string, failure?: string): Promise<void> {
    const a = this.approvals.get(id);
    if (a) Object.assign(a, { settledAt: at, ...(failure ? { failure } : {}) });
  }

  async listUnsettledApprovals(): Promise<Approval[]> {
    return [...this.approvals.values()].filter((a) => a.status !== "pending" && !a.settledAt).map(clone);
  }

  private push(e: OutboxEvent): void {
    if (!this.outbox.some((x) => x.id === e.id)) this.outbox.push(clone(e));
  }

  async enqueueEvent(e: OutboxEvent): Promise<void> {
    this.push(e);
  }

  async drainEvents(publish: (e: OutboxEvent) => Promise<void>): Promise<number> {
    if (this.draining) return 0;
    this.draining = true;
    let sent = 0;
    try {
      for (let next = this.outbox[0]; next; next = this.outbox[0]) {
        await publish(clone(next));
        this.outbox.shift();
        sent += 1;
      }
    } finally {
      this.draining = false;
    }
    return sent;
  }

  async appendAudit(input: AuditInput, at: string): Promise<AuditEntry> {
    return this.append(input, at);
  }

  private append(input: AuditInput, at: string): AuditEntry {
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
    this.auditHead = { seq: entry.seq, hash: entry.hash };
    return clone(entry);
  }

  async listAudit(filter: { conversationId?: string; limit?: number }): Promise<AuditEntry[]> {
    return this.audit
      .filter((e) => !filter.conversationId || e.conversationId === filter.conversationId)
      .slice(-(filter.limit ?? 500))
      .map(clone);
  }

  async verifyAudit(): Promise<{ ok: boolean; entries: number; brokenAt?: number }> {
    return verifyChain(this.audit, this.auditHead);
  }

  /** Test hook: lets a test tamper with an entry to prove verification catches it. */
  tamperAudit(seq: number, data: Record<string, unknown>): void {
    const e = this.audit.find((x) => x.seq === seq);
    if (e) e.data = data;
  }

  /** Test hook: removes the newest entry, as someone with access to the table could. */
  dropLastAudit(): void {
    this.audit.pop();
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
