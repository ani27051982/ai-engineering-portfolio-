// Author: Animesh Kumar Dubey

/** The support system of record: conversations, transcript, checkpoints, trace, actions, approvals, audit. */
import type { TopicName } from "../events/schemas.js";
import type { ConversationState, ConversationStatus, TurnState } from "../agents/state.js";

export interface Conversation {
  id: string;
  status: ConversationStatus;
  channel: string;
  customerName?: string;
  customerId?: string;
  state: ConversationState;
  createdAt: string;
  updatedAt: string;
}

export type MessageRole = "customer" | "agent" | "human" | "system";

export interface Message {
  id: string;
  conversationId: string;
  turn: number;
  role: MessageRole;
  agent?: string;
  text: string;
  clientMessageId?: string;
  createdAt: string;
}

export interface Checkpoint {
  conversationId: string;
  turn: number;
  seq: number;
  node: TurnState["node"];
  turnState: TurnState;
  state: ConversationState;
  createdAt: string;
}

export type TraceType =
  | "turn.started"
  | "route"
  | "agent.started"
  | "model.call"
  | "model.invalid"
  | "tool.call"
  | "tool.result"
  | "policy.decision"
  | "approval.requested"
  | "approval.decided"
  | "handoff"
  | "reply"
  | "turn.finished"
  | "turn.resumed";

export interface TraceEvent {
  conversationId: string;
  turn: number;
  seq: number;
  type: TraceType;
  agent?: string;
  data: Record<string, unknown>;
  at: string;
}

/** executing: allowed and being carried out; executed: done, with its result recorded. */
export type ActionStatus = "executing" | "executed" | "pending_approval" | "denied" | "rejected";

export interface ActionRecord {
  id: string;
  conversationId: string;
  turn: number;
  agent: string;
  tool: string;
  args: Record<string, unknown>;
  idempotencyKey: string;
  status: ActionStatus;
  amountCents?: number;
  rules: string[];
  reasons: string[];
  result?: Record<string, unknown>;
  approvalId?: string;
  createdAt: string;
  executedAt?: string;
}

export type ApprovalStatus = "pending" | "approved" | "rejected";

export interface Approval {
  id: string;
  conversationId: string;
  actionId: string;
  tool: string;
  args: Record<string, unknown>;
  amountCents: number;
  reasons: string[];
  requestedBy: string;
  status: ApprovalStatus;
  createdAt: string;
  decidedAt?: string;
  reviewer?: string;
  note?: string;
  /** Set when the decision has been carried out completely; a decision without it is finished later. */
  settledAt?: string;
  /** Why an approved action was not carried out after all. */
  failure?: string;
}

export interface AuditInput {
  conversationId?: string;
  actor: string;
  event: string;
  data: Record<string, unknown>;
}

export interface AuditEntry extends AuditInput {
  seq: number;
  ts: string;
  prevHash: string;
  hash: string;
}

/** An event waiting to be published. `id` is its event_id, derived from what it reports, so a repeat is recognisable. */
export interface OutboxEvent {
  id: string;
  topic: TopicName;
  key: string;
  payload: Record<string, unknown>;
}

/** Another writer moved the conversation on: this turn must stop. */
export class SupersededError extends Error {}

export interface EvalRunRecord {
  id: string;
  createdAt: string;
  report: Record<string, unknown>;
}

export interface Stats {
  conversations: Record<string, number>;
  messages: number;
  actions: Record<string, number>;
  approvals: Record<string, number>;
  handoffs: number;
  avgTurnsResolved: number | null;
}

export interface SupportStore {
  readonly kind: "memory" | "postgres";
  createConversation(c: Conversation): Promise<void>;
  getConversation(id: string): Promise<Conversation | undefined>;
  saveConversation(c: Conversation): Promise<void>;
  listConversations(filter: { status?: string; limit?: number }): Promise<Conversation[]>;

  /**
   * Adds a customer message and gives it the conversation's next turn number, under a lock on the
   * conversation. A repeated clientMessageId returns the first message instead.
   */
  addCustomerMessage(m: Omit<Message, "turn" | "role">): Promise<{ message: Message; duplicate: boolean }>;
  /** Adds any other message; a repeated id or clientMessageId returns the first message instead. */
  addMessage(m: Message): Promise<{ message: Message; duplicate: boolean }>;
  getMessage(id: string): Promise<Message | undefined>;
  listMessages(conversationId: string): Promise<Message[]>;

  /** With `after`, fails with SupersededError unless that is still the latest checkpoint. */
  saveCheckpoint(cp: Omit<Checkpoint, "seq">, after?: number): Promise<Checkpoint>;
  latestCheckpoint(conversationId: string): Promise<Checkpoint | undefined>;
  /** The latest checkpoint of every conversation whose last turn did not finish. */
  listInterrupted(): Promise<Checkpoint[]>;
  countCheckpoints(conversationId: string): Promise<number>;

  addTrace(e: Omit<TraceEvent, "seq">): Promise<TraceEvent>;
  listTrace(conversationId: string): Promise<TraceEvent[]>;

  /** Insert-or-get by idempotency key. */
  recordAction(a: ActionRecord): Promise<{ action: ActionRecord; replayed: boolean }>;
  /** The action recorded under an idempotency key, if any. */
  findActionByKey(key: string): Promise<ActionRecord | undefined>;
  updateAction(id: string, patch: Partial<Pick<ActionRecord, "status" | "result" | "executedAt">>): Promise<void>;
  /**
   * Marks an action executed and, in the same transaction, writes its audit entry and its event.
   * False (and nothing written) when that already happened.
   */
  completeAction(
    id: string,
    done: { result: Record<string, unknown>; executedAt: string },
    audit: AuditInput,
    event?: OutboxEvent,
  ): Promise<boolean>;
  /** Actions of the agents that were started and have no recorded result: at most 100, oldest first, after `after`. */
  listUnfinishedActions(after?: Pick<ActionRecord, "id" | "createdAt">): Promise<ActionRecord[]>;
  getAction(id: string): Promise<ActionRecord | undefined>;
  listActions(filter: { conversationId?: string; limit?: number }): Promise<ActionRecord[]>;

  /** Fails (returns undefined) when the conversation already has a pending approval. */
  createApproval(a: Approval): Promise<Approval | undefined>;
  getApproval(id: string): Promise<Approval | undefined>;
  listApprovals(filter: { status?: ApprovalStatus; conversationId?: string; limit?: number }): Promise<Approval[]>;
  /** Moves a pending approval to approved or rejected, with its audit entry; undefined when it was not pending. */
  decideApproval(
    id: string,
    status: "approved" | "rejected",
    reviewer: string,
    note: string | undefined,
    at: string,
    audit?: AuditInput,
  ): Promise<Approval | undefined>;
  settleApproval(id: string, at: string, failure?: string): Promise<void>;
  listUnsettledApprovals(): Promise<Approval[]>;

  enqueueEvent(e: OutboxEvent): Promise<void>;
  /** Hands the waiting events to `publish`, oldest first, and removes each one it accepted. One caller at a time. */
  drainEvents(publish: (e: OutboxEvent) => Promise<void>): Promise<number>;

  appendAudit(e: AuditInput, at: string): Promise<AuditEntry>;
  listAudit(filter: { conversationId?: string; limit?: number }): Promise<AuditEntry[]>;
  verifyAudit(): Promise<{ ok: boolean; entries: number; brokenAt?: number }>;

  saveEvalRun(r: EvalRunRecord): Promise<void>;
  latestEvalRun(): Promise<EvalRunRecord | undefined>;

  stats(): Promise<Stats>;
  ping(): Promise<void>;
  close?(): Promise<void>;
}
