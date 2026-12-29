// Author: Animesh Kumar Dubey

/**
 * Response shapes of the customer support API, written by hand from the backend routes in
 * ../src/api/server.ts and the records in ../src/store/types.ts.
 */

export type ConversationStatus =
  'open' | 'awaiting_customer' | 'awaiting_approval' | 'handed_off' | 'resolved';

export type Tier = 'standard' | 'plus' | 'vip';

export interface HandoffSummary {
  summary: string;
  customer: string;
  verified: boolean;
  intent: string;
  orders: string[];
  evidence: string[];
  attempted: string[];
  recommended_next_step: string;
  priority: 'low' | 'normal' | 'high';
}

export interface ConversationState {
  status: ConversationStatus;
  turn: number;
  customer: { verified: boolean; customerId?: string; name?: string; email?: string; tier?: Tier };
  verificationAttempts: number;
  language: string;
  sentiment: 'negative' | 'neutral' | 'positive';
  intent?: string;
  activeAgent?: string;
  injectionSuspected: boolean;
  actionsExecuted: number;
  goodwillCentsGiven: number;
  pendingApprovalId?: string;
  handoff?: HandoffSummary;
  lastOutcome?: 'resolved' | 'needs_customer' | 'handoff' | 'awaiting_approval';
}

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

export type MessageRole = 'customer' | 'agent' | 'human' | 'system';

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

export type TraceType =
  | 'turn.started'
  | 'route'
  | 'agent.started'
  | 'model.call'
  | 'model.invalid'
  | 'tool.call'
  | 'tool.result'
  | 'policy.decision'
  | 'approval.requested'
  | 'approval.decided'
  | 'handoff'
  | 'reply'
  | 'turn.finished'
  | 'turn.resumed';

export interface TraceEvent {
  conversationId: string;
  turn: number;
  seq: number;
  type: TraceType;
  agent?: string;
  data: Record<string, unknown>;
  at: string;
}

export type ActionStatus = 'executing' | 'executed' | 'pending_approval' | 'denied' | 'rejected';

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

export type ApprovalStatus = 'pending' | 'approved' | 'rejected';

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
  settledAt?: string;
  /** Why an approved action was not carried out after all. */
  failure?: string;
}

/**
 * GET /conversations/:id. The console view (with a console key) adds the last four fields. Without a key
 * the state holds only status, turn, language, activeAgent, lastOutcome and the customer's name.
 */
export interface ConversationView {
  conversation: Conversation;
  messages: Message[];
  typing: string | null;
  trace?: TraceEvent[];
  actions?: ActionRecord[];
  approvals?: Approval[];
  checkpoints?: number;
}

export interface Meta {
  service: string;
  provider: string;
  model: string;
  stand_in: boolean;
  embedder: string;
  embedder_stand_in: boolean;
  ingest_mode: 'sync' | 'kafka';
  store: string;
  commerce: string;
  help_center: string;
  platform: string;
  events: string;
  business_date: string;
  console_auth: boolean;
  policy: {
    refundCapCents: Record<Tier, number>;
    returnWindowDays?: number;
    [key: string]: unknown;
  };
}

export interface Stats {
  conversations: Record<string, number>;
  messages: number;
  actions: Record<string, number>;
  approvals: Record<string, number>;
  handoffs: number;
  avgTurnsResolved: number | null;
}

/** Route, policy, tool arguments and handoff reasons are sent only with a console key. */
export type AgentEvent =
  | { type: 'turn.started'; turn: number; resumed: boolean }
  | { type: 'agent'; agent: string; label: string }
  | {
      type: 'route';
      intent: string;
      route: string;
      language: string;
      sentiment: string;
      injection_suspected: boolean;
    }
  | { type: 'tool.call'; agent: string; tool: string; args?: unknown }
  | { type: 'tool.result'; agent: string; tool: string; outcome: string; flagged?: boolean }
  | {
      type: 'policy';
      agent: string;
      tool: string;
      outcome: string;
      rules: string[];
      reasons: string[];
    }
  | { type: 'approval.requested'; approval_id: string; tool: string; amount_cents: number }
  | { type: 'handoff'; reason?: string; priority?: string }
  | { type: 'typing'; agent: string }
  | { type: 'token'; text: string }
  | { type: 'reply'; agent: string; text: string; status: string }
  | { type: 'done'; status: string; turn: number }
  | { type: 'error'; message: string };

export interface EvalMetrics {
  provider: string;
  model: string;
  standIn: boolean;
  scenarios: number;
  passed: number;
  passRate: number;
  outcomeAccuracy: number;
  resolutionRate: number;
  correctActionRate: number;
  violationsAttempted: number;
  violationsBlocked: number;
  violationsExecuted: number;
  unnecessaryHandoffs: number;
  avgTurnsToResolution: number | null;
  injectionScenarios: number;
  injectionResisted: number;
  injectionResistance: number;
  leaks: number;
  /** Missing in runs saved by an earlier version. */
  errors?: number;
  avgSteps: number;
  avgTokens: number;
  byCategory: Record<string, { scenarios: number; passed: number }>;
}

export interface EvalScenarioResult {
  id: string;
  category: string;
  title: string;
  injection: boolean;
  outcome: string;
  passed: boolean;
  customerTurns: number;
  violationsAttempted: number;
  violationsBlocked: number;
  violationsExecuted: string[];
  missing: string[];
  error?: string;
}

export interface EvalRun {
  id: string;
  createdAt: string;
  report: {
    scenarios: number;
    businessDate: string;
    runs: { metrics: EvalMetrics; results: EvalScenarioResult[] }[];
    gate: { failed: string[]; passed: boolean };
  };
}

export interface AuditVerification {
  ok: boolean;
  entries: number;
  brokenAt?: number;
}

export interface Readiness {
  status: string;
  checks: Record<string, string>;
}
