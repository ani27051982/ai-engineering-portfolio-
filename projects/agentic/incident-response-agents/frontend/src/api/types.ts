// Author: Animesh Kumar Dubey

// Response shapes of the FastAPI service (incident_agents/api.py, models.py), kept by hand.

export type Severity = 'SEV1' | 'SEV2' | 'SEV3' | 'SEV4';
export type RunStatus =
  'running' | 'awaiting_approval' | 'mitigated' | 'resolved' | 'escalated' | 'duplicate' | 'failed';

export const RUN_STATUSES: RunStatus[] = [
  'running',
  'awaiting_approval',
  'mitigated',
  'resolved',
  'escalated',
  'duplicate',
  'failed',
];
export const TERMINAL: ReadonlySet<string> = new Set([
  'mitigated',
  'resolved',
  'escalated',
  'duplicate',
  'failed',
]);

export interface Readiness {
  ready: boolean;
  checks: Record<string, boolean>;
  backends: { store: string; model: string };
}

export interface Hypothesis {
  service: string;
  fault_type: string;
  summary: string;
  evidence_ids: string[];
  confidence: number;
  details?: Record<string, unknown>;
}

export interface Incident {
  id: string;
  scenario: string;
  service: string;
  signal: string;
  title: string;
  status: RunStatus;
  severity: Severity | null;
  duplicate_of: string | null;
  hypothesis: Hypothesis | null;
  created_at: string;
  updated_at: string;
  closed_at: string | null;
}

/** One page of incidents, newest first, with the number of all incidents by status. */
export interface IncidentPage {
  incidents: Incident[];
  /** Missing while an API pod of the previous version still answers. */
  counts?: Partial<Record<RunStatus, number>>;
}

export interface Run {
  id: string;
  incident_id: string;
  status: RunStatus;
  next_node: string | null;
  model: string;
  fence: number;
  last_seq: number;
  started_at: string;
  updated_at: string;
  finished_at: string | null;
}

export interface ProposedAction {
  action: string;
  target: string;
  params: Record<string, unknown>;
  rationale: string;
  runbook_id: string | null;
}

export interface Approval {
  id: string;
  incident_id: string;
  run_id: string;
  status: 'pending' | 'approved' | 'rejected';
  action: ProposedAction;
  risk: string;
  reasons: string[];
  approver: string | null;
  reason: string | null;
  requested_at: string;
  decided_at: string | null;
}

export interface AlertRecord {
  alert_id: string;
  service: string;
  signal: string;
  summary: string;
  value: number | null;
  scenario: string;
  fired_at: string;
}

export interface StepDetail {
  sim_clock?: number;
  tool_calls?: number;
  tokens?: number;
  timeline?: string;
  hypothesis?: string;
  proposal?: string;
  policy?: string;
}

export interface Step {
  run_id: string;
  seq: number;
  created_at: string;
  node: string;
  duration_ms: number;
  status: RunStatus;
  next_node: string | null;
  interrupted: string | null;
  detail: StepDetail;
}

export interface Evidence {
  id: string;
  tool: string;
  agent: string;
  args: Record<string, unknown>;
  summary: string;
  signals: string[];
  flagged_injection: boolean;
}

export interface PolicyDecision {
  verdict: 'allow' | 'needs_approval' | 'deny';
  risk: string;
  reasons: string[];
  blast_radius: number;
  dry_run: boolean;
}

export interface ActionResult {
  action: string;
  target: string;
  params: Record<string, unknown>;
  outcome: 'executed' | 'dry_run' | 'denied' | 'rejected' | 'failed';
  message: string;
  sim_minute: number;
  idempotency_key: string;
  approval_id: string | null;
}

export interface TimelineEntry {
  sim_time: string;
  node: string;
  text: string;
}

export interface Budget {
  steps: number;
  tool_calls: number;
  model_calls: number;
  tokens_in: number;
  tokens_out: number;
  tokens_estimated: boolean;
  wall_clock_s: number;
  invalid_outputs: number;
}

/** The run state as the API returns it (evidence is listed separately). */
export interface IncidentState {
  status: RunStatus;
  severity: Severity | null;
  category: string | null;
  hypothesis: Hypothesis | null;
  proposal: ProposedAction | null;
  policy: PolicyDecision | null;
  approval: {
    approval_id: string;
    status: string;
    approver: string | null;
    reason: string | null;
  } | null;
  actions: ActionResult[];
  blocked: unknown[];
  mitigated: boolean | null;
  escalation_reason: string | null;
  status_update: string | null;
  postmortem: string | null;
  timeline: TimelineEntry[];
  budget: Budget;
  model_name: string;
}

export interface IncidentDetail {
  incident: Incident;
  run: Run | null;
  pending_approval: Approval | null;
  alerts: AlertRecord[];
  state?: IncidentState;
  evidence?: Evidence[];
  steps?: Step[];
}

export interface AuditEntry {
  seq: number;
  ts: string;
  incident_id: string;
  run_id: string | null;
  actor: string;
  kind: string;
  name: string;
  args: Record<string, unknown>;
  outcome: string;
  reason: string | null;
  prev_hash: string;
  hash: string;
}

/** Nothing more will happen to the run. `mitigated` alone is not the end: the postmortem follows. */
export function isFinished(d: IncidentDetail): boolean {
  const next = d.run?.next_node;
  return TERMINAL.has(d.incident.status) && (!next || next === '__end__');
}

export interface AuditLog {
  entries: AuditEntry[];
  chain_ok: boolean;
  chain_message: string;
}

export interface Scenario {
  id: string;
  title: string;
  description: string;
  tags: string[];
  alert: { service: string; signal: string; summary: string; value: number | null };
}

export interface AlertIn {
  service: string;
  signal: string;
  summary: string;
  value?: number;
  scenario: string;
}

/** 202 from POST /alerts: sync mode opens or dedupes; kafka mode queues. */
export interface AlertAccepted {
  alert_id: string;
  /** opened, deduplicated, already_received (sync mode) or queued (kafka mode). */
  outcome: string;
  incident_id?: string;
  run_id?: string;
  topic?: string;
}

export interface ApprovalIn {
  /** The approval the person looked at: a decision never lands on a later one. */
  approval_id: string;
  decision: 'approve' | 'reject';
  approver: string;
  reason: string;
}
