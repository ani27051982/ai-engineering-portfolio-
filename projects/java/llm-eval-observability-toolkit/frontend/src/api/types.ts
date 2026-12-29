// Response types of the llmobs HTTP API (docs/contract.md), shared by the Java and Python
// services.
//
// Author: Animesh Kumar Dubey

export type Window = '5m' | '1h' | '1d';
export type GroupBy = 'model' | 'route';
export type SpanStatus = 'OK' | 'ERROR';
export type AlertState = 'pending' | 'firing' | 'resolved';

export interface Health {
  status: string;
}

export interface Percentiles {
  p50: number | null;
  p95: number | null;
  p99: number | null;
}

export interface EvalTally {
  total: number;
  passed: number;
  pass_rate: number | null;
}

export interface MetricsGroup {
  key: string;
  requests: number;
  errors: number;
  error_rate: number | null;
  latency_ms: Percentiles;
  input_tokens: number;
  output_tokens: number;
  cost_usd: number | null;
  unpriced_requests: number;
  evals: Record<string, EvalTally>;
}

export interface MetricsSummary {
  window: Window;
  group_by: GroupBy;
  start: string | null;
  end: string | null;
  groups: MetricsGroup[];
}

export interface TraceListItem {
  trace_id: string;
  root_span_id: string | null;
  name: string | null;
  kind: string | null;
  app: string | null;
  route: string | null;
  status: SpanStatus;
  start_time: string;
  duration_ms: number;
  span_count: number;
  cost_usd: number | null;
  models: string[];
}

export interface EvalResult {
  span_id: string;
  trace_id: string;
  evaluator: string;
  passed: boolean;
  score: number | null;
  reason: string;
  app?: string | null;
  route?: string | null;
  model?: string | null;
  span_end_time?: string;
  evaluated_at?: string;
}

export interface TraceSpan {
  span_id: string;
  parent_span_id: string | null;
  name: string;
  kind: string;
  depth: number;
  offset_ms: number;
  start_time: string;
  end_time: string;
  duration_ms: number;
  status: SpanStatus;
  status_message: string | null;
  app: string | null;
  route: string | null;
  model: string | null;
  input_tokens: number | null;
  output_tokens: number | null;
  cost_usd: number | null;
  attributes: Record<string, unknown>;
  evals: EvalResult[];
}

export interface Trace {
  trace_id: string;
  start_time: string;
  duration_ms: number;
  status: SpanStatus;
  cost_usd: number | null;
  spans: TraceSpan[];
}

export interface Alert {
  alert_id: string;
  rule: string;
  type: string;
  fingerprint: string;
  severity: string;
  state: AlertState;
  value: number | null;
  threshold: number;
  labels: Record<string, string>;
  started_at: string;
  fired_at: string | null;
  resolved_at: string | null;
  last_evaluated_at: string;
  summary: string;
}

export interface RunSummary {
  items: number;
  items_passed: number;
  pass_rate: number;
  evaluators: Record<string, EvalTally>;
  judge_mean_score: number | null;
  cost_usd: number | null;
  input_tokens: number;
  output_tokens: number;
  latency_ms: Percentiles;
}

export interface OfflineRun {
  run_id: string;
  dataset: string;
  variant: string;
  model: string;
  created_at: string;
  summary: RunSummary;
}

export interface GateCheck {
  name: string;
  baseline: number | null;
  candidate: number | null;
  change: number | null;
  limit: number;
  passed: boolean;
}

export interface GateVerdict {
  passed: boolean;
  baseline: string;
  candidate: string;
  checks: GateCheck[];
  failures: string[];
}

export interface TraceFilters {
  route?: string;
  status?: SpanStatus | '';
  minLatencyMs?: number | null;
  limit?: number;
}
