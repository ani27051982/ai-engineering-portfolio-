// Author: Animesh Kumar Dubey

// Response shapes of the guardrail proxy's admin API, written by hand from
// src/admin.rs, src/decisions/mod.rs, src/limits.rs and src/upstream/mod.rs.

export type Outcome = 'allowed' | 'redacted' | 'blocked' | 'error';
export const OUTCOMES: readonly Outcome[] = ['allowed', 'redacted', 'blocked', 'error'];

export type Route = 'chat_completions' | 'messages';

/** GET /readyz */
export interface Readiness {
  ready: boolean;
  checks: {
    accepting: boolean;
    decisions_sink: string;
    policies: string;
    postgres?: boolean;
    redis?: boolean;
    [key: string]: unknown;
  };
}

/** GET /admin/info */
export interface Info {
  service: string;
  version: string;
  instance: string;
  policy_version: string;
  policy_source: string;
  injection_model: string;
  decisions_sink: string;
  decisions_store: string;
  limits: string;
  stream_holdback_bytes: number;
}

/** One audit record (schemas/guard.decisions.v1.json). */
export interface Decision {
  schema_version: number;
  id: string;
  ts: string;
  tenant: string;
  key_id: string;
  route: Route;
  model: string | null;
  policy_id: string;
  policy_version: string;
  outcome: Outcome;
  reason: string | null;
  input_findings: Record<string, number>;
  output_findings: Record<string, number>;
  injection_score: number | null;
  topics: string[];
  input_tokens: number;
  output_tokens: number;
  tokens_estimated: boolean;
  cost_usd: number;
  upstream: string | null;
  upstream_kind: string | null;
  fallback: boolean;
  attempts: number;
  latency_ms: number;
  upstream_ms: number | null;
  stream: boolean;
  status: number;
  prompt_sha256: string;
  instance: string;
}

/** GET /admin/decisions */
export interface DecisionPage {
  items: Decision[];
  total: number;
  source: 'postgres' | 'memory';
}

export interface DecisionFilters {
  tenant?: string;
  policy?: string;
  outcome?: Outcome;
  reason?: string;
  since?: string;
  until?: string;
  limit?: number;
  offset?: number;
}

export type OutcomeCounts = Record<Outcome, number>;

export interface Bucket extends OutcomeCounts {
  start: string;
}

export interface PolicyCounts extends OutcomeCounts {
  policy_id: string;
}

export interface TenantCost {
  tenant: string;
  requests: number;
  input_tokens: number;
  output_tokens: number;
  cost_usd: number;
}

/** GET /admin/stats?hours&tenant */
export interface Stats {
  since: string;
  until: string;
  bucket_secs: number;
  buckets: Bucket[];
  by_policy: PolicyCounts[];
  cost_by_tenant: TenantCost[];
  reasons: Record<string, number>;
  totals: OutcomeCounts;
  latency_p50_ms: number | null;
  latency_p99_ms: number | null;
  source: 'postgres' | 'memory';
}

export interface Usage {
  tenant: string;
  backend: string;
  day: string;
  day_used: number;
  day_limit: number;
  month: string;
  month_used: number;
  month_limit: number;
}

export interface RateLimit {
  rps: number;
  burst: number;
}

/** GET /admin/budgets */
export interface Budgets {
  as_of: string;
  backend: string;
  items: {
    tenant: string;
    policy: string;
    rate_limit: RateLimit;
    usage: Usage;
    day_ratio: number;
    month_ratio: number;
  }[];
}

export interface UpstreamStatus {
  id: string;
  kind: string;
  base_url: string | null;
  available: boolean;
  /** closed, open or half_open */
  breaker: string;
  failures: number;
}

export type Action = 'allow' | 'redact' | 'mask' | 'block';

export interface PolicySpec {
  id: string;
  description: string;
  upstreams: string[];
  models: string[];
  default_max_tokens: number;
  input: {
    max_input_tokens: number;
    restore_in_response: boolean;
    pii: { default_action: Action; actions: Record<string, Action> };
    injection: { enabled: boolean; threshold: number; action: Action };
    deny_topics: string[];
  };
  output: {
    scan: boolean;
    pii: { default_action: Action; actions: Record<string, Action> };
    block_message?: string | null;
    schema: unknown;
    schema_repair: boolean;
  };
}

export interface TenantSpec {
  id: string;
  description: string;
  policy: string;
  api_keys: number;
  rate_limit: RateLimit;
  budget: { daily_tokens: number; monthly_tokens: number };
}

export interface TopicSpec {
  id: string;
  description: string;
  patterns: string[];
  keywords: string[];
  min_keyword_hits: number;
}

/** GET /admin/policies */
export interface PolicySet {
  version: string;
  source: string;
  loaded_at: string;
  last_error: string | null;
  policies: PolicySpec[];
  tenants: TenantSpec[];
  topics: TopicSpec[];
  upstreams: UpstreamStatus[];
  pricing: Record<string, { input_per_mtok: number; output_per_mtok: number }>;
}

export interface Finding {
  kind: string;
  rule: string;
  action: Action;
  start: number;
  end: number;
  text_index: number;
  role?: string;
}

/** POST /admin/dry-run */
export interface DryRunRequest {
  text: string;
  policy?: string;
  tenant?: string;
}

export interface DryRun {
  policy: string;
  policy_version: string;
  result: {
    input: {
      outcome: Outcome;
      block: { code: string; message: string } | null;
      findings: Finding[];
      injection: {
        score: number;
        contributions: { feature: string; value: number; contribution: number }[];
      } | null;
      topics: { topic: string; pattern: number | null; keyword_hits: number }[];
      input_tokens: number;
    };
    redacted_text: string;
    placeholders: string[];
    output: { blocked: boolean; findings: Finding[]; text: string };
  };
}
