// Author: Animesh Kumar Dubey

/** Response shapes of the server's /health and read-only /admin API (src/http.ts, src/admin.ts). */

export interface Health {
  status: string;
  server: { name: string; version: string };
  llm: { provider: string; model: string };
  clients: number;
  audit: { entries: number; head_hash: string };
  stores?: {
    clients: string;
    audit: string;
    rate_limit: string;
    postgres?: string;
    redis?: string;
  };
  kafka?: Record<string, unknown>;
}

export interface RateLimitConfig {
  capacity: number;
  refill_per_sec: number;
}

export interface AdminClient {
  id: string;
  description?: string;
  scopes: string[];
  allowed_tools: string[] | null;
  disabled: boolean;
  rate_limit: RateLimitConfig & { source: 'client' | 'default' };
  tool_rate_limits: Record<string, RateLimitConfig>;
  tools: string[];
}

export interface ClientsResponse {
  backend: string;
  clients: AdminClient[];
}

export interface ToolAnnotations {
  readOnlyHint?: boolean;
  destructiveHint?: boolean;
  idempotentHint?: boolean;
  openWorldHint?: boolean;
}

export interface JsonSchema {
  type?: string | string[];
  properties?: Record<string, JsonSchema>;
  required?: string[];
  enum?: unknown[];
  default?: unknown;
  description?: string;
  minimum?: number;
  maximum?: number;
  minLength?: number;
  maxLength?: number;
  pattern?: string;
  format?: string;
  items?: JsonSchema;
  additionalProperties?: boolean | JsonSchema;
}

export interface AdminTool {
  name: string;
  title: string;
  description: string;
  scope: string;
  annotations: ToolAnnotations;
  sensitive_fields: string[];
  input_schema: JsonSchema;
  output_schema: JsonSchema | null;
  clients: string[];
}

export interface ToolsResponse {
  tools: AdminTool[];
}

export type Outcome = 'ok' | 'denied' | 'rate_limited' | 'invalid' | 'error';

export interface AuditEntry {
  seq: number;
  ts: string;
  client_id: string;
  transport: string;
  tool: string;
  args: unknown;
  outcome: Outcome;
  reason?: string;
  latency_ms: number;
  prev_hash: string;
  hash: string;
  client_seq?: number;
  client_prev_hash?: string;
}

export interface AuditResponse {
  backend: string;
  chain_length: number;
  head_hash: string;
  entries: AuditEntry[];
}

export interface VerifyResponse {
  backend: string;
  ok: boolean;
  entries: number;
  head_hash: string;
  error?: { position: number; reason: string };
  duration_ms: number;
}

export interface Bucket extends RateLimitConfig {
  scope: 'client' | 'tool';
  tool?: string;
  tokens: number;
}

export interface RateLimitsResponse {
  backend: string;
  defaults: RateLimitConfig;
  clients: { client_id: string; disabled: boolean; buckets: Bucket[] }[];
}
