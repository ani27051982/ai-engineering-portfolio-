// Author: Animesh Kumar Dubey

/**
 * Response and request shapes of the gateway's HTTP API, written by hand from the Spring controllers and DTO
 * records in src/main/java/dev/akdubey/llmgateway/api. Field names match the JSON exactly.
 */

/** GET /v1/tenant */
export interface TenantProfile {
  tenantId: string;
  allowedModels: string[];
  allowedTools: string[];
  requestsPerMinute: number;
  monthlyTokenBudget: number;
}

/** GET /v1/usage */
export interface UsageSummary {
  tenantId: string;
  period: string;
  requests: number;
  cacheHits: number;
  promptTokens: number;
  completionTokens: number;
  totalTokens: number;
  costUsd: number;
  monthlyTokenBudget: number;
  remainingTokens: number;
  requestsPerMinute: number;
}

/** One row of GET /v1/usage/breakdown */
export interface UsageBreakdownRow {
  model: string;
  provider: string | null;
  providerModel: string | null;
  requests: number;
  cacheHits: number;
  promptTokens: number;
  completionTokens: number;
  totalTokens: number;
  costUsd: number;
}

export interface UsageBreakdown {
  tenantId: string;
  period: string;
  rows: UsageBreakdownRow[];
}

/** One row of GET /v1/usage/records */
export interface UsageRecord {
  requestId: string;
  occurredAt: string;
  model: string;
  provider: string | null;
  providerModel: string | null;
  cacheHit: boolean;
  promptTokens: number;
  completionTokens: number;
  totalTokens: number;
  costUsd: number;
}

export type ChatRole = 'system' | 'user' | 'assistant';

export interface ChatMessage {
  role: ChatRole;
  content: string;
}

/** POST /v1/chat body */
export interface ChatRequest {
  model: string;
  messages: ChatMessage[];
  useRag?: boolean;
  tools?: string[];
}

export type AttemptOutcome = 'OK' | 'FAILED' | 'TIMEOUT' | 'SKIPPED';

export interface RouteAttempt {
  provider: string;
  outcome: AttemptOutcome;
  latencyMs: number;
  error: string | null;
}

export interface RagSource {
  documentId: string;
  chunkIndex: number;
  score: number;
}

export interface ToolCallResult {
  name: string;
  arguments: string;
  result: string;
}

/** POST /v1/chat response. Empty lists are omitted by the server, so they are optional here. */
export interface ChatResponse {
  id: string;
  model: string;
  provider: string;
  providerModel: string;
  content: string;
  cached: boolean;
  toolCalls?: ToolCallResult[];
  ragSources?: RagSource[];
  attempts?: RouteAttempt[];
  usage: { promptTokens: number; completionTokens: number; totalTokens: number };
}

/** GET /v1/tenants/{id}/documents */
export interface DocumentSummary {
  documentId: string;
  chunks: number;
  updatedAt: string | null;
}

/** POST /v1/tenants/{id}/documents response */
export interface DocumentIngestResponse {
  tenantId: string;
  documentId: string;
  chunks: number;
}

/** GET /v1/admin/audit */
export interface AuditEntry {
  requestId: string;
  timestamp: string;
  method: string;
  path: string;
  tenantId: string;
  model: string | null;
  provider: string | null;
  latencyMs: number;
  cacheHit: boolean;
  status: number;
  tokenEstimate: number;
}

/** POST /v1/admin/tenants/{id}/api-keys */
export interface IssuedKey {
  tenantId: string;
  keyId: string;
  apiKey: string;
}

/** GET /v1/admin/pipeline: nested counters whose shape depends on the active stores. */
export type PipelineStatus = Record<string, unknown>;

/** Uniform error body of the gateway ({@code ApiError}). */
export interface GatewayErrorBody {
  status: number;
  error: string;
  message: string;
  path?: string;
  timestamp?: string;
  details?: string[];
}
