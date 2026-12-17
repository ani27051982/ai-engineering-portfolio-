// Author: Animesh Kumar Dubey

/**
 * Response bodies copied from a local run of the server (file stores, stand-in summariser) and cut
 * down. Synthetic data only: the clients and tools of the fictional Tidewell Freight demo.
 */
import type {
  AdminTool,
  AuditEntry,
  AuditResponse,
  ClientsResponse,
  Health,
  RateLimitsResponse,
  ToolsResponse,
} from '../api/types';

export const ADMIN_KEY = 'mcp_test_admin_key_not_real_000000000000000';
export const OPS_KEY = 'mcp_test_ops_key_not_real_00000000000000000';

export const health: Health = {
  status: 'ok',
  server: { name: 'tidewell-ops-mcp', version: '1.0.0' },
  llm: { provider: 'stub', model: 'stub-summariser' },
  clients: 3,
  audit: { entries: 3, head_hash: 'c'.repeat(64) },
};

export const clients: ClientsResponse = {
  backend: 'file',
  clients: [
    {
      id: 'assistant-readonly',
      description: 'Chat assistant for engineers: read-only runbooks, status and metrics',
      scopes: ['runbooks:read', 'status:read', 'metrics:read'],
      allowed_tools: null,
      disabled: false,
      rate_limit: { capacity: 10, refill_per_sec: 1, source: 'client' },
      tool_rate_limits: {},
      tools: ['search_runbooks', 'get_service_status', 'query_metrics'],
    },
    {
      id: 'ops-assistant',
      description: 'On-call assistant: everything, including incident summaries and tickets',
      scopes: ['runbooks:read', 'status:read', 'metrics:read', 'incidents:read', 'incidents:write'],
      allowed_tools: null,
      disabled: false,
      rate_limit: { capacity: 20, refill_per_sec: 2, source: 'client' },
      tool_rate_limits: { summarize_incident: { capacity: 3, refill_per_sec: 0.05 } },
      tools: [
        'search_runbooks',
        'get_service_status',
        'query_metrics',
        'create_incident_ticket',
        'summarize_incident',
      ],
    },
    {
      id: 'retired-bot',
      description: 'Example of a revoked client: its key is rejected with 401',
      scopes: ['status:read'],
      allowed_tools: null,
      disabled: true,
      rate_limit: { capacity: 20, refill_per_sec: 2, source: 'default' },
      tool_rate_limits: {},
      tools: [],
    },
  ],
};

const SERVICES = [
  'shipment-api',
  'route-planner',
  'label-service',
  'tracking-web',
  'billing-worker',
];

export const statusTool: AdminTool = {
  name: 'get_service_status',
  title: 'Get service status',
  description: 'Current status, version and open incidents of one service.',
  scope: 'status:read',
  annotations: { readOnlyHint: true, openWorldHint: false },
  sensitive_fields: [],
  input_schema: {
    type: 'object',
    properties: { service: { type: 'string', enum: SERVICES, description: 'Service name' } },
    required: ['service'],
    additionalProperties: false,
  },
  output_schema: { type: 'object', properties: { status: { type: 'string' } } },
  clients: ['assistant-readonly', 'ops-assistant'],
};

export const ticketTool: AdminTool = {
  name: 'create_incident_ticket',
  title: 'Create incident ticket',
  description: 'Opens an incident ticket; a dry run unless dry_run is false.',
  scope: 'incidents:write',
  annotations: {
    readOnlyHint: false,
    destructiveHint: false,
    idempotentHint: false,
    openWorldHint: false,
  },
  sensitive_fields: ['reporter_email'],
  input_schema: {
    type: 'object',
    properties: {
      service: { type: 'string', enum: SERVICES, description: 'Service name' },
      severity: { type: 'string', enum: ['sev1', 'sev2', 'sev3', 'sev4'] },
      title: { type: 'string', minLength: 5, maxLength: 120 },
      description: { default: '', type: 'string', maxLength: 2000 },
      reporter_email: { type: 'string', maxLength: 254, format: 'email' },
      dry_run: { default: true, type: 'boolean' },
    },
    required: ['service', 'severity', 'title', 'reporter_email'],
    additionalProperties: false,
  },
  output_schema: null,
  clients: ['ops-assistant'],
};

export const summaryTool: AdminTool = {
  name: 'summarize_incident',
  title: 'Summarise incident',
  description: 'Summarises an incident from its events.',
  scope: 'incidents:read',
  annotations: { readOnlyHint: true, openWorldHint: true },
  sensitive_fields: [],
  input_schema: {
    type: 'object',
    properties: { incident_id: { type: 'string', pattern: '^INC-\\d{4}$' } },
    required: ['incident_id'],
    additionalProperties: false,
  },
  output_schema: null,
  clients: ['ops-assistant'],
};

export const tools: ToolsResponse = { tools: [statusTool, ticketTool, summaryTool] };

function entry(seq: number, over: Partial<AuditEntry>): AuditEntry {
  return {
    seq,
    ts: `2026-12-16T10:14:1${String(seq)}.000Z`,
    client_id: 'ops-assistant',
    transport: 'http',
    tool: 'get_service_status',
    args: { service: 'billing-worker' },
    outcome: 'ok',
    latency_ms: 0.2,
    prev_hash: String(seq - 1).repeat(64),
    hash: String(seq).repeat(64),
    ...over,
  };
}

export const auditEntries: AuditEntry[] = [
  entry(3, {
    tool: 'summarize_incident',
    args: { incident_id: 'INC-2042' },
    outcome: 'rate_limited',
    reason: 'tool_bucket',
  }),
  entry(2, {
    client_id: 'assistant-readonly',
    tool: 'create_incident_ticket',
    args: { reporter_email: '[REDACTED]' },
    outcome: 'denied',
    reason: 'missing_scope',
  }),
  entry(1, { prev_hash: '0'.repeat(64) }),
];

export const audit: AuditResponse = {
  backend: 'file',
  chain_length: 3,
  head_hash: '3'.repeat(64),
  entries: auditEntries,
};

export const rateLimits: RateLimitsResponse = {
  backend: 'memory',
  defaults: { capacity: 20, refill_per_sec: 2 },
  clients: [
    {
      client_id: 'ops-assistant',
      disabled: false,
      buckets: [
        { scope: 'client', capacity: 20, refill_per_sec: 2, tokens: 18.132 },
        { scope: 'tool', tool: 'summarize_incident', capacity: 3, refill_per_sec: 0.05, tokens: 0 },
      ],
    },
    {
      client_id: 'retired-bot',
      disabled: true,
      buckets: [{ scope: 'client', capacity: 20, refill_per_sec: 2, tokens: 20 }],
    },
  ],
};

/** tools/list as the server answers it for ops-assistant (two tools kept). */
export const opsToolsList = {
  jsonrpc: '2.0',
  id: 1,
  result: {
    tools: [
      {
        name: statusTool.name,
        description: statusTool.description,
        inputSchema: statusTool.input_schema,
      },
      {
        name: summaryTool.name,
        description: summaryTool.description,
        inputSchema: summaryTool.input_schema,
      },
    ],
  },
};

export const statusResult = {
  jsonrpc: '2.0',
  id: 2,
  result: {
    content: [{ type: 'text', text: '{"service":"billing-worker","status":"degraded"}' }],
    structuredContent: { service: 'billing-worker', status: 'degraded' },
  },
};

export const rateLimitedResult = {
  jsonrpc: '2.0',
  id: 3,
  result: {
    isError: true,
    content: [
      {
        type: 'text',
        text: JSON.stringify({
          error: 'rate_limited',
          message: 'Rate limit exceeded for tool summarize_incident; retry in 18809 ms',
          retry_after_ms: 18809,
          limit: { scope: 'tool', capacity: 3, refill_per_sec: 0.05 },
        }),
      },
    ],
  },
};
