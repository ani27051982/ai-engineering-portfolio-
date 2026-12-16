/**
 * The policy pipeline every tool call goes through, whatever the transport:
 *
 *   authorize (scope + allowlist) -> rate limit -> validate input -> run -> validate output
 *   -> cap output size -> audit
 *
 * Every path ends in exactly one audit entry and one metrics increment.
 */
import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import type { CallToolResult, Tool as McpToolDefinition } from '@modelcontextprotocol/sdk/types.js';
import { z } from 'zod';
import { redactArgs, type AuditLog, type Outcome } from './audit.js';
import type { Principal } from './clients.js';
import type { IncidentRequests } from './events/incidents.js';
import type { ToolCallSink } from './events/toolCalls.js';
import type { LlmClient } from './llm/adapter.js';
import type { Metrics } from './metrics.js';
import type { RateLimiter } from './rateLimit.js';
import type { TicketStore } from './tools/tickets.js';
import { ToolError, type Tool } from './tools/types.js';

export interface GatewayDeps {
  tools: readonly Tool[];
  limiter: RateLimiter;
  audit: AuditLog;
  metrics: Metrics;
  llm: LlmClient;
  tickets: TicketStore;
  maxOutputBytes: number;
  /** Kafka mode: receives every audit entry after it is written (never blocks the call). */
  toolCalls?: ToolCallSink;
  /** Kafka mode: the asynchronous ticket request queue. */
  incidents?: IncidentRequests;
}

function jsonSchema(schema: z.ZodType, io: 'input' | 'output'): Record<string, unknown> {
  const { $schema: _ignored, ...rest } = z.toJSONSchema(schema, { io, unrepresentable: 'any' }) as Record<string, unknown>;
  return rest;
}

export function errorResult(code: string, message: string, extra: Record<string, unknown> = {}): CallToolResult {
  return { isError: true, content: [{ type: 'text', text: JSON.stringify({ error: code, message, ...extra }) }] };
}

export function canUse(principal: Principal, tool: Tool): boolean {
  return principal.scopes.has(tool.scope) && (!principal.allowedTools || principal.allowedTools.has(tool.name));
}

export class ToolGateway {
  private readonly byName: Map<string, Tool>;
  private readonly definitions: Map<string, McpToolDefinition>;

  constructor(private readonly deps: GatewayDeps) {
    this.byName = new Map(deps.tools.map((t) => [t.name, t]));
    // JSON Schemas are derived from the zod schemas once, so what clients see and what is enforced cannot drift.
    this.definitions = new Map(
      deps.tools.map((t) => [
        t.name,
        {
          name: t.name,
          title: t.title,
          description: t.description,
          inputSchema: jsonSchema(t.input, 'input') as McpToolDefinition['inputSchema'],
          outputSchema: jsonSchema(t.output, 'output') as McpToolDefinition['outputSchema'],
          annotations: t.annotations,
        },
      ]),
    );
  }

  /** Tools the principal may call; the others are not listed at all. */
  listTools(principal: Principal): McpToolDefinition[] {
    return this.deps.tools.filter((t) => canUse(principal, t)).map((t) => this.definitions.get(t.name)!);
  }

  async call(principal: Principal, transport: string, name: string, rawArgs: unknown): Promise<CallToolResult> {
    const started = performance.now();
    const requestId = randomUUID();
    const tool = this.byName.get(name);
    const finish = (outcome: Outcome, result: CallToolResult, reason?: string): CallToolResult => {
      const latency = Math.round((performance.now() - started) * 1000) / 1000;
      const { entry, link } = this.deps.audit.appendLinked({
        client_id: principal.clientId,
        transport,
        tool: name.slice(0, 100),
        args: redactArgs(rawArgs ?? {}, tool?.sensitiveFields),
        outcome,
        ...(reason ? { reason } : {}),
        latency_ms: latency,
      });
      // The file above is the source of truth; the Kafka event is best effort and never fails the call.
      try {
        this.deps.toolCalls?.toolCalled(entry, link, requestId);
      } catch (err) {
        console.warn('tool-call event not published:', err);
      }
      const toolLabel = tool ? tool.name : 'unknown';
      this.deps.metrics.inc('mcp_tool_calls_total', 'Tool calls by client, tool and outcome', {
        client: principal.clientId,
        tool: toolLabel,
        outcome,
      });
      this.deps.metrics.inc('mcp_tool_latency_ms_sum', 'Total tool call latency in milliseconds', { tool: toolLabel }, latency);
      this.deps.metrics.inc('mcp_tool_latency_ms_count', 'Tool calls measured for latency', { tool: toolLabel });
      return result;
    };

    // Unknown and not-permitted tools get the same answer, so a client cannot probe for hidden tools.
    if (!tool || !canUse(principal, tool)) {
      return finish('denied', errorResult('tool_not_available', `Tool not available: ${name.slice(0, 100)}`), tool ? 'missing_scope' : 'unknown_tool');
    }

    const rate = this.deps.limiter.check(principal, tool.name);
    if (!rate.allowed) {
      const message = `Rate limit exceeded for ${rate.scope === 'tool' ? `tool ${tool.name}` : `client ${principal.clientId}`}; retry in ${rate.retryAfterMs} ms`;
      return finish(
        'rate_limited',
        errorResult('rate_limited', message, {
          retry_after_ms: rate.retryAfterMs,
          limit: { scope: rate.scope, capacity: rate.limit.capacity, refill_per_sec: rate.limit.refillPerSecond },
        }),
        `${rate.scope}_bucket`,
      );
    }

    const parsed = tool.input.safeParse(rawArgs ?? {});
    if (!parsed.success) {
      const issues = parsed.error.issues.slice(0, 10).map((i) => ({ path: i.path.join('.'), message: i.message }));
      return finish('invalid', errorResult('invalid_arguments', 'Arguments failed validation', { issues }), issues[0]?.path || 'root');
    }

    let output: unknown;
    try {
      output = await tool.run(parsed.data, {
        principal,
        llm: this.deps.llm,
        tickets: this.deps.tickets,
        ...(this.deps.incidents ? { incidents: this.deps.incidents } : {}),
      });
    } catch (err) {
      if (err instanceof ToolError) return finish('error', errorResult(err.reason, err.message), err.reason);
      console.error(`tool ${tool.name} failed:`, err);
      return finish('error', errorResult('internal_error', 'The tool failed; see server logs'), 'internal_error');
    }

    const checked = tool.output.safeParse(output);
    if (!checked.success) {
      return finish('error', errorResult('output_invalid', 'The tool produced output that does not match its schema'), 'output_invalid');
    }
    const text = JSON.stringify(checked.data);
    const bytes = Buffer.byteLength(text, 'utf8');
    if (bytes > this.deps.maxOutputBytes) {
      return finish(
        'error',
        errorResult('output_too_large', `Result is ${bytes} bytes; the limit is ${this.deps.maxOutputBytes}. Narrow the query.`),
        'output_too_large',
      );
    }
    return finish('ok', {
      content: [{ type: 'text', text }],
      structuredContent: checked.data as Record<string, unknown>,
    });
  }
}
