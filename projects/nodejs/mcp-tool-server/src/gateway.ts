// Author: Animesh Kumar Dubey

/**
 * The policy pipeline every tool call goes through, whatever the transport:
 *
 *   rate limit -> authorize (scope + allowlist) -> validate input -> run -> validate output
 *   -> cap output size -> audit
 *
 * Every path ends in exactly one audit entry and one metrics increment. A tool that changes something
 * runs only while the audit log can be written.
 */
import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import type { CallToolResult, Tool as McpToolDefinition } from '@modelcontextprotocol/sdk/types.js';
import { z } from 'zod';
import { auditToolName, redactArgs, type AuditStore, type Outcome } from './audit.js';
import type { Principal } from './clients.js';
import type { IncidentRequests } from './events/incidents.js';
import type { ToolCallSink } from './events/toolCalls.js';
import type { LlmClient } from './llm/adapter.js';
import type { Metrics } from './metrics.js';
import type { RateLimit } from './rateLimit.js';
import type { TicketSink } from './tools/tickets.js';
import { ToolError, type Tool } from './tools/types.js';

export interface GatewayDeps {
  tools: readonly Tool[];
  limiter: RateLimit;
  audit: AuditStore;
  metrics: Metrics;
  llm: LlmClient;
  tickets: TicketSink;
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

const NOT_RUN = 'The audit log could not be written, so the tool was not run and nothing was changed; retry later';

export function errorResult(code: string, message: string, extra: Record<string, unknown> = {}): CallToolResult {
  return { isError: true, content: [{ type: 'text', text: JSON.stringify({ error: code, message, ...extra }) }] };
}

export function canUse(principal: Principal, tool: Tool): boolean {
  return principal.scopes.has(tool.scope) && (!principal.allowedTools || principal.allowedTools.has(tool.name));
}

export class ToolGateway {
  private readonly byName: Map<string, Tool>;
  private readonly definitions: Map<string, McpToolDefinition>;
  /** Argument names any tool marks sensitive: what is hidden when the tool name is unknown. */
  private readonly allSensitiveFields: ReadonlySet<string>;
  /** Set by a failed audit write, cleared by the next one that succeeds. */
  private auditFailing = false;

  constructor(private readonly deps: GatewayDeps) {
    this.byName = new Map(deps.tools.map((t) => [t.name, t]));
    this.allSensitiveFields = new Set(deps.tools.flatMap((t) => [...t.sensitiveFields]));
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

  /** Every tool this server offers, with the scope it needs and the arguments the audit log redacts. */
  catalog(): { definition: McpToolDefinition; scope: Tool['scope']; sensitiveFields: string[]; tool: Tool }[] {
    return this.deps.tools.map((t) => ({ definition: this.definitions.get(t.name)!, scope: t.scope, sensitiveFields: [...t.sensitiveFields], tool: t }));
  }

  /** Tools the principal may call; the others are not listed at all. */
  listTools(principal: Principal): McpToolDefinition[] {
    return this.deps.tools.filter((t) => canUse(principal, t)).map((t) => this.definitions.get(t.name)!);
  }

  /**
   * Whether a tool that changes something may run now. A write that failed proves more than a store
   * that answers, so after one the next call is refused, and recording that refusal is the proof that
   * writing works again. In an outage no caller can repeat a change by retrying.
   */
  private async auditWritable(): Promise<boolean> {
    if (this.auditFailing) return false;
    try {
      await this.deps.audit.status();
      return true;
    } catch (err) {
      console.error(`audit store not reachable (${this.deps.audit.backend}):`, err);
      return false;
    }
  }

  /** The answer when the audit entry could not be written: the result is withheld, but not that a change may exist. */
  private unaudited(tool: Tool | undefined, ran: boolean, details: Record<string, unknown>): CallToolResult {
    if (tool && tool.annotations.readOnlyHint !== true) {
      if (!ran) return errorResult('audit_unavailable', NOT_RUN);
      if (details.dry_run !== true) {
        const ids = Object.fromEntries(['request_id', 'ticket_id'].filter((k) => details[k] != null).map((k) => [k, details[k]]));
        return errorResult('audit_unavailable', 'The tool ran, but the call could not be audited, so its result is withheld. Check whether it took effect before calling it again', {
          may_have_taken_effect: true,
          ...ids,
        });
      }
    }
    return errorResult('audit_unavailable', 'The call could not be audited, so its result is withheld; retry later');
  }

  async call(principal: Principal, transport: string, name: string, rawArgs: unknown): Promise<CallToolResult> {
    const started = performance.now();
    const requestId = randomUUID();
    const tool = this.byName.get(name);
    const toolName = auditToolName(name);
    let ran = false;
    const finish = async (outcome: Outcome, result: CallToolResult, reason?: string, details?: Record<string, unknown>): Promise<CallToolResult> => {
      const latency = Math.round((performance.now() - started) * 1000) / 1000;
      let appended;
      try {
        appended = await this.deps.audit.appendLinked({
          client_id: principal.clientId,
          transport,
          tool: toolName,
          args: redactArgs(rawArgs ?? {}, tool?.sensitiveFields ?? this.allSensitiveFields),
          outcome,
          ...(reason ? { reason } : {}),
          latency_ms: latency,
        });
      } catch (err) {
        // No result leaves the server unaudited.
        this.auditFailing = true;
        console.error(`audit write failed (${this.deps.audit.backend}):`, err);
        this.deps.metrics.inc('mcp_audit_write_failures_total', 'Tool calls answered with audit_unavailable because the audit entry could not be written', {
          backend: this.deps.audit.backend,
        });
        return this.unaudited(tool, ran, details ?? result.structuredContent ?? {});
      }
      this.auditFailing = false;
      const { entry, link } = appended;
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

    // Before the permission check, so that calls to unknown and hidden tools are limited too. Those only
    // use the client bucket: a refusal by a tool bucket would tell the client that the tool exists.
    const permitted = tool !== undefined && canUse(principal, tool);
    const rate = await this.deps.limiter.check(principal, permitted ? tool.name : undefined);
    if (!rate.allowed && rate.unavailable) {
      return finish(
        'rate_limited',
        errorResult('rate_limiter_unavailable', 'The shared rate limiter is unavailable and this server refuses calls without it; retry later', {
          retry_after_ms: rate.retryAfterMs,
        }),
        'limiter_unavailable',
      );
    }
    if (!rate.allowed) {
      const message = `Rate limit exceeded for ${rate.scope === 'tool' ? `tool ${toolName}` : `client ${principal.clientId}`}; retry in ${rate.retryAfterMs} ms`;
      return finish(
        'rate_limited',
        errorResult('rate_limited', message, {
          retry_after_ms: rate.retryAfterMs,
          limit: { scope: rate.scope, capacity: rate.limit.capacity, refill_per_sec: rate.limit.refillPerSecond },
        }),
        `${rate.scope}_bucket`,
      );
    }

    // Unknown and not-permitted tools get the same answer, so a client cannot probe for hidden tools.
    if (!permitted) {
      return finish('denied', errorResult('tool_not_available', `Tool not available: ${toolName}`), tool ? 'missing_scope' : 'unknown_tool');
    }

    const parsed = tool.input.safeParse(rawArgs ?? {});
    if (!parsed.success) {
      const issues = parsed.error.issues.slice(0, 10).map((i) => ({ path: i.path.join('.'), message: i.message }));
      return finish('invalid', errorResult('invalid_arguments', 'Arguments failed validation', { issues }), issues[0]?.path || 'root');
    }

    if (tool.annotations.readOnlyHint !== true && !(await this.auditWritable())) {
      return finish('error', errorResult('audit_unavailable', NOT_RUN), 'audit_unavailable');
    }

    let output: unknown;
    ran = true;
    try {
      output = await tool.run(parsed.data, {
        principal,
        llm: this.deps.llm,
        tickets: this.deps.tickets,
        ...(this.deps.incidents ? { incidents: this.deps.incidents } : {}),
      });
    } catch (err) {
      if (err instanceof ToolError) return finish('error', errorResult(err.reason, err.message, err.details), err.reason, err.details);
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
