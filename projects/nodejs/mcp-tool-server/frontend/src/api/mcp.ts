// Author: Animesh Kumar Dubey

/**
 * A minimal MCP client over the server's Streamable HTTP transport, for the playground. The server
 * is stateless, so each JSON-RPC request is one POST /mcp with the client's bearer key; no
 * initialize handshake or session id is needed.
 */
import { request } from './http';
import type { JsonSchema } from './types';

export interface McpTool {
  name: string;
  title?: string;
  description?: string;
  inputSchema: JsonSchema;
  outputSchema?: JsonSchema;
  annotations?: Record<string, unknown>;
}

export interface ContentItem {
  type: string;
  text?: string;
}

export interface CallToolResult {
  content?: ContentItem[];
  structuredContent?: Record<string, unknown>;
  isError?: boolean;
}

interface JsonRpcResponse<T> {
  jsonrpc: '2.0';
  id: number | string | null;
  result?: T;
  error?: { code: number; message: string; data?: unknown };
}

export interface McpExchange<T> {
  /** HTTP status of the POST. */
  status: number;
  headers: [string, string][];
  durationMs: number;
  request: unknown;
  response: JsonRpcResponse<T> | { error?: string; message?: string } | string | null;
  result?: T;
  /** Set when the HTTP layer or JSON-RPC failed (401, 406, parse error and so on). */
  transportError?: string;
}

let nextId = 1;

async function rpc<T>(
  clientKey: string,
  method: string,
  params: Record<string, unknown>,
): Promise<McpExchange<T>> {
  const body = { jsonrpc: '2.0', id: nextId++, method, params };
  const started = performance.now();
  const res = await request<McpExchange<T>['response']>('/mcp', {
    method: 'POST',
    headers: {
      authorization: `Bearer ${clientKey}`,
      'content-type': 'application/json',
      // The Streamable HTTP transport answers 406 unless the client accepts both.
      accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify(body),
  });
  const exchange: McpExchange<T> = {
    status: res.status,
    headers: [...res.headers.entries()],
    durationMs: Math.round((performance.now() - started) * 10) / 10,
    request: body,
    response: res.data,
  };
  const data = res.data;
  if (data && typeof data === 'object' && 'jsonrpc' in data) {
    if (data.result !== undefined) exchange.result = data.result;
    if (data.error) exchange.transportError = `${data.error.message} (JSON-RPC ${data.error.code})`;
  } else if (data && typeof data === 'object') {
    exchange.transportError = data.message ?? data.error ?? `HTTP ${res.status}`;
  } else {
    exchange.transportError = `HTTP ${res.status}`;
  }
  return exchange;
}

export const mcp = {
  listTools: (clientKey: string) => rpc<{ tools: McpTool[] }>(clientKey, 'tools/list', {}),
  callTool: (clientKey: string, name: string, args: Record<string, unknown>) =>
    rpc<CallToolResult>(clientKey, 'tools/call', { name, arguments: args }),
};

export interface ToolError {
  error: string;
  message: string;
  retry_after_ms?: number;
  limit?: { scope: 'client' | 'tool'; capacity: number; refill_per_sec: number };
  issues?: unknown[];
  [key: string]: unknown;
}

/** The server's error results carry {"error": code, "message": ...} as JSON text. */
export function toolError(result: CallToolResult | undefined): ToolError | null {
  if (!result?.isError) return null;
  const text = result.content?.find((c) => c.type === 'text')?.text;
  if (!text) return { error: 'unknown', message: 'The tool returned an error without text' };
  try {
    const parsed = JSON.parse(text) as Partial<ToolError>;
    if (typeof parsed.error === 'string') {
      return { ...parsed, error: parsed.error, message: parsed.message ?? '' };
    }
  } catch {
    // not JSON: fall through
  }
  return { error: 'unknown', message: text };
}
