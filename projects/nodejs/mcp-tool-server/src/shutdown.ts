// Author: Animesh Kumar Dubey

/** Finishing the work in progress before a process exits. */
import type { Server } from 'node:http';
import type { Transport } from '@modelcontextprotocol/sdk/shared/transport.js';

/** Kubernetes sends SIGKILL 30 s after SIGTERM; this leaves time to flush Kafka and close the stores. */
export const DRAIN_LIMIT_MS = 20_000;

/**
 * Stops taking connections and resolves when every request in progress was answered. After the limit
 * the connections still open are cut. A request that still arrives on an open connection is answered
 * with `Connection: close`, so a busy client moves on instead of holding the process.
 */
export async function drainHttp(server: Server, limitMs = DRAIN_LIMIT_MS): Promise<void> {
  server.prependListener('request', (_req, res) => void res.setHeader('connection', 'close'));
  const closed = new Promise<void>((resolve) => server.close(() => resolve()));
  // A keep-alive connection becomes idle once its answer is out, which can be long after close().
  const idle = setInterval(() => server.closeIdleConnections(), 50);
  const limit = setTimeout(() => server.closeAllConnections(), limitMs);
  server.closeIdleConnections();
  await closed;
  clearInterval(idle);
  clearTimeout(limit);
}

/** Watches a connected MCP transport. The returned function resolves when every request got its answer. */
export function trackRequests(transport: Transport): (limitMs?: number) => Promise<void> {
  const open = new Set<string | number>();
  let settled: (() => void) | undefined;
  const receive = transport.onmessage;
  transport.onmessage = (message, extra) => {
    if ('method' in message && 'id' in message) open.add(message.id);
    // A cancelled request gets no answer.
    if ('method' in message && message.method === 'notifications/cancelled') open.delete(message.params?.requestId as string | number);
    receive?.(message, extra);
  };
  const send = transport.send.bind(transport);
  transport.send = async (message, options) => {
    try {
      await send(message, options);
    } finally {
      if (!('method' in message) && 'id' in message && message.id !== undefined) open.delete(message.id);
      if (open.size === 0) settled?.();
    }
  };
  return async (limitMs = DRAIN_LIMIT_MS) => {
    if (open.size === 0) return;
    let limit: NodeJS.Timeout | undefined;
    await Promise.race([new Promise<void>((resolve) => (settled = resolve)), new Promise<void>((resolve) => (limit = setTimeout(resolve, limitMs)))]);
    clearTimeout(limit);
  };
}
