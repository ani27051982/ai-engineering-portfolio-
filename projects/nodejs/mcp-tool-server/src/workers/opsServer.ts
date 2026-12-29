// Author: Animesh Kumar Dubey

/** A tiny /health and /metrics HTTP server for the consumer processes (no MCP, no auth). */
import { createServer, type Server } from 'node:http';
import type { Metrics } from '../metrics.js';

export function startOpsServer(host: string, port: number, metrics: Metrics, health: () => Record<string, unknown>): Server {
  const server = createServer((req, res) => {
    if (req.method === 'GET' && req.url === '/health') {
      res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(health()));
    } else if (req.method === 'GET' && req.url === '/metrics') {
      res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' }).end(metrics.render());
    } else {
      res.writeHead(404, { 'content-type': 'application/json' }).end('{"error":"not_found"}');
    }
  });
  server.listen(port, host);
  return server;
}

export function positiveIntEnv(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isInteger(value) || value <= 0) throw new Error(`${name} must be a positive integer, got "${raw}"`);
  return value;
}

/** Runs `stop` once on SIGINT or SIGTERM, then exits. */
export function onShutdown(stop: () => Promise<void>): void {
  let stopping = false;
  for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    process.on(signal, () => {
      if (stopping) return;
      stopping = true;
      stop()
        .catch((err: unknown) => console.error('shutdown error:', err))
        .finally(() => process.exit(0));
    });
  }
}

/**
 * For a consumer that stopped after an error its client does not retry (a rejected password, for
 * example): exits with 1, so that the process is started again instead of looking healthy and doing nothing.
 */
export function exitWhenStopped(label: string): (err: Error) => void {
  return (err) => {
    console.error(`${label}: the consumer stopped and is not restarted by the Kafka client: ${err.message}`);
    process.exit(1);
  };
}

/** Retries `start` with backoff until it succeeds, so a worker started before the broker waits for it. */
export async function startWithRetry(label: string, start: () => Promise<void>, maxDelayMs = 30_000): Promise<void> {
  let delay = 1000;
  for (;;) {
    try {
      await start();
      return;
    } catch (err) {
      console.warn(`${label}: start failed, retrying in ${delay} ms: ${err instanceof Error ? err.message : String(err)}`);
      await new Promise((r) => setTimeout(r, delay));
      delay = Math.min(delay * 2, maxDelayMs);
    }
  }
}
