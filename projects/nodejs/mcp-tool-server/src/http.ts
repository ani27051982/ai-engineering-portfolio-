// Author: Animesh Kumar Dubey

/**
 * Express app: /health, /metrics, the Streamable HTTP MCP endpoint at /mcp and, when
 * ADMIN_KEY_SHA256 is set, the read-only admin API at /admin (src/admin.ts) for the web UI.
 *
 * The bearer check runs before the body is parsed and before any MCP object exists, so an
 * unauthenticated request costs one hash (with Postgres also a lookup of that hash) and gets a 401.
 * Each authenticated POST gets a fresh,
 * stateless MCP server bound to that client's principal.
 */
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { hostHeaderValidation, localhostHostValidation } from '@modelcontextprotocol/sdk/server/middleware/hostHeaderValidation.js';
import express, { type NextFunction, type Request, type Response } from 'express';
import { adminRouter } from './admin.js';
import type { Services } from './app.js';
import { bearerToken, type Principal } from './clients.js';
import { buildMcpServer, SERVER_INFO } from './mcp.js';

type AuthedResponse = Response<unknown, { principal: Principal }>;

function jsonRpcError(res: Response, status: number, code: number, message: string): void {
  res.status(status).json({ jsonrpc: '2.0', error: { code, message }, id: null });
}

export function createHttpApp(services: Services, opts: { allowedHosts?: string[] } = {}): express.Express {
  const { auth, metrics, audit, gateway, llm, settings } = services;
  const app = express();
  app.disable('x-powered-by');

  // DNS rebinding protection for the MCP endpoint: an allowlist when configured, localhost names
  // when bound to loopback. /health and /metrics stay reachable for probes and scrapers.
  if (opts.allowedHosts && opts.allowedHosts.length > 0) app.use('/mcp', hostHeaderValidation(opts.allowedHosts));
  else if (['127.0.0.1', 'localhost', '::1'].includes(settings.host)) app.use('/mcp', localhostHostValidation());

  // Liveness: the process answers. It reads no store, so a database outage does not restart pods.
  app.get('/livez', (_req, res) => {
    res.json({ status: 'ok' });
  });

  // Readiness and status: reads the audit head and the client count from their stores.
  app.get('/health', async (_req, res) => {
    try {
      const auditStatus = await audit.status();
      res.json({
        status: 'ok',
        server: SERVER_INFO,
        llm: { provider: llm.provider, model: llm.model },
        clients: await auth.count(),
        audit: auditStatus,
        ...(services.storeHealth
          ? { stores: { clients: auth.backend, audit: audit.backend, rate_limit: services.limiter.backend, ...(await services.storeHealth()) } }
          : {}),
        ...(services.kafka ? { kafka: services.kafka.health() } : {}),
      });
    } catch (err) {
      // Postgres unreachable: the audit chain and the clients cannot be read, so the server is not ready.
      // Anyone can read /health, so the reason (host names, driver errors) goes to the log only.
      console.error('health: a store cannot be read:', err);
      res.status(503).json({ status: 'unavailable', error: 'the audit log or the clients cannot be read; see the server log' });
    }
  });

  app.get('/metrics', (_req, res) => {
    res.type('text/plain; version=0.0.4').send(metrics.render());
  });

  // Read-only admin API for the web UI, only when an admin key digest is configured.
  if (settings.adminKeySha256) app.use('/admin', adminRouter(services, settings.adminKeySha256));

  const authenticate = async (req: Request, res: AuthedResponse, next: NextFunction): Promise<void> => {
    const token = bearerToken(req.header('authorization'));
    let principal: Principal | undefined;
    try {
      principal = token ? await auth.authenticate(token) : undefined;
    } catch (err) {
      console.error('client lookup failed:', err);
      metrics.inc('mcp_auth_failures_total', 'Requests to /mcp rejected for a missing or invalid API key', { reason: 'store_unavailable' });
      res.status(503).json({ error: 'unavailable', message: 'Client registry unavailable; retry later' });
      return;
    }
    if (!principal) {
      metrics.inc('mcp_auth_failures_total', 'Requests to /mcp rejected for a missing or invalid API key', {
        reason: token ? 'invalid_key' : 'missing_or_malformed',
      });
      res.setHeader('WWW-Authenticate', 'Bearer realm="mcp"');
      res.status(401).json({ error: 'unauthorized', message: 'Send Authorization: Bearer <api key>' });
      return;
    }
    res.locals.principal = principal;
    res.setHeader('X-MCP-Client', principal.clientId); // whose key it was, for the web UI's playground
    next();
  };

  app.post('/mcp', authenticate, express.json({ limit: settings.maxRequestBytes }), async (req, res: AuthedResponse) => {
    const principal = res.locals.principal;
    const server = buildMcpServer(gateway, principal, 'http');
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    res.on('close', () => {
      void transport.close();
      void server.close();
    });
    try {
      await server.connect(transport);
      await transport.handleRequest(req, res, req.body);
    } catch (err) {
      console.error('MCP request failed:', err);
      if (!res.headersSent) jsonRpcError(res, 500, -32603, 'Internal server error');
    }
  });

  // Stateless mode: no server-initiated SSE stream and no sessions to delete.
  app.all('/mcp', authenticate, (_req, res) => {
    res.setHeader('Allow', 'POST');
    jsonRpcError(res, 405, -32000, 'Method not allowed; this server is stateless, use POST');
  });

  // Body parser errors (too large, malformed JSON) come back as JSON-RPC errors, not HTML.
  app.use((err: Error & { status?: number; type?: string }, _req: Request, res: Response, _next: NextFunction) => {
    const status = err.status ?? 500;
    if (status === 413) jsonRpcError(res, 413, -32600, 'Request body too large');
    else if (err.type === 'entity.parse.failed') jsonRpcError(res, 400, -32700, 'Parse error');
    else jsonRpcError(res, status, -32603, 'Internal server error');
  });

  return app;
}
