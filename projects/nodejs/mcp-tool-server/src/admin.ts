// Author: Animesh Kumar Dubey

/**
 * Read-only admin API for the operations UI (frontend/): registered clients, the tool catalog with
 * its JSON Schemas, the newest audit entries, a full chain verification and the rate-limit buckets.
 *
 * Off unless ADMIN_KEY_SHA256 is set. Then every /admin request needs `Authorization: Bearer <admin
 * key>`; the presented key is hashed and compared with the digest in constant time, like client keys.
 * The admin key is not a client key: it cannot call tools, and client keys cannot read /admin.
 * No route here changes anything, and key digests are never returned.
 */
import { timingSafeEqual } from 'node:crypto';
import express, { type NextFunction, type Request, type Response } from 'express';
import type { Services } from './app.js';
import { bearerToken, hashKey, toPrincipal, type ClientConfig } from './clients.js';
import { canUse } from './gateway.js';

const MAX_AUDIT_PAGE = 500;

function rateLimitJson(cfg: { capacity: number; refillPerSecond: number }) {
  return { capacity: cfg.capacity, refill_per_sec: cfg.refillPerSecond };
}

export function adminRouter(services: Services, adminKeySha256: string): express.Router {
  const router = express.Router();
  const expected = Buffer.from(adminKeySha256, 'hex');
  const defaults = { capacity: services.settings.defaultRateCapacity, refillPerSecond: services.settings.defaultRatePerSecond };

  router.use((req: Request, res: Response, next: NextFunction) => {
    const token = bearerToken(req.header('authorization'));
    const ok = token !== undefined && timingSafeEqual(Buffer.from(hashKey(token), 'hex'), expected);
    if (!ok) {
      services.metrics.inc('mcp_admin_auth_failures_total', 'Requests to /admin rejected for a missing or invalid admin key');
      res.setHeader('WWW-Authenticate', 'Bearer realm="mcp-admin"');
      res.status(401).json({ error: 'unauthorized', message: 'Send Authorization: Bearer <admin key>' });
      return;
    }
    res.setHeader('Cache-Control', 'no-store');
    next();
  });

  const listClients = async (): Promise<ClientConfig[]> => services.auth.list();
  const catalog = () => services.gateway.catalog();

  router.get('/clients', async (_req, res, next) => {
    try {
      const tools = catalog();
      const clients = (await listClients()).map((c) => {
        const principal = toPrincipal(c);
        return {
          id: c.id,
          description: c.description,
          scopes: c.scopes,
          allowed_tools: c.allowedTools ?? null,
          disabled: c.disabled,
          rate_limit: { ...rateLimitJson(c.rateLimit ?? defaults), source: c.rateLimit ? 'client' : 'default' },
          tool_rate_limits: Object.fromEntries(Object.entries(c.toolRateLimits).map(([tool, cfg]) => [tool, rateLimitJson(cfg)])),
          tools: c.disabled ? [] : tools.filter((t) => canUse(principal, t.tool)).map((t) => t.definition.name),
        };
      });
      res.json({ backend: services.auth.backend, clients });
    } catch (err) {
      next(err);
    }
  });

  router.get('/tools', async (_req, res, next) => {
    try {
      const clients = await listClients();
      res.json({
        tools: catalog().map(({ definition, scope, sensitiveFields, tool }) => ({
          name: definition.name,
          title: definition.title ?? definition.name,
          description: definition.description ?? '',
          scope,
          annotations: definition.annotations ?? {},
          sensitive_fields: sensitiveFields,
          input_schema: definition.inputSchema,
          output_schema: definition.outputSchema ?? null,
          clients: clients.filter((c) => !c.disabled && canUse(toPrincipal(c), tool)).map((c) => c.id),
        })),
      });
    } catch (err) {
      next(err);
    }
  });

  router.get('/audit', async (req, res, next) => {
    const raw = req.query.limit === undefined ? 50 : Number(req.query.limit);
    if (!Number.isInteger(raw) || raw < 1 || raw > MAX_AUDIT_PAGE) {
      res.status(400).json({ error: 'invalid_query', message: `limit must be an integer from 1 to ${MAX_AUDIT_PAGE}` });
      return;
    }
    try {
      const [status, entries] = await Promise.all([services.audit.status(), services.audit.recent(raw)]);
      res.json({ backend: services.audit.backend, chain_length: status.entries, head_hash: status.head_hash, entries });
    } catch (err) {
      next(err);
    }
  });

  router.get('/audit/verify', async (_req, res, next) => {
    try {
      const started = performance.now();
      const result = await services.audit.verify();
      res.json({
        backend: services.audit.backend,
        ok: result.ok,
        entries: result.entries,
        head_hash: result.headHash,
        ...(result.error ? { error: { position: result.error.line, reason: result.error.reason } } : {}),
        duration_ms: Math.round((performance.now() - started) * 1000) / 1000,
      });
    } catch (err) {
      next(err);
    }
  });

  router.get('/rate-limits', async (_req, res, next) => {
    try {
      const clients = await listClients();
      const rows = await Promise.all(
        clients.map(async (c) => ({
          client_id: c.id,
          disabled: c.disabled,
          buckets: (await services.limiter.levels(toPrincipal(c))).map((b) => ({
            scope: b.scope,
            ...(b.tool ? { tool: b.tool } : {}),
            ...rateLimitJson(b),
            tokens: Math.round(b.tokens * 1000) / 1000,
          })),
        })),
      );
      res.json({ backend: services.limiter.backend, defaults: rateLimitJson(defaults), clients: rows });
    } catch (err) {
      next(err);
    }
  });

  // A store the listing needs is down: 503 with the reason, never an HTML page.
  router.use((err: unknown, _req: Request, res: Response, _next: NextFunction) => {
    console.error('admin request failed:', err);
    res.status(503).json({ error: 'unavailable', message: err instanceof Error ? err.message : String(err) });
  });

  return router;
}
