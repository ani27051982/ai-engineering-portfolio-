// Fastify server with the order, catalog, agent, review, dead-letter and
// messaging routes and probes.
//
// Author: Animesh Kumar Dubey

import { SpanStatusCode, type Context, type Span } from "@opentelemetry/api";
import Fastify, { type FastifyInstance, type FastifyReply } from "fastify";
import { z } from "zod";
import { guard, onlyOwnOrders, type Authenticate } from "./auth.js";
import { CATALOG } from "./catalog.js";
import { redactPayload } from "./messaging/redact.js";
import { CreateOrderSchema } from "./services/orders.js";
import type { OrderSystem } from "./system.js";
import { isStorableText, storableString } from "./text.js";
import { SpanKind, extractTraceparent, startSpan } from "./tracing.js";

declare module "fastify" {
  interface FastifyRequest {
    otelSpan: Span | null;
    otelCtx: Context | null;
  }
}

const ResolveReviewSchema = z.object({
  action: z.string().min(1),
  note: storableString().max(500).optional(),
  substituteSku: storableString().optional(),
});
/** Without sign-in nobody is known, so the request says who decided. With it, a name in the request is ignored. */
const UnsignedReviewSchema = ResolveReviewSchema.extend({ reviewer: storableString().min(1).max(64) });

const ORDER_STATUSES = ["processing", "on_hold", "completed", "cancelled"] as const;

const ListQuerySchema = z.object({
  limit: z.coerce.number().int().min(1).max(200).default(50),
  orderId: storableString().optional(),
});

function issues(error: z.ZodError): { path: string; message: string }[] {
  return error.issues.map((i) => ({ path: i.path.join("."), message: i.message }));
}

export function buildServer(system: OrderSystem, options: { logger?: boolean; authenticate?: Authenticate | undefined } = {}): FastifyInstance {
  const app = Fastify({ logger: options.logger ?? false });
  const tracer = system.telemetry.tracer;
  const signIn = options.authenticate !== undefined;

  app.decorateRequest("otelSpan", null);
  app.decorateRequest("otelCtx", null);

  // One SERVER span per request, continuing an incoming W3C traceparent when there is one.
  app.addHook("onRequest", async (request) => {
    const header = request.headers.traceparent;
    const { span, ctx } = startSpan(
      tracer,
      `${request.method} ${request.routeOptions.url ?? "unmatched"}`,
      extractTraceparent(typeof header === "string" ? header : undefined),
      SpanKind.SERVER,
      { "http.request.method": request.method, "url.path": request.url.split("?")[0] ?? request.url },
    );
    request.otelSpan = span;
    request.otelCtx = ctx;
  });
  guard(app, options.authenticate ?? null);
  // No id holds a character the database cannot store; Postgres would answer such a lookup with an error.
  app.addHook("preValidation", async (request, reply) => {
    const params = Object.values((request.params ?? {}) as Record<string, string>);
    if (!params.every(isStorableText)) return reply.code(404).send({ error: "not found" });
  });
  app.addHook("onResponse", async (request, reply) => {
    const span = request.otelSpan;
    if (!span) return;
    span.setAttribute("http.response.status_code", reply.statusCode);
    if (reply.statusCode >= 500) span.setStatus({ code: SpanStatusCode.ERROR });
    span.end();
  });

  // Who the page is talking for. With sign-in on, a stranger gets 401 and the page offers to sign in.
  app.get("/me", async (request) => {
    const { name, fullName, roles } = request.actor;
    return { signIn, name, fullName, roles };
  });

  app.post("/orders", async (request, reply) => {
    const key = request.headers["idempotency-key"];
    if (typeof key !== "string" || key.length < 1 || key.length > 128) {
      return reply.code(400).send({ error: "Idempotency-Key header is required (1 to 128 characters)" });
    }
    const parsed = CreateOrderSchema.safeParse(request.body);
    if (!parsed.success) return reply.code(400).send({ error: "invalid order", issues: issues(parsed.error) });
    const placedBy = signIn ? { id: request.actor.id, name: request.actor.name } : null;
    const result = await system.orders.createOrder(parsed.data, key, request.otelCtx!, placedBy);
    if (result.kind === "in_progress") {
      return reply.code(409).send({ error: "a request with this Idempotency-Key is still being processed; retry shortly" });
    }
    if (result.kind === "conflict") {
      return reply.code(409).send({ error: "Idempotency-Key was already used with a different request body", orderId: result.orderId });
    }
    const body = { orderId: result.orderId, status: result.status, traceId: result.traceId };
    if (result.kind === "replayed") return reply.code(200).header("idempotent-replayed", "true").send(body);
    return reply.code(201).send(body);
  });

  // Read-only listings for the operations UI. Newest first; no payment tokens or addresses.
  app.get<{ Querystring: { status?: string; limit?: string } }>("/orders", async (request, reply) => {
    const query = ListQuerySchema.safeParse(request.query);
    if (!query.success) return reply.code(400).send({ error: "invalid query", issues: issues(query.error) });
    const status = request.query.status;
    if (status !== undefined && !(ORDER_STATUSES as readonly string[]).includes(status)) {
      return reply.code(400).send({ error: `status must be one of: ${ORDER_STATUSES.join(", ")}` });
    }
    return { orders: await system.store.orders.list({ status, limit: query.data.limit, placedBy: onlyOwnOrders(request.actor) }) };
  });

  app.get<{ Querystring: { outcome?: string; orderId?: string; limit?: string } }>("/agent/decisions", async (request, reply) => {
    const query = ListQuerySchema.safeParse(request.query);
    if (!query.success) return reply.code(400).send({ error: "invalid query", issues: issues(query.error) });
    const outcome = request.query.outcome;
    if (outcome !== undefined && outcome !== "accepted" && outcome !== "escalated") {
      return reply.code(400).send({ error: "outcome must be accepted or escalated" });
    }
    return { decisions: await system.store.agent.decisions({ outcome, orderId: query.data.orderId, limit: query.data.limit }) };
  });

  // The synthetic catalog with the stock that is free right now, so a client can build a valid order.
  app.get("/catalog", async () => ({
    products: await Promise.all(
      CATALOG.map(async (p) => ({
        sku: p.sku,
        name: p.name,
        priceCents: p.priceCents,
        available: await system.store.inventory.available(p.sku),
        substitutes: p.substitutes,
      })),
    ),
  }));

  app.get<{ Params: { id: string } }>("/orders/:id", async (request, reply) => {
    const order = await system.orders.getOrder(request.params.id);
    const own = onlyOwnOrders(request.actor);
    if (!order || (own !== undefined && order.placedBy?.id !== own)) return reply.code(404).send({ error: "order not found" });
    return { ...order, placedBy: order.placedBy?.name ?? null };
  });

  app.get<{ Querystring: { status?: string; limit?: string } }>("/reviews", async (request, reply) => {
    const query = ListQuerySchema.safeParse(request.query);
    if (!query.success) return reply.code(400).send({ error: "invalid query", issues: issues(query.error) });
    const status = request.query.status ?? "open";
    if (status !== "open" && status !== "resolved" && status !== "all") {
      return reply.code(400).send({ error: "status must be open, resolved or all" });
    }
    const reviews = await system.agent.listReviews(status === "all" ? undefined : status, query.data.limit);
    if (!signIn) return { reviews };
    const mine = await system.store.orders.placedBy(request.actor.id, reviews.map((r) => r.orderId));
    return { reviews: reviews.map((r) => ({ ...r, placedByYou: mine.has(r.orderId) })) };
  });

  app.post<{ Params: { id: string } }>("/reviews/:id/resolve", async (request, reply) => {
    const parsed = signIn ? ResolveReviewSchema.safeParse(request.body) : UnsignedReviewSchema.safeParse(request.body);
    if (!parsed.success) return reply.code(400).send({ error: "invalid resolution", issues: issues(parsed.error) });
    const { id, name } = request.actor;
    if (signIn) {
      // Who placed an order never changes, so this needs no lock.
      const review = await system.store.agent.review(request.params.id);
      if (review && (await system.store.orders.placedBy(id, [review.orderId])).size > 0) {
        return reply.code(403).send({ error: "you placed this order, so somebody else decides about it" });
      }
    }
    const decision = signIn ? { ...parsed.data, reviewer: name, reviewerId: id } : (parsed.data as z.infer<typeof UnsignedReviewSchema>);
    const result = await system.agent.resolveReview(request.params.id, decision, request.otelCtx!);
    if (!result.ok) return reply.code(result.status).send({ error: result.error });
    return result.review;
  });

  // Payloads without payment tokens, addresses and free text: an operator does not need them to decide.
  app.get("/dead-letters", async (request, reply) => {
    const query = ListQuerySchema.safeParse(request.query);
    if (!query.success) return reply.code(400).send({ error: "invalid query", issues: issues(query.error) });
    const letters = await system.broker.deadLetters(query.data.limit);
    return { deadLetters: letters.map((d) => ({ ...d, payload: redactPayload(d.payload) })) };
  });

  app.post<{ Params: { id: string } }>("/dead-letters/:id/replay", async (request, reply) => {
    const id = Number(request.params.id);
    if (!Number.isSafeInteger(id)) return reply.code(400).send({ error: "id must be an integer" });
    const result = await system.replayDeadLetter(id, request.actor.name);
    if (!result.ok) return reply.code(result.status).send({ error: result.error });
    return { replayed: id };
  });

  // What /health says, for the page: people read it signed in, and /health stays inside.
  app.get("/status", async (_request, reply) => healthOf(system, reply));

  app.get("/messaging/stats", async () => system.messagingStats());

  // Readiness: the database must answer (it is the system of record). Redis being down is reported
  // but not fatal, because every Redis use falls back to the database.
  registerProbes(app, system);

  return app;
}

/**
 * GET /health (readiness: the database answers, plus queue and outbox counts; Redis is reported but
 * optional) and GET /live (liveness: the event loop answers, no dependency checks).
 */
export function registerProbes(app: FastifyInstance, system: OrderSystem): void {
  app.get("/health", async (_request, reply) => healthOf(system, reply));
  app.get("/live", async () => ({ status: "ok" }));
}

async function healthOf(system: OrderSystem, reply: FastifyReply): Promise<unknown> {
  try {
    const [queueDepth, outboxPending, deadLetters, openReviews, redis] = await Promise.all([
      system.queueDepth(),
      system.relay.pending(),
      system.store.deadLetters.countNotReplayed(),
      system.store.agent.countOpenReviews(),
      system.cache.health(),
    ]);
    return {
      status: "ok",
      transport: system.transportName,
      database: system.store.kind,
      redis,
      agent: { provider: system.agent.provider.name, model: system.agent.provider.model },
      queueDepth,
      outboxPending,
      deadLetters,
      openReviews,
    };
  } catch (err) {
    return reply.code(503).send({ status: "unavailable", database: system.store.kind, error: (err as Error).message });
  }
}

/** The worker's HTTP surface: probes only, no order API. */
export function buildProbeServer(system: OrderSystem, options: { logger?: boolean } = {}): FastifyInstance {
  const app = Fastify({ logger: options.logger ?? false });
  registerProbes(app, system);
  return app;
}
