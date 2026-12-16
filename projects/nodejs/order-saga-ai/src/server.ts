import { SpanStatusCode, type Context, type Span } from "@opentelemetry/api";
import Fastify, { type FastifyInstance } from "fastify";
import { z } from "zod";
import { CreateOrderSchema } from "./services/orders.js";
import type { OrderSystem } from "./system.js";
import { SpanKind, extractTraceparent, startSpan } from "./tracing.js";

declare module "fastify" {
  interface FastifyRequest {
    otelSpan: Span | null;
    otelCtx: Context | null;
  }
}

const ResolveReviewSchema = z.object({
  action: z.string().min(1),
  reviewer: z.string().min(1).max(64),
  note: z.string().max(500).optional(),
  substituteSku: z.string().optional(),
});

function issues(error: z.ZodError): { path: string; message: string }[] {
  return error.issues.map((i) => ({ path: i.path.join("."), message: i.message }));
}

export function buildServer(system: OrderSystem, options: { logger?: boolean } = {}): FastifyInstance {
  const app = Fastify({ logger: options.logger ?? false });
  const tracer = system.telemetry.tracer;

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
  app.addHook("onResponse", async (request, reply) => {
    const span = request.otelSpan;
    if (!span) return;
    span.setAttribute("http.response.status_code", reply.statusCode);
    if (reply.statusCode >= 500) span.setStatus({ code: SpanStatusCode.ERROR });
    span.end();
  });

  app.post("/orders", async (request, reply) => {
    const key = request.headers["idempotency-key"];
    if (typeof key !== "string" || key.length < 1 || key.length > 128) {
      return reply.code(400).send({ error: "Idempotency-Key header is required (1 to 128 characters)" });
    }
    const parsed = CreateOrderSchema.safeParse(request.body);
    if (!parsed.success) return reply.code(400).send({ error: "invalid order", issues: issues(parsed.error) });
    const result = system.orders.createOrder(parsed.data, key, request.otelCtx!);
    if (result.kind === "conflict") {
      return reply.code(409).send({ error: "Idempotency-Key was already used with a different request body", orderId: result.orderId });
    }
    const body = { orderId: result.orderId, status: result.status, traceId: result.traceId };
    if (result.kind === "replayed") return reply.code(200).header("idempotent-replayed", "true").send(body);
    return reply.code(201).send(body);
  });

  app.get<{ Params: { id: string } }>("/orders/:id", async (request, reply) => {
    const order = system.orders.getOrder(request.params.id);
    if (!order) return reply.code(404).send({ error: "order not found" });
    return order;
  });

  app.get<{ Querystring: { status?: string } }>("/reviews", async (request, reply) => {
    const status = request.query.status ?? "open";
    if (status !== "open" && status !== "resolved" && status !== "all") {
      return reply.code(400).send({ error: "status must be open, resolved or all" });
    }
    return { reviews: system.agent.listReviews(status === "all" ? undefined : status) };
  });

  app.post<{ Params: { id: string } }>("/reviews/:id/resolve", async (request, reply) => {
    const parsed = ResolveReviewSchema.safeParse(request.body);
    if (!parsed.success) return reply.code(400).send({ error: "invalid resolution", issues: issues(parsed.error) });
    const result = system.agent.resolveReview(request.params.id, parsed.data, request.otelCtx!);
    if (!result.ok) return reply.code(result.status).send({ error: result.error });
    return result.review;
  });

  app.get("/dead-letters", async () => ({ deadLetters: system.broker.deadLetters() }));

  app.post<{ Params: { id: string } }>("/dead-letters/:id/replay", async (request, reply) => {
    const id = Number(request.params.id);
    if (!Number.isInteger(id)) return reply.code(400).send({ error: "id must be an integer" });
    if (!system.broker.deadLetters().some((d) => d.id === id)) return reply.code(404).send({ error: "dead letter not found" });
    if (!(await system.replayDeadLetter(id))) return reply.code(409).send({ error: "dead letter already replayed" });
    return { replayed: id };
  });

  app.get("/messaging/stats", async () => system.messagingStats());

  app.get("/health", async () => ({
    status: "ok",
    transport: system.transportName,
    agent: { provider: system.agent.provider.name, model: system.agent.provider.model },
    queueDepth: await system.queueDepth(),
    outboxPending: system.relay.pending(),
    deadLetters: system.broker.deadLetters().filter((d) => d.replayedAt === null).length,
    openReviews: system.agent.listReviews("open").length,
  }));

  return app;
}
