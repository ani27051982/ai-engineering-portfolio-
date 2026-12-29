// Author: Animesh Kumar Dubey

/**
 * The HTTP API (Fastify). Customers create a conversation and send messages; the reply streams back
 * as Server-Sent Events (or JSON). The console endpoints (conversation list and trace, approvals,
 * audit, stats, evaluation) need an X-Console-Key header from CONSOLE_API_KEYS.
 */
import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from "fastify";
import { z } from "zod";
import type { App } from "../app.js";
import { publicEvent, type AgentEvent, type EventSink } from "../agents/events.js";
import { BusyError, ConflictError, NotFoundError, RateLimitedError } from "../service.js";
import { safeEqual } from "../util/hash.js";
import type { TurnResult } from "../agents/orchestrator.js";
import { Metrics } from "./metrics.js";
import { runEvaluation } from "../eval/run.js";

const CreateConversationBody = z
  .object({ channel: z.string().max(20).optional(), customer_name: z.string().max(80).optional() })
  .strict();
const MessageBody = z
  .object({ text: z.string().min(1).max(2000), client_message_id: z.string().max(100).optional() })
  .strict();
const DecisionBody = z
  .object({
    decision: z.enum(["approve", "reject"]),
    note: z.string().max(500).optional(),
    reviewer: z.string().min(1).max(60).optional(),
  })
  .strict();
const ConvId = z.object({ id: z.string().min(1).max(80) });
const ListQuery = z.object({
  status: z.string().max(30).optional(),
  limit: z.coerce.number().int().min(1).max(500).optional(),
});
const AuditQuery = z.object({
  conversation_id: z.string().max(80).optional(),
  limit: z.coerce.number().int().min(1).max(1000).optional(),
});

class HttpError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

function parse<T>(schema: z.ZodType<T>, value: unknown): T {
  const r = schema.safeParse(value ?? {});
  if (!r.success)
    throw new HttpError(400, r.error.issues.map((i) => `${i.path.join(".") || "body"}: ${i.message}`).join("; "));
  return r.data;
}

export interface ServerOptions {
  /** How long an SSE request waits for a turn run by a Kafka worker (INGEST_MODE=kafka). */
  kafkaReplyTimeoutMs?: number;
}

export function buildServer(app: App, opts: ServerOptions = {}): FastifyInstance {
  const { service, settings } = app;
  const metrics = new Metrics();
  const server = Fastify({ logger: false, bodyLimit: 64 * 1024, trustProxy: true });

  const isConsole = (req: FastifyRequest): boolean => {
    const given = req.headers["x-console-key"];
    if (typeof given !== "string" || !given) return false;
    return settings.consoleApiKeys.some((k) => safeEqual(k, given));
  };
  const requireConsole = (req: FastifyRequest): void => {
    if (settings.consoleApiKeys.length === 0) throw new HttpError(503, "the console is disabled: set CONSOLE_API_KEYS");
    if (!isConsole(req)) throw new HttpError(401, "missing or wrong X-Console-Key");
  };

  server.addHook("onRequest", async (req, reply) => {
    if (settings.corsOrigin) {
      void reply.header("access-control-allow-origin", settings.corsOrigin);
      void reply.header("vary", "origin");
      void reply.header("access-control-allow-headers", "content-type, x-console-key, idempotency-key, accept");
      void reply.header("access-control-allow-methods", "GET, POST, OPTIONS");
    }
    if (req.method === "OPTIONS") return reply.code(204).send();
  });
  server.addHook("onResponse", async (req, reply) => {
    const route = req.routeOptions.url ?? "unmatched";
    metrics.inc("support_http_requests_total", "HTTP requests by route and status.", {
      method: req.method,
      route,
      status: String(reply.statusCode),
    });
    metrics.observe("support_http_request_seconds", "HTTP request duration in seconds.", reply.elapsedTime / 1000, {
      route,
    });
  });
  server.setErrorHandler(async (err: Error & { statusCode?: number }, _req, reply) => {
    const status =
      err instanceof HttpError
        ? err.status
        : err instanceof NotFoundError
          ? 404
          : err instanceof ConflictError
            ? 409
            : err instanceof RateLimitedError
              ? 429
              : err instanceof BusyError
                ? 409
                : (err.statusCode ?? 500);
    if (err instanceof RateLimitedError) void reply.header("retry-after", String(err.retryAfterSeconds));
    if (status >= 500) service.d.log.error("request failed", { error: err.message });
    return reply.code(status).send({ error: status >= 500 ? "internal error" : err.message });
  });

  // ------------------------------------------------------------------ health and metadata
  server.get("/healthz", async () => ({ status: "ok" }));
  server.get("/readyz", async (_req, reply) => {
    const checks: Record<string, string> = {};
    await service.d.store.ping().then(
      () => (checks.store = "ok"),
      (e: Error) => (checks.store = e.message),
    );
    await service.d.platform.ping().then(
      () => (checks.platform = "ok"),
      (e: Error) => (checks.platform = e.message),
    );
    const ok = Object.values(checks).every((v) => v === "ok");
    return reply.code(ok ? 200 : 503).send({ status: ok ? "ready" : "not ready", checks });
  });
  server.get("/metrics", async (_req, reply) => {
    const stats = await service.d.store.stats().catch(() => undefined);
    const gauges = stats
      ? [
          ...Object.entries(stats.conversations).map(([status, value]) => ({
            name: "support_conversations",
            help: "Conversations by status.",
            value,
            labels: { status },
          })),
          ...Object.entries(stats.approvals).map(([status, value]) => ({
            name: "support_approvals",
            help: "Approvals by status.",
            value,
            labels: { status },
          })),
          ...Object.entries(stats.actions).map(([status, value]) => ({
            name: "support_actions",
            help: "Actions by status.",
            value,
            labels: { status },
          })),
        ]
      : [];
    return reply.type("text/plain; version=0.0.4").send(metrics.render(gauges));
  });
  server.get("/meta", async () => service.meta());

  // ------------------------------------------------------------------ customer endpoints
  server.post("/conversations", async (req, reply) => {
    const body = parse(CreateConversationBody, req.body);
    const conv = await service.createConversation({
      ...(body.channel ? { channel: body.channel } : {}),
      ...(body.customer_name ? { customerName: body.customer_name } : {}),
    });
    return reply.code(201).send((await service.view(conv.id, false)).conversation);
  });

  server.get("/conversations/:id", async (req) => {
    const { id } = parse(ConvId, req.params);
    return service.view(id, isConsole(req));
  });

  server.post("/conversations/:id/messages", async (req, reply) => {
    const { id } = parse(ConvId, req.params);
    const body = parse(MessageBody, req.body);
    const idem = typeof req.headers["idempotency-key"] === "string" ? req.headers["idempotency-key"] : undefined;
    const clientId = body.client_message_id ?? idem;
    const { message, duplicate } = await service.receiveMessage(id, body.text, clientId);
    const wantsStream = (req.headers.accept ?? "").includes("text/event-stream");
    const forConsole = isConsole(req);
    metrics.inc("support_messages_received_total", "Customer messages received.", { duplicate: String(duplicate) });

    if (settings.ingestMode === "kafka") {
      // The stream is subscribed before the message is published: a fast worker's first events count too.
      const live = wantsStream ? await subscribeLive(id) : undefined;
      let answer: TurnResult | undefined;
      try {
        // A repeated message without an answer is published again: the first attempt may have stopped
        // between storing it and publishing it. The worker answers each message once, however often it comes.
        answer = duplicate ? await service.findAnswer(message) : undefined;
        if (!answer) {
          const event_id = `evt_${message.id}`;
          await service.d.bus.publish(
            "message.received",
            id,
            {
              event_type: "support.message.received",
              schema_version: 1,
              event_id,
              conversation_id: id,
              message_id: message.id,
              turn: message.turn,
              channel: (await service.d.store.getConversation(id))?.channel ?? "web",
              received_at: message.createdAt,
            },
            id,
          );
        }
      } catch (err) {
        await live?.unsubscribe();
        throw err;
      }
      if (!live) return reply.code(202).send({ message_id: message.id, turn: message.turn, duplicate, mode: "kafka" });
      if (!answer) return streamFromWorkers(reply, live, message.turn, forConsole, opts.kafkaReplyTimeoutMs ?? 60_000);
      await live.unsubscribe();
      reply.hijack();
      const raw = openSse(reply, settings.corsOrigin);
      writeAnswer(raw, answer);
      raw.end();
      return;
    }

    if (!wantsStream) {
      const started = Date.now();
      const result = await service.handleMessage(id, message.id, { emit: () => undefined });
      recordTurn(result.outcome, result.agent, Date.now() - started);
      return { message_id: message.id, duplicate, ...result };
    }
    reply.hijack();
    const raw = openSse(reply, settings.corsOrigin);
    const sink: EventSink = {
      emit: (e) => {
        if (e.type === "reply") replied = true;
        writeSse(raw, e, forConsole);
      },
    };
    let replied = false;
    writeSse(raw, { type: "typing", agent: "supervisor" });
    try {
      const started = Date.now();
      const result = await service.handleMessage(id, message.id, sink);
      recordTurn(result.outcome, result.agent, Date.now() - started);
      // A turn that ran just now has streamed its reply; one that was finished before has not.
      if (!replied) writeAnswer(raw, result);
    } catch (err) {
      service.d.log.error("turn failed", { conversation: id, error: (err as Error).message });
      writeSse(raw, {
        type: "error",
        message: err instanceof BusyError ? err.message : "the turn failed; please try again",
      });
    } finally {
      raw.end();
    }
  });

  /**
   * Live events of one conversation (typing, tool calls, replies), for the console and reconnecting
   * widgets. Without a console key the internal ones are left out (see publicEvent).
   */
  server.get("/conversations/:id/events", async (req, reply) => {
    const { id } = parse(ConvId, req.params);
    if (!(await service.d.store.getConversation(id))) throw new NotFoundError(`conversation ${id} not found`);
    reply.hijack();
    // reply.raw closes when the client leaves; req.raw is done as soon as the request was read.
    const left = new Promise<void>((resolve) => reply.raw.once("close", resolve));
    const raw = openSse(reply, settings.corsOrigin);
    const forConsole = isConsole(req);
    const unsubscribe = await service.d.platform.subscribe(id, (e) => writeSse(raw, e, forConsole));
    const ping = setInterval(() => raw.write(": ping\n\n"), 15_000);
    void left.then(() => {
      clearInterval(ping);
      return unsubscribe().catch(() => undefined);
    });
  });

  // ------------------------------------------------------------------ console endpoints
  server.get("/conversations", async (req) => {
    requireConsole(req);
    const q = parse(ListQuery, req.query);
    const list = await service.listConversations(q.status, q.limit ?? 50);
    return { conversations: list };
  });

  server.get("/approvals", async (req) => {
    requireConsole(req);
    const q = parse(ListQuery, req.query);
    const status = q.status === "pending" || q.status === "approved" || q.status === "rejected" ? q.status : undefined;
    return { approvals: await service.listApprovals(status, q.limit ?? 100) };
  });

  server.post("/approvals/:id", async (req) => {
    requireConsole(req);
    const { id } = parse(ConvId, req.params);
    const body = parse(DecisionBody, req.body);
    const out = await service.decideApproval(id, body.decision, body.reviewer ?? "console", body.note);
    metrics.inc("support_approvals_decided_total", "Approvals decided by a person.", { decision: body.decision });
    return out;
  });

  server.get("/audit", async (req) => {
    requireConsole(req);
    const q = parse(AuditQuery, req.query);
    return { entries: await service.listAudit(q.conversation_id, q.limit ?? 200) };
  });
  server.get("/audit/verify", async (req) => {
    requireConsole(req);
    return service.d.store.verifyAudit();
  });
  server.get("/stats", async (req) => {
    requireConsole(req);
    return service.d.store.stats();
  });

  server.post("/eval/runs", async (req, reply) => {
    requireConsole(req);
    const report = await runEvaluation({ settings, providers: ["standin", "reckless"] });
    const record = {
      id: service.d.ids.next("eval"),
      createdAt: new Date().toISOString(),
      report: report as unknown as Record<string, unknown>,
    };
    await service.d.store.saveEvalRun(record);
    return reply.code(201).send(record);
  });
  server.get("/eval/runs/latest", async (req) => {
    requireConsole(req);
    const run = await service.d.store.latestEvalRun();
    if (!run) throw new NotFoundError("no evaluation run yet: POST /eval/runs or run `npm run eval -- --save`");
    return run;
  });

  function recordTurn(outcome: string, agent: string, ms: number): void {
    metrics.inc("support_turns_total", "Turns by outcome and replying agent.", { outcome, agent });
    metrics.observe("support_turn_seconds", "Turn duration in seconds.", ms / 1000);
  }

  interface Live {
    /** Calls `handler` with every event since the subscription, then with each new one. */
    follow(handler: (e: AgentEvent) => void): void;
    unsubscribe(): Promise<void>;
  }

  async function subscribeLive(id: string): Promise<Live> {
    const early: AgentEvent[] = [];
    let handle = (e: AgentEvent): void => void early.push(e);
    const unsubscribe = await service.d.platform.subscribe(id, (e) => handle(e));
    return {
      follow: (handler) => {
        handle = handler;
        early.forEach(handler);
      },
      unsubscribe: () => unsubscribe().catch(() => undefined),
    };
  }

  /** INGEST_MODE=kafka: the turn runs in a worker; its events arrive over Redis pub/sub. */
  function streamFromWorkers(
    reply: FastifyReply,
    live: Live,
    turn: number,
    forConsole: boolean,
    timeoutMs: number,
  ): void {
    reply.hijack();
    let finished = false;
    const end = () => {
      if (finished) return;
      finished = true;
      clearTimeout(timer);
      void live.unsubscribe();
      raw.end();
    };
    reply.raw.once("close", end);
    const raw = openSse(reply, settings.corsOrigin);
    const timer = setTimeout(() => {
      writeSse(raw, {
        type: "error",
        message: "no reply yet; it will appear in the conversation when a worker has processed it",
      });
      end();
    }, timeoutMs);
    writeSse(raw, { type: "typing", agent: "supervisor" });
    live.follow((e) => {
      if (finished) return;
      writeSse(raw, e, forConsole);
      if (e.type === "done" && e.turn >= turn) end();
    });
  }

  return server;
}

function openSse(reply: FastifyReply, corsOrigin?: string) {
  const raw = reply.raw;
  raw.writeHead(200, {
    "content-type": "text/event-stream; charset=utf-8",
    "cache-control": "no-cache, no-transform",
    connection: "keep-alive",
    "x-accel-buffering": "no",
    ...(corsOrigin ? { "access-control-allow-origin": corsOrigin, vary: "origin" } : {}),
  });
  return raw;
}

function writeAnswer(raw: FastifyReply["raw"], r: TurnResult): void {
  writeSse(raw, { type: "reply", agent: r.agent, text: r.reply, status: r.outcome });
  writeSse(raw, { type: "done", status: r.status, turn: r.turn });
}

function writeSse(raw: FastifyReply["raw"], event: AgentEvent, forConsole = false): void {
  const e = forConsole ? event : publicEvent(event);
  if (!e || raw.writableEnded || raw.destroyed) return;
  raw.write(`event: ${e.type}\ndata: ${JSON.stringify(e)}\n\n`);
}
