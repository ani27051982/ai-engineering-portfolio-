// Author: Animesh Kumar Dubey

/**
 * The application layer shared by the HTTP API, the Kafka worker, the CLI and the evaluation:
 * conversations, messages, turns (through the orchestrator), approvals and read models.
 */
import type { Settings } from "./config.js";
import type { CommerceStore } from "./commerce/types.js";
import type { HelpCenter } from "./helpcenter/search.js";
import type { ChatModel } from "./llm/types.js";
import type { Embedder } from "./helpcenter/text.js";
import type {
  SupportStore,
  Conversation,
  Message,
  Approval,
  ActionRecord,
  TraceEvent,
  AuditEntry,
} from "./store/types.js";
import type { Platform } from "./platform/types.js";
import type { EventBus } from "./events/bus.js";
import type { Clock } from "./util/clock.js";
import { sleep } from "./util/clock.js";
import type { IdGenerator } from "./util/ids.js";
import type { Logger } from "./util/logger.js";
import type { CustomerMemory } from "./agents/memory.js";
import { initialState, type ConversationState, type ConversationStatus } from "./agents/state.js";
import { Orchestrator, type TurnResult } from "./agents/orchestrator.js";
import type { EventSink } from "./agents/events.js";
import { evaluateAction, loadFacts, performAction, type ToolDeps } from "./tools/runtime.js";
import type { ActionTool } from "./policy/checker.js";

export class NotFoundError extends Error {}
export class ConflictError extends Error {}
export class RateLimitedError extends Error {
  constructor(readonly retryAfterSeconds: number) {
    super("too many messages, slow down");
  }
}
export class BusyError extends Error {}

export interface ServiceDeps {
  settings: Settings;
  store: SupportStore;
  commerce: CommerceStore;
  help: HelpCenter;
  memory: CustomerMemory;
  platform: Platform;
  bus: EventBus;
  model: ChatModel;
  embedder: Embedder;
  clock: Clock;
  ids: IdGenerator;
  log: Logger;
}

export interface ConversationView {
  conversation: Conversation;
  messages: Message[];
  typing?: string | null;
  trace?: TraceEvent[];
  actions?: ActionRecord[];
  approvals?: Approval[];
  checkpoints?: number;
}

const MAX_MESSAGE_CHARS = 2000;
const LOCK_TTL_MS = 120_000;

export class SupportService {
  readonly orchestrator: Orchestrator;
  readonly toolDeps: ToolDeps;

  constructor(readonly d: ServiceDeps) {
    this.toolDeps = {
      commerce: d.commerce,
      help: d.help,
      store: d.store,
      policy: d.settings.policy,
      clock: d.clock,
      ids: d.ids,
    };
    this.orchestrator = new Orchestrator({
      store: d.store,
      model: d.model,
      toolDeps: this.toolDeps,
      memory: d.memory,
      platform: d.platform,
      bus: d.bus,
      clock: d.clock,
      ids: d.ids,
      log: d.log,
      settings: d.settings,
    });
  }

  private now(): string {
    return this.d.clock.now().toISOString();
  }

  async createConversation(input: { channel?: string; customerName?: string } = {}): Promise<Conversation> {
    const at = this.now();
    const conv: Conversation = {
      id: this.d.ids.next("conv"),
      status: "open",
      channel: (input.channel ?? "web").slice(0, 20),
      ...(input.customerName ? { customerName: input.customerName.slice(0, 80) } : {}),
      state: initialState(),
      createdAt: at,
      updatedAt: at,
    };
    await this.d.store.createConversation(conv);
    await this.d.store.appendAudit(
      { conversationId: conv.id, actor: "customer", event: "conversation.created", data: { channel: conv.channel } },
      at,
    );
    return conv;
  }

  /** Stores a customer message (rate limited, idempotent on clientMessageId) and gives it the next turn number. */
  async receiveMessage(
    conversationId: string,
    text: string,
    clientMessageId?: string,
  ): Promise<{ message: Message; duplicate: boolean }> {
    const conv = await this.d.store.getConversation(conversationId);
    if (!conv) throw new NotFoundError(`conversation ${conversationId} not found`);
    const trimmed = text.trim();
    if (!trimmed) throw new ConflictError("message text is empty");
    if (trimmed.length > MAX_MESSAGE_CHARS)
      throw new ConflictError(`message text is longer than ${MAX_MESSAGE_CHARS} characters`);
    const rl = await this.d.platform.rateLimit(`msg:${conversationId}`, this.d.settings.messagesPerMinute, 60);
    if (!rl.allowed) throw new RateLimitedError(rl.resetSeconds);
    const messages = await this.d.store.listMessages(conversationId);
    const turn = messages.filter((m) => m.role === "customer").length + 1;
    const result = await this.d.store.addMessage({
      id: this.d.ids.next("msg"),
      conversationId,
      turn,
      role: "customer",
      text: trimmed,
      ...(clientMessageId ? { clientMessageId: clientMessageId.slice(0, 100) } : {}),
      createdAt: this.now(),
    });
    if (!result.duplicate) {
      await this.d.store.saveConversation({ ...conv, updatedAt: this.now() });
    }
    return result;
  }

  /** Runs the turn for a stored message under the conversation's lock (one turn at a time per conversation). */
  async handleMessage(
    conversationId: string,
    messageId: string,
    sink: EventSink,
    opts: { crashAfterCheckpoints?: number; lockWaitMs?: number } = {},
  ): Promise<TurnResult> {
    const lockName = `conv:${conversationId}`;
    const deadline = Date.now() + (opts.lockWaitMs ?? 30_000);
    let token = await this.d.platform.acquireLock(lockName, LOCK_TTL_MS);
    while (!token) {
      if (Date.now() > deadline) throw new BusyError(`conversation ${conversationId} is busy`);
      await sleep(100);
      token = await this.d.platform.acquireLock(lockName, LOCK_TTL_MS);
    }
    try {
      return await this.orchestrator.runTurn(conversationId, messageId, sink, opts);
    } finally {
      await this.d.platform.releaseLock(lockName, token);
    }
  }

  /** receiveMessage then handleMessage: the synchronous path used by the API in sync mode, the CLI and the evaluation. */
  async chat(conversationId: string, text: string, sink: EventSink, clientMessageId?: string): Promise<TurnResult> {
    const { message } = await this.receiveMessage(conversationId, text, clientMessageId);
    return this.handleMessage(conversationId, message.id, sink);
  }

  /** Turns left unfinished by a crash: the latest checkpoint is not at "done". Called by workers on start. */
  async resumeInterrupted(sink: EventSink): Promise<TurnResult[]> {
    const out: TurnResult[] = [];
    for (const status of ["open", "awaiting_customer", "awaiting_approval", "resolved"]) {
      for (const c of await this.d.store.listConversations({ status, limit: 200 })) {
        // One broken conversation must not stop the others from resuming.
        try {
          const cp = await this.d.store.latestCheckpoint(c.id);
          if (cp && cp.node !== "done") {
            this.d.log.info("resuming an interrupted turn", { conversation: c.id, turn: cp.turn, node: cp.node });
            out.push(await this.handleMessage(c.id, cp.turnState.messageId, sink));
          }
        } catch (err) {
          this.d.log.error("resume failed", { conversation: c.id, error: (err as Error).message });
        }
      }
    }
    return out;
  }

  async decideApproval(
    id: string,
    decision: "approve" | "reject",
    reviewer: string,
    note?: string,
  ): Promise<{ approval: Approval; action?: ActionRecord }> {
    const { store } = this.d;
    const pending = await store.getApproval(id);
    if (!pending) throw new NotFoundError(`approval ${id} not found`);
    const decided = await store.decideApproval(
      id,
      decision === "approve" ? "approved" : "rejected",
      reviewer,
      note,
      this.now(),
    );
    if (!decided) throw new ConflictError(`approval ${id} is already ${pending.status}`);
    const conv = (await store.getConversation(decided.conversationId))!;
    const action = (await store.getAction(decided.actionId))!;
    const state = conv.state;
    await store.appendAudit(
      {
        conversationId: conv.id,
        actor: `human:${reviewer}`,
        event: `approval.${decided.status}`,
        data: { approval_id: id, tool: decided.tool, amount_cents: decided.amountCents, note: note ?? null },
      },
      this.now(),
    );
    await store.addTrace({
      conversationId: conv.id,
      turn: state.turn,
      type: "approval.decided",
      agent: "human",
      data: { approval_id: id, status: decided.status, reviewer, note: note ?? null },
      at: this.now(),
    });

    let text: string;
    let executed: ActionRecord | undefined;
    const amount = `${(decided.amountCents / 100).toFixed(2)} USD`;
    if (decision === "approve") {
      // The cap was the reason for the approval; every other rule is checked again against today's facts.
      const facts = await loadFacts(
        this.toolDeps,
        state,
        typeof decided.args.order_id === "string" ? decided.args.order_id : undefined,
      );
      const recheck = evaluateAction(decided.tool as ActionTool, decided.args, facts, this.d.settings.policy);
      if (recheck.outcome === "deny") {
        await store.updateAction(action.id, { status: "rejected", result: { reasons: recheck.reasons } });
        text = `A team lead approved the request, but it can no longer be completed: ${recheck.reasons.join("; ")}. Reply here and we will help.`;
      } else {
        const { result } = await performAction(
          this.toolDeps,
          decided.tool as ActionTool,
          decided.args,
          action.idempotencyKey,
          state.customer.customerId!,
          reviewer,
        );
        await store.updateAction(action.id, { status: "executed", result, executedAt: this.now() });
        executed = await store.getAction(action.id);
        state.actionsExecuted += 1;
        await store.appendAudit(
          {
            conversationId: conv.id,
            actor: `human:${reviewer}`,
            event: "action.executed",
            data: { tool: decided.tool, action_id: action.id, idempotency_key: action.idempotencyKey, ...result },
          },
          this.now(),
        );
        await this.orchestrator.publishAction(
          conv.id,
          action.id,
          decided.tool,
          action.agent,
          decided.args,
          action.idempotencyKey,
          reviewer,
        );
        text =
          decided.tool === "issue_refund"
            ? `Good news: a team lead approved your refund of ${amount}. It takes 3 to 5 business days to appear on your statement.`
            : `Good news: a team lead approved ${amount} of store credit; it is on your account now.`;
      }
    } else {
      await store.updateAction(action.id, { status: "rejected" });
      text = `A team lead reviewed your request for ${amount} and could not approve it${note ? `: ${note}` : ""}. Reply here if you would like to talk it through.`;
    }
    const msg: Message = {
      id: this.d.ids.next("msg"),
      conversationId: conv.id,
      turn: state.turn,
      role: "human",
      agent: reviewer,
      text,
      createdAt: this.now(),
    };
    await store.addMessage(msg);
    const status: ConversationStatus = executed ? "resolved" : "awaiting_customer";
    const { pendingApprovalId: _cleared, ...rest } = state;
    const nextState: ConversationState = { ...rest, status, lastOutcome: executed ? "resolved" : "needs_customer" };
    await store.saveConversation({ ...conv, status, state: nextState, updatedAt: this.now() });
    await this.d.platform.publish(conv.id, { type: "reply", agent: "human", text, status }).catch(() => undefined);
    if (executed) {
      await this.d.bus
        .publish(
          "conversation.resolved",
          conv.id,
          {
            event_type: "support.conversation.resolved",
            schema_version: 1,
            event_id: this.d.ids.next("evt"),
            conversation_id: conv.id,
            status: "resolved",
            ...(state.intent ? { intent: state.intent } : {}),
            turns: state.turn,
            actions_executed: nextState.actionsExecuted,
            resolved_at: this.now(),
          },
          conv.id,
        )
        .catch((err: Error) => this.d.log.warn("could not publish conversation.resolved", { error: err.message }));
    }
    return { approval: decided, ...(executed ? { action: executed } : {}) };
  }

  async view(conversationId: string, full: boolean): Promise<ConversationView> {
    const conversation = await this.d.store.getConversation(conversationId);
    if (!conversation) throw new NotFoundError(`conversation ${conversationId} not found`);
    const messages = await this.d.store.listMessages(conversationId);
    const typing = await this.d.platform.getTyping(conversationId).catch(() => null);
    if (!full) {
      const { state, ...rest } = conversation;
      return {
        conversation: { ...rest, state: { ...state, handoff: undefined } },
        messages: messages.map((m) => ({ ...m, ...(m.role === "human" ? { agent: "support team" } : {}) })),
        typing,
      };
    }
    const [trace, actions, approvals, checkpoints] = await Promise.all([
      this.d.store.listTrace(conversationId),
      this.d.store.listActions({ conversationId }),
      this.d.store.listApprovals({ conversationId }),
      this.d.store.countCheckpoints(conversationId),
    ]);
    return { conversation, messages, typing, trace, actions, approvals, checkpoints };
  }

  listConversations(status?: string, limit = 50): Promise<Conversation[]> {
    return this.d.store.listConversations({ ...(status ? { status } : {}), limit });
  }

  listApprovals(status?: "pending" | "approved" | "rejected", limit = 100): Promise<Approval[]> {
    return this.d.store.listApprovals({ ...(status ? { status } : {}), limit });
  }

  listAudit(conversationId?: string, limit = 200): Promise<AuditEntry[]> {
    return this.d.store.listAudit({ ...(conversationId ? { conversationId } : {}), limit });
  }

  meta(): Record<string, unknown> {
    return {
      service: "customer-support-agents",
      provider: this.d.model.provider,
      model: this.d.model.model,
      stand_in: this.d.model.isStandIn,
      embedder: this.d.embedder.name,
      embedder_stand_in: this.d.embedder.isStandIn,
      ingest_mode: this.d.settings.ingestMode,
      store: this.d.store.kind,
      commerce: this.d.commerce.kind,
      help_center: this.d.help.backend,
      platform: this.d.platform.kind,
      events: this.d.bus.kind,
      business_date: this.d.settings.businessDate,
      console_auth: this.d.settings.consoleApiKeys.length > 0,
      policy: this.d.settings.policy,
    };
  }
}
