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
import { nullSink, type EventSink } from "./agents/events.js";
import { conversationResolved, EventPublisher } from "./events/publisher.js";
import { ActionRefusedError } from "./commerce/ledger.js";
import { isStoreOutage } from "./util/outage.js";
import { cut, storable } from "./util/text.js";
import { completeAction, countActions, findPerformed, performAction, type ToolDeps } from "./tools/runtime.js";
import type { ActionTool } from "./policy/checker.js";

export class NotFoundError extends Error {}
export class ConflictError extends Error {}
export class RateLimitedError extends Error {
  constructor(readonly retryAfterSeconds: number) {
    super("too many messages, slow down");
  }
}
/** Another turn or decision is running on the conversation. */
export class BusyError extends Error {}
/** The conversation's lock ran out while this process held it; whoever has it now continues. */
export class LockLostError extends Error {}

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

/** Conversation as its customer sees it (GET without a console key): none of the internal assessments. */
export type PublicConversation = Omit<Conversation, "state"> & {
  state: Pick<ConversationState, "status" | "turn" | "language" | "activeAgent" | "lastOutcome"> & {
    customer: { verified: boolean; name?: string };
  };
};

export interface PublicView {
  conversation: PublicConversation;
  messages: Message[];
  typing: string | null;
}

export interface ConsoleView {
  conversation: Conversation;
  messages: Message[];
  typing: string | null;
  trace: TraceEvent[];
  actions: ActionRecord[];
  approvals: Approval[];
  checkpoints: number;
}

const MAX_MESSAGE_CHARS = 2000;
const LOCK_TTL_MS = 60_000;
/** A turn that takes longer is taken to hang: its lock is no longer extended and somebody else may continue it. */
export const MAX_TURN_MS = 15 * 60_000;
const LOCK_WAIT_MS = 30_000;

/** What the customer may read of a refusal. A fraud flag is the team's business, not theirs. */
function customerReason(failure: string | undefined): string {
  return failure && !/fraud/i.test(failure) ? `: ${failure}` : "";
}

export class SupportService {
  readonly orchestrator: Orchestrator;
  readonly toolDeps: ToolDeps;
  readonly events: EventPublisher;

  constructor(readonly d: ServiceDeps) {
    this.events = new EventPublisher(d.store, d.bus, d.log, d.settings.kafka.bootstrapServers.length > 0);
    this.toolDeps = {
      commerce: d.commerce,
      help: d.help,
      store: d.store,
      platform: d.platform,
      events: this.events,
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
      events: this.events,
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
      channel: cut(storable(input.channel ?? "web"), 20),
      ...(input.customerName ? { customerName: cut(storable(input.customerName), 80) } : {}),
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
    const trimmed = storable(text).trim();
    if (!trimmed) throw new ConflictError("message text is empty");
    if (trimmed.length > MAX_MESSAGE_CHARS)
      throw new ConflictError(`message text is longer than ${MAX_MESSAGE_CHARS} characters`);
    const rl = await this.d.platform.rateLimit(`msg:${conversationId}`, this.d.settings.messagesPerMinute, 60);
    if (!rl.allowed) throw new RateLimitedError(rl.resetSeconds);
    return this.d.store.addCustomerMessage({
      id: this.d.ids.next("msg"),
      conversationId,
      text: trimmed,
      ...(clientMessageId ? { clientMessageId: cut(storable(clientMessageId), 100) } : {}),
      createdAt: this.now(),
    });
  }

  /**
   * Runs `fn` as the only turn or decision on the conversation, over all replicas and workers. The lock
   * is extended while `fn` runs, up to MAX_TURN_MS; `stillMine` throws once it is lost.
   */
  private async exclusively<T>(
    conversationId: string,
    waitMs: number,
    fn: (stillMine: () => void) => Promise<T>,
  ): Promise<T> {
    const { platform, log } = this.d;
    const name = `conv:${conversationId}`;
    const deadline = Date.now() + waitMs;
    let token = await platform.acquireLock(name, LOCK_TTL_MS);
    while (!token) {
      if (Date.now() >= deadline) throw new BusyError(`conversation ${conversationId} is busy`);
      await sleep(100);
      token = await platform.acquireLock(name, LOCK_TTL_MS);
    }
    const held = token;
    const started = Date.now();
    let lost = false;
    const renew = async () => {
      if (Date.now() - started > MAX_TURN_MS) return;
      // Redis not answering is not the same as the lock being gone: try again at the next tick.
      const mine = await platform.extendLock(name, held, LOCK_TTL_MS).catch(() => true);
      if (!mine) lost = true;
    };
    const timer = setInterval(() => void renew(), LOCK_TTL_MS / 4);
    timer.unref();
    try {
      return await fn(() => {
        if (lost || Date.now() - started > MAX_TURN_MS)
          throw new LockLostError(`the lock of conversation ${conversationId} was lost`);
      });
    } finally {
      clearInterval(timer);
      await platform
        .releaseLock(name, held)
        .catch((err: Error) => log.warn("lock not released, it will expire", { lock: name, error: err.message }));
    }
  }

  /** Runs the turn for a stored message (one turn at a time per conversation). */
  async handleMessage(
    conversationId: string,
    messageId: string,
    sink: EventSink,
    opts: { crashAfterCheckpoints?: number; lockWaitMs?: number } = {},
  ): Promise<TurnResult> {
    return this.exclusively(conversationId, opts.lockWaitMs ?? LOCK_WAIT_MS, async (stillMine) => {
      // An earlier message whose turn was interrupted comes first: its refund may have run already.
      const cp = await this.d.store.latestCheckpoint(conversationId);
      if (cp && cp.node !== "done" && cp.turnState.messageId !== messageId) {
        try {
          await this.orchestrator.runTurn(conversationId, cp.turnState.messageId, nullSink, { stillMine });
        } catch (err) {
          if (isStoreOutage(err) || err instanceof LockLostError) throw err;
          this.d.log.warn("an earlier turn could not be finished", {
            conversation: conversationId,
            turn: cp.turn,
            error: (err as Error).message,
          });
        }
      }
      return this.orchestrator.runTurn(conversationId, messageId, sink, { ...opts, stillMine });
    });
  }

  /** The answer the message already has, if any (then there is nothing to run or to publish again). */
  async findAnswer(message: Message): Promise<TurnResult | undefined> {
    const conv = await this.d.store.getConversation(message.conversationId);
    if (!conv) return undefined;
    const cp = await this.d.store.latestCheckpoint(conv.id);
    return this.orchestrator.answered(conv, cp?.state ?? conv.state, message);
  }

  /** receiveMessage then handleMessage: the synchronous path used by the API in sync mode, the CLI and the evaluation. */
  async chat(conversationId: string, text: string, sink: EventSink, clientMessageId?: string): Promise<TurnResult> {
    const { message } = await this.receiveMessage(conversationId, text, clientMessageId);
    return this.handleMessage(conversationId, message.id, sink);
  }

  /**
   * Finishes the turns that a crash interrupted: the latest checkpoint is not at "done". Run by the CLI's
   * `resume`. In Kafka mode the redelivered record does the same for its own message.
   */
  async resumeInterrupted(sink: EventSink): Promise<TurnResult[]> {
    const out: TurnResult[] = [];
    for (const cp of await this.d.store.listInterrupted()) {
      // One broken conversation must not stop the others from resuming.
      try {
        this.d.log.info("resuming an interrupted turn", {
          conversation: cp.conversationId,
          turn: cp.turn,
          node: cp.node,
        });
        out.push(await this.handleMessage(cp.conversationId, cp.turnState.messageId, sink));
      } catch (err) {
        this.d.log.error("resume failed", { conversation: cp.conversationId, error: (err as Error).message });
      }
    }
    return out;
  }

  /**
   * A person's decision. It waits for the conversation's running turn, is recorded once, and is then
   * carried out. If that is interrupted, the same decision can be sent again (and `maintain` repeats it):
   * the payment has an idempotency key, the message has a fixed id.
   */
  async decideApproval(
    id: string,
    decision: "approve" | "reject",
    reviewer: string,
    note?: string,
    opts: { lockWaitMs?: number } = {},
  ): Promise<{ approval: Approval; action?: ActionRecord }> {
    const { store } = this.d;
    const known = await store.getApproval(id);
    if (!known) throw new NotFoundError(`approval ${id} not found`);
    const status = decision === "approve" ? "approved" : "rejected";
    const conflict = (a: Approval) => new ConflictError(`approval ${id} is already ${a.status}`);
    if (known.status !== "pending" && (known.settledAt || known.status !== status)) throw conflict(known);
    return this.exclusively(known.conversationId, opts.lockWaitMs ?? LOCK_WAIT_MS, async () => {
      const at = this.now();
      const decided = await store.decideApproval(id, status, reviewer, note, at, {
        conversationId: known.conversationId,
        actor: `human:${reviewer}`,
        event: `approval.${status}`,
        data: { approval_id: id, tool: known.tool, amount_cents: known.amountCents, note: note ?? null },
      });
      if (decided) return this.settle(decided, true);
      const current = (await store.getApproval(id))!;
      if (current.settledAt || current.status !== status) throw conflict(current);
      return this.settle(current, false);
    });
  }

  /** Carries a recorded decision out. Every step may run twice; none has a second effect. */
  private async settle(approval: Approval, first: boolean): Promise<{ approval: Approval; action?: ActionRecord }> {
    const { store } = this.d;
    const reviewer = approval.reviewer ?? "console";
    const note = approval.note ? `: ${approval.note}` : "";
    const conv = (await store.getConversation(approval.conversationId))!;
    const cp = await store.latestCheckpoint(conv.id);
    // The checkpoint is the newest state: the conversation is only written when a turn ends.
    const state: ConversationState = structuredClone(cp?.state ?? conv.state);
    let action = (await store.getAction(approval.actionId))!;
    if (first) {
      await store.addTrace({
        conversationId: conv.id,
        turn: state.turn,
        type: "approval.decided",
        agent: "human",
        data: { approval_id: approval.id, status: approval.status, reviewer, note: approval.note ?? null },
        at: this.now(),
      });
    }

    const amount = `${(approval.amountCents / 100).toFixed(2)} USD`;
    let failure: string | undefined;
    if (approval.status === "rejected") {
      await store.updateAction(action.id, { status: "rejected" });
    } else if (!(action.status === "executed" && action.executedAt)) {
      await store.updateAction(action.id, { status: "executing" });
      try {
        // The cap was the reason for the approval; the rules about money are checked again, on today's facts.
        const result = await performAction(
          this.toolDeps,
          approval.tool as ActionTool,
          approval.args,
          action.idempotencyKey,
          state,
          { reviewer, requestedAt: approval.createdAt },
        );
        await completeAction(this.toolDeps, action, result, `human:${reviewer}`, reviewer);
      } catch (err) {
        if (!(err instanceof ActionRefusedError)) throw err;
        failure = err.reasons.join("; ");
        await store.updateAction(action.id, { status: "rejected", result: { reasons: err.reasons } });
      }
      action = (await store.getAction(action.id))!;
    }
    const executed = action.status === "executed";
    await countActions(store, conv.id, state);

    const text =
      approval.status === "rejected"
        ? `A team lead reviewed your request for ${amount} and could not approve it${note}. Reply here if you would like to talk it through.`
        : !executed
          ? `A team lead approved the request, but it can no longer be completed${customerReason(failure)}. Reply here and we will help.`
          : approval.tool === "issue_refund"
            ? `Good news: a team lead approved your refund of ${amount}${note}. It takes 3 to 5 business days to appear on your statement.`
            : `Good news: a team lead approved ${amount} of store credit${note}; it is on your account now.`;
    const messages = await store.listMessages(conv.id);
    const messageId = `msg_${approval.id}`;
    // The version before this one gave the message a random id: recognise that one as well.
    const told = messages.some(
      (m) =>
        m.role === "human" &&
        m.agent === reviewer &&
        !m.id.startsWith("msg_apr") &&
        m.createdAt >= (approval.decidedAt ?? ""),
    );
    if (first || !told)
      await store.addMessage({
        id: messageId,
        conversationId: conv.id,
        turn: state.turn,
        role: "human",
        agent: reviewer,
        text,
        createdAt: this.now(),
      });

    // A conversation that was handed to a person stays with that person.
    const handedOff = state.status === "handed_off";
    const status: ConversationStatus = handedOff ? "handed_off" : executed ? "resolved" : "awaiting_customer";
    const next: ConversationState = {
      ...state,
      status,
      lastOutcome: handedOff ? "handoff" : executed ? "resolved" : "needs_customer",
    };
    if (next.pendingApprovalId === approval.id) next.pendingApprovalId = undefined;
    // The next turn (or the interrupted one, which keeps its node) starts from the latest checkpoint.
    if (cp)
      await store.saveCheckpoint(
        {
          conversationId: conv.id,
          turn: cp.turn,
          node: cp.node,
          turnState: cp.turnState,
          state: next,
          createdAt: this.now(),
        },
        cp.seq,
      );
    await store.saveConversation({ ...conv, status, state: next, updatedAt: this.now() });
    await this.d.platform.publish(conv.id, { type: "reply", agent: "human", text, status }).catch(() => undefined);
    if (executed && !handedOff) await this.events.publish(conversationResolved(conv, next, approval.id, this.now()));
    await store.settleApproval(approval.id, this.now(), failure);
    return { approval: (await store.getApproval(approval.id))!, ...(executed ? { action } : {}) };
  }

  /**
   * Repairs what a crash or an outage left behind: events the broker does not have yet, decisions that
   * were not carried out completely, and actions whose turn was given up between payment and record.
   */
  async maintain(): Promise<void> {
    const { store, log } = this.d;
    await this.events.drain();
    for (const a of await store.listUnsettledApprovals()) {
      try {
        const decision = a.status === "approved" ? "approve" : "reject";
        await this.decideApproval(a.id, decision, a.reviewer ?? "console", a.note, { lockWaitMs: 0 });
        log.info("finished an interrupted approval", { approval: a.id });
      } catch (err) {
        if (!(err instanceof BusyError || err instanceof ConflictError))
          log.warn("approval not carried out yet", { approval: a.id, error: (err as Error).message });
      }
    }
    // Page by page: actions that wait for their turn stay in the list and must not hide the ones behind them.
    let page = await store.listUnfinishedActions();
    while (page.length) {
      for (const a of page) {
        try {
          await this.exclusively(a.conversationId, 0, () => this.reconcile(a.id));
        } catch (err) {
          if (!(err instanceof BusyError))
            log.warn("action not reconciled yet", { action: a.id, error: (err as Error).message });
        }
      }
      page = await store.listUnfinishedActions(page.at(-1));
    }
  }

  /**
   * An action without a result: record what the commerce store wrote, whether its turn is over or was
   * interrupted (the resumed turn then finds the result). If nothing ran, a turn that can still be
   * resumed carries the action out itself; otherwise it is recorded as given up.
   */
  private async reconcile(actionId: string): Promise<void> {
    const { store, commerce } = this.d;
    const a = await store.getAction(actionId);
    if (!a || (a.status !== "executing" && a.status !== "executed") || (a.result && a.executedAt)) return;
    const result = await findPerformed(commerce, a.tool as ActionTool, a.idempotencyKey);
    if (result) return completeAction(this.toolDeps, a, result, `agent:${a.agent}`);
    const cp = await store.latestCheckpoint(a.conversationId);
    if (cp && cp.node !== "done" && cp.turnState.turn === a.turn) return;
    await store.updateAction(a.id, {
      status: "denied",
      result: { reasons: ["the turn was given up before the action ran"] },
    });
  }

  /** Calls `maintain` every `everyMs`, one run at a time. Returns a function that stops it. */
  startMaintenance(everyMs = 10_000): () => Promise<void> {
    let running: Promise<void> | undefined;
    const timer = setInterval(() => {
      running ??= this.maintain()
        .catch((err: Error) => this.d.log.warn("maintenance failed", { error: err.message }))
        .finally(() => (running = undefined));
    }, everyMs);
    timer.unref();
    return async () => {
      clearInterval(timer);
      await running;
    };
  }

  view(conversationId: string, full: true): Promise<ConsoleView>;
  view(conversationId: string, full: false): Promise<PublicView>;
  view(conversationId: string, full: boolean): Promise<ConsoleView | PublicView>;
  async view(conversationId: string, full: boolean): Promise<ConsoleView | PublicView> {
    const conversation = await this.d.store.getConversation(conversationId);
    if (!conversation) throw new NotFoundError(`conversation ${conversationId} not found`);
    const messages = await this.d.store.listMessages(conversationId);
    const typing = await this.d.platform.getTyping(conversationId).catch(() => null);
    if (!full) {
      const { state, ...rest } = conversation;
      return {
        conversation: {
          ...rest,
          state: {
            status: state.status,
            turn: state.turn,
            customer: {
              verified: state.customer.verified,
              ...(state.customer.name ? { name: state.customer.name } : {}),
            },
            language: state.language,
            ...(state.activeAgent ? { activeAgent: state.activeAgent } : {}),
            ...(state.lastOutcome ? { lastOutcome: state.lastOutcome } : {}),
          },
        },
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
