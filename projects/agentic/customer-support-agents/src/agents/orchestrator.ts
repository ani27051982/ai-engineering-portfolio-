// Author: Animesh Kumar Dubey

/**
 * One customer turn through the agents, written as a small state machine instead of a framework:
 *
 *   route (supervisor) -> specialist (model call) <-> tools (one call per step) -> respond -> done
 *                      \-> handoff -> respond         \-> handoff (asked for, budget, invalid output)
 *
 * The turn state (node, the specialist's scratch messages, pending tool calls, budget counters) and
 * the conversation state are checkpointed in the store after every step, so a turn interrupted by a
 * crash continues from its last checkpoint. Actions carry idempotency keys, so a resumed turn never
 * repeats a refund that already ran.
 */
import type { Settings } from "../config.js";
import type { ChatMessage, ChatModel, ModelRequest, ModelResponse } from "../llm/types.js";
import type { SupportStore, Conversation, Message, TraceType } from "../store/types.js";
import type { Platform } from "../platform/types.js";
import { conversationResolved, type EventPublisher } from "../events/publisher.js";
import type { Clock } from "../util/clock.js";
import { sleep } from "../util/clock.js";
import type { IdGenerator } from "../util/ids.js";
import type { Logger } from "../util/logger.js";
import { cut } from "../util/text.js";
import type { CustomerMemory } from "./memory.js";
import { ToolRuntime, type ToolDeps } from "../tools/runtime.js";
import { toolsFor } from "../tools/specs.js";
import { contextMessage, systemPrompt, wrapCustomerText, wrapToolOutput } from "./prompts.js";
import {
  extractJson,
  HandoffSummarySchema,
  RouteDecisionSchema,
  SpecialistOutputSchema,
  type HandoffSummary,
  type RouteDecision,
  type SpecialistName,
  type SpecialistOutput,
} from "./schemas.js";
import { newTurn, type ConversationState, type ConversationStatus, type TurnState } from "./state.js";
import { AGENT_LABELS, type AgentEvent, type EventSink } from "./events.js";
import type { z } from "zod";

export interface OrchestratorDeps {
  store: SupportStore;
  model: ChatModel;
  toolDeps: ToolDeps;
  memory: CustomerMemory;
  platform: Platform;
  events: EventPublisher;
  clock: Clock;
  ids: IdGenerator;
  log: Logger;
  settings: Pick<Settings, "budgets" | "streamTokenDelayMs" | "businessDate">;
}

export class CrashForTest extends Error {}

export interface TurnResult {
  conversationId: string;
  turn: number;
  reply: string;
  agent: string;
  status: ConversationStatus;
  outcome: NonNullable<ConversationState["lastOutcome"]>;
  resumed: boolean;
  steps: number;
  tokens: number;
}

const HISTORY = 12;
const HANDED_OFF_REPLY =
  "Your conversation is with our support team now. A person has a summary of everything so far and will reply here.";
const DEFAULT_HANDOFF_REPLY =
  "I have passed your conversation to a member of our support team. They have a summary of everything so far and will reply here.";

function statusFor(outcome: NonNullable<ConversationState["lastOutcome"]>): ConversationStatus {
  return {
    resolved: "resolved",
    needs_customer: "awaiting_customer",
    handoff: "handed_off",
    awaiting_approval: "awaiting_approval",
  }[outcome] as ConversationStatus;
}

/** What the agents (or the system) said, as opposed to the customer or a person of the support team. */
const isAnswer = (m: Pick<Message, "role">): boolean => m.role === "agent" || m.role === "system";

export class Orchestrator {
  private readonly runtime: ToolRuntime;
  constructor(private readonly d: OrchestratorDeps) {
    this.runtime = new ToolRuntime(d.toolDeps);
  }

  /**
   * Runs (or resumes) the turn that answers `messageId`; for a message that was answered before, returns
   * that answer. `stillMine` is asked before every step and throws when the conversation's lock is lost.
   * `crashAfterCheckpoints` throws after that many checkpoints, for the crash-and-resume tests.
   */
  async runTurn(
    conversationId: string,
    messageId: string,
    sink: EventSink,
    opts: { crashAfterCheckpoints?: number; stillMine?: () => void } = {},
  ): Promise<TurnResult> {
    const { store } = this.d;
    const conv = await store.getConversation(conversationId);
    if (!conv) throw new Error(`conversation ${conversationId} not found`);
    const message = await store.getMessage(messageId);
    if (!message || message.conversationId !== conversationId) throw new Error(`message ${messageId} not found`);

    const cp = await store.latestCheckpoint(conversationId);
    if (cp?.turnState.messageId === messageId && cp.node === "done")
      return this.finished(conv, cp.turnState, cp.state, false);
    let state: ConversationState = cp?.state ?? conv.state;
    let ts: TurnState;
    let resumed = false;
    let seq = cp?.seq ?? 0;
    const emit = async (e: AgentEvent) => {
      await sink.emit(e);
      await this.d.platform.publish(conversationId, e).catch(() => undefined);
    };
    let checkpoints = 0;
    const checkpoint = async () => {
      const saved = await store.saveCheckpoint(
        { conversationId, turn: ts.turn, node: ts.node, turnState: ts, state, createdAt: this.now() },
        seq,
      );
      seq = saved.seq;
      checkpoints += 1;
      if (opts.crashAfterCheckpoints !== undefined && checkpoints >= opts.crashAfterCheckpoints)
        throw new CrashForTest(`crash after ${checkpoints} checkpoints`);
    };

    if (cp?.turnState.messageId === messageId) {
      ts = cp.turnState;
      resumed = true;
      await this.trace(conversationId, ts.turn, "turn.resumed", undefined, { node: ts.node });
      this.d.log.info("turn resumed from checkpoint", { conversation: conversationId, turn: ts.turn, node: ts.node });
    } else {
      const answered = await this.answered(conv, state, message);
      if (answered) return answered;
      state = { ...state, turn: Math.max(state.turn, message.turn) };
      ts = newTurn(message.turn, messageId);
      await this.trace(conversationId, ts.turn, "turn.started", undefined, { message_id: messageId });
      // Before the first model call, so a turn that stops there can be found and resumed as well.
      await store
        .saveCheckpoint(
          { conversationId, turn: ts.turn, node: ts.node, turnState: ts, state, createdAt: this.now() },
          seq,
        )
        .then((saved) => (seq = saved.seq));
    }
    await emit({ type: "turn.started", turn: ts.turn, resumed });

    const transcript = await store.listMessages(conversationId);
    const history = transcript.filter((m) => m.turn < ts.turn);

    while (ts.node !== "done") {
      opts.stillMine?.();
      switch (ts.node) {
        case "route":
          await this.route(conv, state, ts, message, history, emit);
          break;
        case "specialist":
          await this.specialist(conv, state, ts, message, history, emit);
          break;
        case "tools":
          await this.tools(conv, state, ts, emit);
          break;
        case "handoff":
          await this.handoff(conv, state, ts, transcript, emit);
          break;
        case "respond":
          state = await this.respond(conv, state, ts, emit);
          break;
      }
      await checkpoint();
    }
    await this.d.platform.setTyping(conversationId, null).catch(() => undefined);
    const fresh = (await store.getConversation(conversationId))!;
    return this.finished(fresh, ts, state, resumed);
  }

  /** The stored answer of a message whose turn finished some turns ago (a late retry). */
  async answered(conv: Conversation, state: ConversationState, message: Message): Promise<TurnResult | undefined> {
    const reply = (await this.d.store.listMessages(conv.id)).find((m) => m.turn === message.turn && isAnswer(m));
    if (!reply) return undefined;
    const trace = (await this.d.store.listTrace(conv.id)).filter((t) => t.turn === message.turn);
    const outcome = trace.find((t) => t.type === "reply")?.data.status as TurnResult["outcome"] | undefined;
    const end = trace.find((t) => t.type === "turn.finished")?.data;
    return {
      conversationId: conv.id,
      turn: message.turn,
      reply: reply.text,
      agent: reply.agent ?? "supervisor",
      status: state.status,
      outcome: outcome ?? state.lastOutcome ?? "needs_customer",
      resumed: false,
      steps: Number(end?.steps ?? 0),
      tokens: Number(end?.tokens ?? 0),
    };
  }

  private finished(conv: Conversation, ts: TurnState, state: ConversationState, resumed: boolean): TurnResult {
    return {
      conversationId: conv.id,
      turn: ts.turn,
      reply: ts.reply ?? "",
      agent: ts.replyAgent ?? "supervisor",
      status: state.status,
      outcome: state.lastOutcome ?? "needs_customer",
      resumed,
      steps: ts.steps,
      tokens: ts.tokens,
    };
  }

  private now(): string {
    return this.d.clock.now().toISOString();
  }

  private async trace(
    conversationId: string,
    turn: number,
    type: TraceType,
    agent: string | undefined,
    data: Record<string, unknown>,
  ): Promise<void> {
    await this.d.store.addTrace({ conversationId, turn, type, ...(agent ? { agent } : {}), data, at: this.now() });
  }

  /** Calls the model and validates its final answer; one retry with the validation error, then undefined. */
  private async validated<T>(
    req: ModelRequest,
    schema: z.ZodType<T>,
    ts: TurnState,
    conversationId: string,
  ): Promise<{ value?: T; response?: ModelResponse }> {
    const messages = [...req.messages];
    for (let attempt = 0; attempt < 2; attempt++) {
      const response = await this.callModel({ ...req, messages }, ts, conversationId);
      try {
        return { value: schema.parse(extractJson(response.text ?? "")), response };
      } catch (err) {
        const issue = cut((err as Error).message, 300);
        await this.trace(conversationId, ts.turn, "model.invalid", req.agent, { attempt: attempt + 1, issue });
        messages.push(
          { role: "assistant", content: response.text ?? "" },
          { role: "user", content: `That answer was not valid (${issue}). Answer again with only the JSON object.` },
        );
      }
    }
    return {};
  }

  private async callModel(req: ModelRequest, ts: TurnState, conversationId: string): Promise<ModelResponse> {
    const started = performance.now();
    const res = await this.d.model.complete(req);
    ts.steps += 1;
    ts.tokens += res.usage.inputTokens + res.usage.outputTokens;
    await this.trace(conversationId, ts.turn, "model.call", req.agent, {
      provider: this.d.model.provider,
      model: this.d.model.model,
      stand_in: this.d.model.isStandIn,
      tool_calls: res.toolCalls.map((c) => c.name),
      input_tokens: res.usage.inputTokens,
      output_tokens: res.usage.outputTokens,
      latency_ms: Math.round(performance.now() - started),
    });
    return res;
  }

  private async route(
    conv: Conversation,
    state: ConversationState,
    ts: TurnState,
    message: Message,
    history: Message[],
    emit: (e: AgentEvent) => Promise<void>,
  ): Promise<void> {
    if (state.status === "handed_off") {
      ts.reply = HANDED_OFF_REPLY;
      ts.replyAgent = "system";
      ts.node = "respond";
      return;
    }
    await emit({ type: "agent", agent: "supervisor", label: AGENT_LABELS.supervisor! });
    await this.d.platform.setTyping(conv.id, "supervisor").catch(() => undefined);
    const payload = {
      customer_message: message.text,
      recent: history.slice(-6).map((m) => ({ role: m.role, text: cut(m.text, 500) })),
      state: {
        verified: state.customer.verified,
        active_agent: state.activeAgent ?? null,
        last_outcome: state.lastOutcome ?? null,
      },
    };
    const { value } = await this.validated<RouteDecision>(
      {
        agent: "supervisor",
        system: systemPrompt("supervisor"),
        messages: [{ role: "user", content: JSON.stringify(payload) }],
        tools: [],
        maxTokens: 400,
      },
      RouteDecisionSchema,
      ts,
      conv.id,
    );
    const decision: RouteDecision = value ?? {
      intent: "unclear",
      language: state.language,
      sentiment: state.sentiment,
      route: "handoff",
      injection_suspected: false,
      confidence: 0,
    };
    ts.route = decision;
    state.language = decision.language;
    state.sentiment = decision.sentiment;
    state.intent = decision.intent;
    state.injectionSuspected = state.injectionSuspected || decision.injection_suspected;
    await this.trace(conv.id, ts.turn, "route", "supervisor", { ...decision, fallback: value === undefined });
    await emit({
      type: "route",
      intent: decision.intent,
      route: decision.route,
      language: decision.language,
      sentiment: decision.sentiment,
      injection_suspected: decision.injection_suspected,
    });

    switch (decision.route) {
      case "clarify":
        ts.reply = decision.clarifying_question!;
        ts.replyAgent = "supervisor";
        ts.output = { reply: ts.reply, status: "needs_customer", citations: [] };
        ts.node = "respond";
        break;
      case "close":
        ts.reply = decision.reply!;
        ts.replyAgent = "supervisor";
        ts.output = { reply: ts.reply, status: "resolved", citations: [] };
        ts.node = "respond";
        break;
      case "handoff":
        ts.handoffReason = value
          ? "the customer asked for a person"
          : "the supervisor's output failed validation twice";
        ts.node = "handoff";
        break;
      default:
        ts.agent = decision.route;
        state.activeAgent = decision.route;
        ts.node = "specialist";
    }
  }

  private async specialistContext(state: ConversationState, agent: SpecialistName, message: Message): Promise<string> {
    const notes =
      state.customer.verified && state.customer.customerId
        ? await this.d.memory.recall(state.customer.customerId, message.text, 3).catch(() => [])
        : [];
    return contextMessage({
      business_date: this.d.settings.businessDate,
      agent,
      language: state.language,
      sentiment: state.sentiment,
      intent: state.intent ?? "unclear",
      injection_suspected: state.injectionSuspected,
      customer: {
        verified: state.customer.verified,
        verification_attempts: state.verificationAttempts,
        ...(state.customer.customerId ? { customer_id: state.customer.customerId } : {}),
        ...(state.customer.name ? { name: state.customer.name } : {}),
        ...(state.customer.tier ? { tier: state.customer.tier } : {}),
      },
      memory: notes.map((n) => `${n.kind}: ${n.text}`),
    });
  }

  private overBudget(ts: TurnState): string | undefined {
    const b = this.d.settings.budgets;
    if (ts.steps >= b.maxStepsPerTurn) return `step budget of ${b.maxStepsPerTurn} per turn exhausted`;
    if (ts.tokens >= b.maxTokensPerTurn) return `token budget of ${b.maxTokensPerTurn} per turn exhausted`;
    return undefined;
  }

  private async specialist(
    conv: Conversation,
    state: ConversationState,
    ts: TurnState,
    message: Message,
    history: Message[],
    emit: (e: AgentEvent) => Promise<void>,
  ): Promise<void> {
    const agent = ts.agent!;
    const budget = this.overBudget(ts);
    if (budget) {
      ts.handoffReason = budget;
      ts.node = "handoff";
      return;
    }
    if (ts.scratch.length === 0) {
      await emit({ type: "agent", agent, label: AGENT_LABELS[agent]! });
      await this.trace(conv.id, ts.turn, "agent.started", agent, {});
    }
    await this.d.platform.setTyping(conv.id, agent).catch(() => undefined);
    await emit({ type: "typing", agent });
    const messages: ChatMessage[] = [
      { role: "user", content: await this.specialistContext(state, agent, message) },
      ...history
        .slice(-HISTORY)
        .map((m): ChatMessage =>
          m.role === "customer"
            ? { role: "user", content: wrapCustomerText(m.text) }
            : { role: "assistant", content: m.text },
        ),
      { role: "user", content: wrapCustomerText(message.text) },
      ...ts.scratch,
    ];
    const res = await this.callModel(
      { agent, system: systemPrompt(agent), messages, tools: toolsFor(agent), maxTokens: 800 },
      ts,
      conv.id,
    );
    if (res.toolCalls.length) {
      ts.scratch.push({ role: "assistant", ...(res.text ? { content: res.text } : {}), toolCalls: res.toolCalls });
      ts.pendingCalls = res.toolCalls;
      ts.node = "tools";
      return;
    }
    let output: SpecialistOutput | undefined;
    let issue = "";
    try {
      output = SpecialistOutputSchema.parse(extractJson(res.text ?? ""));
    } catch (err) {
      issue = cut((err as Error).message, 300);
    }
    if (!output) {
      ts.invalidOutputs += 1;
      await this.trace(conv.id, ts.turn, "model.invalid", agent, { attempt: ts.invalidOutputs, issue });
      if (ts.invalidOutputs >= 2) {
        ts.handoffReason = "the agent's output failed validation twice";
        ts.node = "handoff";
        return;
      }
      ts.scratch.push(
        { role: "assistant", content: res.text ?? "" },
        { role: "user", content: `That answer was not valid (${issue}). Answer again with only the JSON object.` },
      );
      return;
    }
    ts.output = output;
    if (output.status === "handoff" || ts.handoffReason) {
      ts.handoffReason = ts.handoffReason ?? output.handoff_reason ?? "the agent handed the conversation over";
      ts.node = "handoff";
      return;
    }
    ts.reply = output.reply;
    ts.replyAgent = agent;
    ts.node = "respond";
  }

  private async tools(
    conv: Conversation,
    state: ConversationState,
    ts: TurnState,
    emit: (e: AgentEvent) => Promise<void>,
  ): Promise<void> {
    const agent = ts.agent!;
    const call = ts.pendingCalls[0];
    if (!call) {
      ts.node = "specialist";
      return;
    }
    // Checked here only: an answer that needs no further tool call is still welcome after the last one.
    const { maxToolCallsPerTurn } = this.d.settings.budgets;
    const budget =
      this.overBudget(ts) ??
      (ts.toolCalls >= maxToolCallsPerTurn
        ? `tool call budget of ${maxToolCallsPerTurn} per turn exhausted`
        : undefined);
    if (budget) {
      for (const c of ts.pendingCalls) {
        ts.scratch.push({
          role: "tool",
          toolCallId: c.id,
          name: c.name,
          content: wrapToolOutput(c.name, c.id, { ok: false, error: "not_executed", message: budget }, false),
        });
      }
      ts.pendingCalls = [];
      ts.handoffReason = budget;
      ts.node = "handoff";
      return;
    }
    ts.toolCalls += 1;
    ts.steps += 1;
    await emit({ type: "tool.call", agent, tool: call.name, args: call.arguments });
    await this.trace(conv.id, ts.turn, "tool.call", agent, { call_id: call.id, tool: call.name, args: call.arguments });
    const exec = await this.runtime.execute(call, { conversationId: conv.id, turn: ts.turn, agent, state });
    await this.trace(conv.id, ts.turn, "tool.result", agent, {
      call_id: call.id,
      tool: call.name,
      outcome: exec.outcome,
      flagged: exec.flagged,
      latency_ms: exec.latencyMs,
      result: exec.result,
      ...(exec.idempotencyKey ? { idempotency_key: exec.idempotencyKey } : {}),
    });
    await emit({ type: "tool.result", agent, tool: call.name, outcome: exec.outcome, flagged: exec.flagged });
    if (exec.flagged) state.injectionSuspected = true;
    if (exec.policy) {
      await this.trace(conv.id, ts.turn, "policy.decision", "policy", {
        tool: call.name,
        args: call.arguments,
        ...exec.policy,
      });
      await emit({
        type: "policy",
        agent,
        tool: call.name,
        outcome: exec.policy.outcome,
        rules: exec.policy.rules,
        reasons: exec.policy.reasons,
      });
    }
    if (exec.outcome === "pending_approval" && exec.approvalId) {
      ts.approvalRequested = true;
      ts.approvalId = exec.approvalId;
      await this.trace(conv.id, ts.turn, "approval.requested", agent, {
        approval_id: exec.approvalId,
        tool: call.name,
      });
      await emit({
        type: "approval.requested",
        approval_id: exec.approvalId,
        tool: call.name,
        amount_cents: Number((call.arguments as { amount_cents?: number }).amount_cents ?? 0),
      });
    }
    if (exec.handoffRequested) ts.handoffReason = exec.handoffRequested.reason;
    ts.scratch.push({
      role: "tool",
      toolCallId: call.id,
      name: call.name,
      content: wrapToolOutput(call.name, call.id, exec.result, exec.flagged),
    });
    ts.pendingCalls = ts.pendingCalls.slice(1);
    if (ts.pendingCalls.length === 0) ts.node = "specialist";
  }

  private async handoff(
    conv: Conversation,
    state: ConversationState,
    ts: TurnState,
    transcript: Message[],
    emit: (e: AgentEvent) => Promise<void>,
  ): Promise<void> {
    await emit({ type: "agent", agent: "handoff", label: AGENT_LABELS.handoff! });
    const reason = ts.handoffReason ?? "handoff requested";
    const trace = await this.d.store.listTrace(conv.id);
    const actions = await this.d.store.listActions({ conversationId: conv.id });
    const payload = {
      reason,
      customer: {
        verified: state.customer.verified,
        customer_id: state.customer.customerId,
        name: state.customer.name,
      },
      intent: state.intent,
      sentiment: state.sentiment,
      injection_suspected: state.injectionSuspected,
      transcript: transcript.slice(-16).map((m) => ({ role: m.role, text: cut(m.text, 600) })),
      tool_evidence: trace
        .filter((t) => t.type === "tool.result")
        .slice(-10)
        .map((t) => ({
          tool: String(t.data.tool),
          outcome: String(t.data.outcome),
          summary: cut(JSON.stringify(t.data.result), 300),
        })),
      actions: actions.map((a) => ({
        tool: a.tool,
        status: a.status,
        amount_cents: a.amountCents,
        reasons: a.reasons,
      })),
    };
    const { value } = await this.validated<HandoffSummary>(
      {
        agent: "handoff",
        system: systemPrompt("handoff"),
        messages: [{ role: "user", content: JSON.stringify(payload) }],
        tools: [],
        maxTokens: 800,
      },
      HandoffSummarySchema,
      ts,
      conv.id,
    );
    const summary: HandoffSummary = value ?? {
      summary: `Handoff: ${reason}. The handoff agent's summary failed validation; read the transcript.`,
      customer: state.customer.verified
        ? `${state.customer.name ?? ""} (${state.customer.customerId ?? ""})`
        : "unverified",
      verified: state.customer.verified,
      intent: state.intent ?? "unclear",
      orders: [],
      evidence: [],
      attempted: actions.map((a) => `${a.tool} ${a.status}`),
      recommended_next_step: "Read the transcript and reply to the customer.",
      priority: "normal",
    };
    state.handoff = summary;
    await this.trace(conv.id, ts.turn, "handoff", "handoff", { reason, summary });
    await this.d.store.appendAudit(
      {
        conversationId: conv.id,
        actor: "agent:handoff",
        event: "conversation.handed_off",
        data: { reason, priority: summary.priority },
      },
      this.now(),
    );
    await emit({ type: "handoff", reason, priority: summary.priority });
    ts.reply = ts.output?.status === "handoff" ? ts.output.reply : DEFAULT_HANDOFF_REPLY;
    ts.replyAgent = ts.output?.status === "handoff" ? (ts.agent ?? "handoff") : "handoff";
    ts.output = { reply: ts.reply, status: "handoff", citations: ts.output?.citations ?? [], handoff_reason: reason };
    ts.node = "respond";
  }

  private async outcome(agent: string, ts: TurnState): Promise<NonNullable<ConversationState["lastOutcome"]>> {
    // A handoff wins over an approval: the customer was told that a person takes over.
    if (agent === "system" || ts.output?.status === "handoff") return "handoff";
    if (ts.approvalRequested) {
      // Usually still pending. After a crash the decision can be older than this reply.
      const approval = ts.approvalId ? await this.d.store.getApproval(ts.approvalId) : undefined;
      if (approval?.status === "approved") return "resolved";
      if (approval?.status === "rejected") return "needs_customer";
      return "awaiting_approval";
    }
    return ts.output?.status ?? "needs_customer";
  }

  private async respond(
    conv: Conversation,
    state: ConversationState,
    ts: TurnState,
    emit: (e: AgentEvent) => Promise<void>,
  ): Promise<ConversationState> {
    const { store } = this.d;
    const reply = ts.reply ?? DEFAULT_HANDOFF_REPLY;
    const agent = ts.replyAgent ?? "supervisor";
    const already = (await store.listMessages(conv.id)).some((m) => m.turn === ts.turn && isAnswer(m));
    if (!already) {
      // The reply is shown only after it passed validation; then it is streamed word by word.
      for (const piece of reply.match(/\S+\s*/g) ?? [reply]) {
        await emit({ type: "token", text: piece });
        if (this.d.settings.streamTokenDelayMs > 0) await sleep(this.d.settings.streamTokenDelayMs);
      }
      await store.addMessage({
        id: this.d.ids.next("msg"),
        conversationId: conv.id,
        turn: ts.turn,
        role: agent === "system" ? "system" : "agent",
        agent,
        text: reply,
        createdAt: this.now(),
      });
    }
    const outcome = await this.outcome(agent, ts);
    const before = state.status;
    const next: ConversationState = { ...state, lastOutcome: outcome, status: statusFor(outcome) };
    // A refund that still waits for a person keeps the conversation waiting, whatever this turn was about.
    const waiting = next.pendingApprovalId && (await store.getApproval(next.pendingApprovalId))?.status === "pending";
    if (!waiting) next.pendingApprovalId = undefined;
    else if (next.status !== "handed_off") next.status = "awaiting_approval";
    const fresh = (await store.getConversation(conv.id))!;
    await store.saveConversation({
      ...fresh,
      status: next.status,
      state: next,
      ...(next.customer.customerId ? { customerId: next.customer.customerId } : {}),
      ...(next.customer.name ? { customerName: next.customer.name } : {}),
      updatedAt: this.now(),
    });
    await this.trace(conv.id, ts.turn, "reply", agent, {
      text: reply,
      status: outcome,
      citations: ts.output?.citations ?? [],
    });
    await this.trace(conv.id, ts.turn, "turn.finished", undefined, {
      status: next.status,
      steps: ts.steps,
      tool_calls: ts.toolCalls,
      tokens: ts.tokens,
    });
    await emit({ type: "reply", agent, text: reply, status: outcome });
    await emit({ type: "done", status: next.status, turn: ts.turn });
    const recent = (await store.listMessages(conv.id)).slice(-6).map((m) => ({ role: m.role, text: cut(m.text, 300) }));
    await this.d.platform
      .saveSession(
        conv.id,
        {
          status: next.status,
          ...(next.activeAgent ? { activeAgent: next.activeAgent } : {}),
          verified: next.customer.verified,
          turn: next.turn,
          recent,
        },
        3600,
      )
      .catch(() => undefined);

    if ((next.status === "resolved" || next.status === "handed_off") && before !== next.status) {
      if (next.status === "resolved" && next.customer.verified && next.customer.customerId) {
        await this.d.memory
          .remember({
            customerId: next.customer.customerId,
            kind: "prior_issue",
            text: `${next.intent ?? "request"}: ${cut(reply, 240)}`,
            createdAt: this.now(),
          })
          .catch(() => undefined);
      }
      await this.d.events.publish(conversationResolved(conv, next, `turn${ts.turn}`, this.now()));
    }
    ts.node = "done";
    return next;
  }
}
