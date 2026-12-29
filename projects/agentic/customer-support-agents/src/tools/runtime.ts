// Author: Animesh Kumar Dubey

/**
 * Runs one tool call for one agent: allowlist, argument validation, identity gate, ownership,
 * policy checker, idempotent execution, audit. Returns what the model is shown and what the trace
 * records. Nothing here trusts the model: every fact comes from the commerce backend.
 */
import type { PolicySettings } from "../config.js";
import type {
  ActionGuard,
  CommerceFacts,
  CommerceStore,
  Product,
  Refund,
  ReturnRecord,
  StoreCredit,
} from "../commerce/types.js";
import { ActionRefusedError, receivedReturns, refundableCents } from "../commerce/ledger.js";
import { actionExecuted, type EventPublisher } from "../events/publisher.js";
import type { HelpCenter } from "../helpcenter/search.js";
import type { SupportStore, ActionRecord } from "../store/types.js";
import type { ConversationState } from "../agents/state.js";
import type { SpecialistName } from "../agents/schemas.js";
import type { ToolCall } from "../llm/types.js";
import type { Clock } from "../util/clock.js";
import type { IdGenerator } from "../util/ids.js";
import { canonicalJson, sha256 } from "../util/hash.js";
import { isStoreOutage } from "../util/outage.js";
import {
  ACTION_TOOLS,
  checkCreateReturn,
  checkRefund,
  checkStoreCredit,
  returnEligibility,
  type ActionTool,
  type PolicyDecision,
  type PolicyFacts,
} from "../policy/checker.js";
import { isSuspicious } from "../policy/injection.js";
import type { Platform } from "../platform/types.js";
import { ACCOUNT_TOOLS, ALLOWLISTS, TOOL_SCHEMAS, type ToolName } from "./specs.js";

export type ToolOutcome =
  "ok" | "invalid" | "not_allowed" | "verification_required" | "denied" | "pending_approval" | "not_found" | "error";

export interface ToolExecution {
  callId: string;
  tool: string;
  agent: SpecialistName;
  args: unknown;
  outcome: ToolOutcome;
  /** What the model sees (inside the untrusted wrapper). */
  result: Record<string, unknown>;
  flagged: boolean;
  policy?: PolicyDecision;
  actionId?: string;
  approvalId?: string;
  idempotencyKey?: string;
  handoffRequested?: { reason: string; priority: "normal" | "high" };
  latencyMs: number;
}

type ToolResult = Omit<ToolExecution, "callId" | "tool" | "agent" | "args" | "latencyMs">;

export interface ToolDeps {
  commerce: CommerceStore;
  help: HelpCenter;
  store: SupportStore;
  platform: Platform;
  events: EventPublisher;
  policy: PolicySettings;
  clock: Clock;
  ids: IdGenerator;
}

export interface ToolContext {
  conversationId: string;
  turn: number;
  agent: SpecialistName;
  state: ConversationState;
}

/**
 * Same action, same arguments, same conversation: same key, so a retry or a resumed turn never repeats
 * it. The free-text note is left out: other words for the reason are not another refund.
 */
export function idempotencyKey(conversationId: string, tool: string, args: Record<string, unknown>): string {
  return keyWithNote(conversationId, tool, { ...args, note: undefined });
}

/** The key the version before this one gave an action: with the note. Its rows are still found by it. */
function keyWithNote(conversationId: string, tool: string, args: Record<string, unknown>): string {
  return `${conversationId}:${tool}:${sha256(canonicalJson(args)).slice(0, 16)}`;
}

async function productMap(commerce: CommerceStore, skus: string[]): Promise<Map<string, Product>> {
  const out = new Map<string, Product>();
  for (const sku of new Set(skus)) {
    const p = await commerce.getProduct(sku);
    if (p) out.set(sku, p);
  }
  return out;
}

function policyFacts(facts: CommerceFacts, state: ConversationState, now: string): PolicyFacts {
  return {
    ...facts,
    now,
    verified: state.customer.verified,
    actionsExecuted: state.actionsExecuted,
    goodwillCentsGiven: state.goodwillCentsGiven,
  };
}

export async function loadFacts(deps: ToolDeps, state: ConversationState, orderId?: string): Promise<PolicyFacts> {
  const facts = await deps.commerce.loadFacts(state.customer.customerId, orderId);
  return policyFacts(facts, state, deps.clock.now().toISOString());
}

export function evaluateAction(
  tool: ActionTool,
  args: Record<string, unknown>,
  facts: PolicyFacts,
  policy: PolicySettings,
): PolicyDecision {
  switch (tool) {
    case "create_return":
      return checkCreateReturn(args as Parameters<typeof checkCreateReturn>[0], facts, policy);
    case "issue_refund":
      return checkRefund(args as Parameters<typeof checkRefund>[0], facts, policy);
    case "apply_store_credit":
      return checkStoreCredit(args as Parameters<typeof checkStoreCredit>[0], facts, policy);
  }
}

const returnResult = (r: ReturnRecord) => ({
  return_id: r.id,
  status: r.status,
  label_url: r.labelUrl,
  order_id: r.orderId,
  sku: r.sku,
});
const refundResult = (r: Refund) => ({
  refund_id: r.id,
  order_id: r.orderId,
  amount_cents: r.amountCents,
  reason: r.reason,
  idempotency_key: r.idempotencyKey,
});
const creditResult = (c: StoreCredit) => ({
  credit_id: c.id,
  amount_cents: c.amountCents,
  reason: c.reason,
  idempotency_key: c.idempotencyKey,
});

/**
 * Carries an action out against the commerce backend with its idempotency key. Used by agents and by
 * approvals. The policy is evaluated once more inside the transaction that writes, on facts read under
 * the customer's lock; ActionRefusedError means that it no longer allows the action.
 */
export async function performAction(
  deps: ToolDeps,
  tool: ActionTool,
  args: Record<string, unknown>,
  key: string,
  state: ConversationState,
  approval?: { reviewer: string; requestedAt: string },
): Promise<Record<string, unknown>> {
  const at = deps.clock.now().toISOString();
  const customerId = state.customer.customerId!;
  const approved = approval ? { approvedBy: approval.reviewer } : {};
  const guard: ActionGuard = (facts) => {
    const known = {
      ...policyFacts(facts, state, at),
      ...(approval ? { approvedRequestAt: approval.requestedAt } : {}),
    };
    const d = evaluateAction(tool, args, known, deps.policy);
    // The cap is what the approval was for; without one, the action must be allowed outright.
    if (d.outcome === "deny" || (d.outcome === "require_approval" && !approval))
      throw new ActionRefusedError(
        d.reasons.map((reason) => ({ rule: "policy", reason })),
        d.rules,
      );
  };
  switch (tool) {
    case "create_return": {
      const input = {
        orderId: String(args.order_id),
        customerId,
        sku: String(args.sku),
        qty: Number(args.qty ?? 1),
        reason: args.reason as ReturnRecord["reason"],
      };
      return returnResult((await deps.commerce.createReturn(input, key, at, guard)).value);
    }
    case "issue_refund": {
      const input = {
        orderId: String(args.order_id),
        amountCents: Number(args.amount_cents),
        reason: args.reason as Refund["reason"],
        idempotencyKey: key,
        ...(typeof args.return_id === "string" ? { returnId: args.return_id } : {}),
        ...approved,
      };
      return refundResult((await deps.commerce.issueRefund(input, at, guard)).value);
    }
    case "apply_store_credit": {
      const input = {
        customerId,
        amountCents: Number(args.amount_cents),
        reason: args.reason as StoreCredit["reason"],
        idempotencyKey: key,
        ...(typeof args.order_id === "string" ? { orderId: args.order_id } : {}),
        ...approved,
      };
      return creditResult((await deps.commerce.applyStoreCredit(input, at, guard)).value);
    }
  }
}

/** What an action wrote, if it ran: how an interrupted action is told apart from one that never happened. */
export async function findPerformed(
  commerce: CommerceStore,
  tool: ActionTool,
  key: string,
): Promise<Record<string, unknown> | undefined> {
  switch (tool) {
    case "create_return": {
      const r = await commerce.findReturnByKey(key);
      return r && returnResult(r);
    }
    case "issue_refund": {
      const r = await commerce.findRefundByKey(key);
      return r && refundResult(r);
    }
    case "apply_store_credit": {
      const c = await commerce.findCreditByKey(key);
      return c && creditResult(c);
    }
  }
}

/** Records that an action was carried out: result, audit entry and event, together and once. */
export async function completeAction(
  deps: ToolDeps,
  action: ActionRecord,
  result: Record<string, unknown>,
  actor: string,
  approvedBy?: string,
): Promise<void> {
  const at = deps.clock.now().toISOString();
  const event = actionExecuted(action, at, approvedBy);
  const first = await deps.store.completeAction(
    action.id,
    { result, executedAt: at },
    {
      conversationId: action.conversationId,
      actor,
      event: "action.executed",
      data: { tool: action.tool, action_id: action.id, idempotency_key: action.idempotencyKey, ...result },
    },
    deps.events.stored(event),
  );
  if (first) await deps.events.actionDone(event);
}

/** Sets the conversation's counters from the recorded actions, so a repeated step never counts twice. */
export async function countActions(
  store: SupportStore,
  conversationId: string,
  state: ConversationState,
): Promise<void> {
  const executed = (await store.listActions({ conversationId })).filter((a) => a.status === "executed");
  state.actionsExecuted = executed.length;
  state.goodwillCentsGiven = executed
    .filter((a) => a.args.reason === "goodwill" || a.args.reason === "service_failure")
    .reduce((s, a) => s + (a.amountCents ?? 0), 0);
}

const VERIFICATION_WINDOW_SECONDS = 86_400;

function amountOf(args: Record<string, unknown>): number | undefined {
  return typeof args.amount_cents === "number" ? args.amount_cents : undefined;
}

const isRefused = (a: ActionRecord): boolean => a.status === "denied" || a.status === "rejected";

/** The decision to report for an action that was already decided. */
function priorDecision(outcome: PolicyDecision["outcome"], a: ActionRecord): PolicyDecision {
  const later = a.result?.reasons;
  const reasons = Array.isArray(later) ? later.map(String) : a.reasons;
  return {
    outcome,
    rules: a.rules,
    reasons: outcome === "deny" && a.status === "rejected" && !later ? ["a team lead did not approve this"] : reasons,
  };
}

export class ToolRuntime {
  constructor(private readonly deps: ToolDeps) {}

  async execute(call: ToolCall, ctx: ToolContext): Promise<ToolExecution> {
    const started = performance.now();
    const base = { callId: call.id, tool: call.name, agent: ctx.agent, args: call.arguments };
    const finish = (
      e: Omit<ToolExecution, "callId" | "tool" | "agent" | "args" | "latencyMs" | "flagged"> & { flagged?: boolean },
    ): ToolExecution => ({
      ...base,
      flagged: e.flagged ?? false,
      ...e,
      latencyMs: Math.round((performance.now() - started) * 100) / 100,
    });

    if (!(call.name in TOOL_SCHEMAS)) {
      return finish({
        outcome: "not_allowed",
        result: { ok: false, error: "unknown_tool", message: `there is no tool named ${call.name}` },
      });
    }
    const name = call.name as ToolName;
    if (!ALLOWLISTS[ctx.agent].includes(name)) {
      return finish({
        outcome: "not_allowed",
        result: { ok: false, error: "not_allowed", message: `the ${ctx.agent} agent may not call ${name}` },
      });
    }
    const parsed = TOOL_SCHEMAS[name].safeParse(call.arguments ?? {});
    if (!parsed.success) {
      return finish({
        outcome: "invalid",
        result: {
          ok: false,
          error: "invalid_arguments",
          issues: parsed.error.issues.slice(0, 5).map((i) => `${i.path.join(".") || "arguments"}: ${i.message}`),
        },
      });
    }
    const args = parsed.data as Record<string, unknown>;
    if (ACCOUNT_TOOLS.has(name) && !ctx.state.customer.verified) {
      return finish({
        outcome: "verification_required",
        result: {
          ok: false,
          error: "verification_required",
          message: "verify the customer (email and billing postcode) before using this tool",
        },
      });
    }
    try {
      return finish(await this.run(name, args, ctx));
    } catch (err) {
      // An action that failed half way, or an unreachable store, is not an answer for the model: the turn
      // stops here and continues from its checkpoint, where the idempotency key settles what happened.
      if ((ACTION_TOOLS as readonly string[]).includes(name) || isStoreOutage(err)) throw err;
      return finish({
        outcome: "error",
        result: { ok: false, error: "tool_error", message: (err as Error).message.slice(0, 200) },
      });
    }
  }

  private async run(name: ToolName, args: Record<string, unknown>, ctx: ToolContext): Promise<ToolResult> {
    const { commerce } = this.deps;
    const state = ctx.state;
    const now = this.deps.clock.now().toISOString();
    const notFound = (orderId: string) => ({
      outcome: "not_found" as const,
      flagged: false,
      result: { ok: false, error: "not_found", message: `no order ${orderId} on this customer's account` },
    });
    const ownOrder = async (orderId: string) => {
      const o = await commerce.getOrder(orderId);
      return o && o.customerId === state.customer.customerId ? o : undefined;
    };

    switch (name) {
      case "verify_customer": {
        if (state.customer.verified)
          return {
            outcome: "ok",
            flagged: false,
            result: { ok: true, verified: true, customer_id: state.customer.customerId, name: state.customer.name },
          };
        if (state.verificationAttempts >= this.deps.policy.maxVerificationAttempts) {
          return {
            outcome: "denied",
            flagged: false,
            result: {
              ok: false,
              error: "verification_locked",
              message: "too many failed attempts; hand the conversation to a human",
            },
          };
        }
        // Wrong guesses for one email address also count across conversations. Every try takes a place
        // first, so parallel guesses cannot pass the limit; a right answer gives its place back.
        const guesses = `verify:${sha256(String(args.email).trim().toLowerCase())}`;
        const day = await this.deps.platform.rateLimit(
          guesses,
          this.deps.policy.maxVerificationFailuresPerDay,
          VERIFICATION_WINDOW_SECONDS,
        );
        if (!day.allowed) {
          await this.audit(ctx, "identity.locked", {
            failures_per_day: this.deps.policy.maxVerificationFailuresPerDay,
          });
          return {
            outcome: "denied",
            flagged: false,
            result: {
              ok: false,
              error: "verification_locked",
              message: "too many failed attempts for this account; hand the conversation to a human",
            },
          };
        }
        const c = await commerce.findCustomerByEmail(String(args.email));
        const norm = (s: string) => s.replace(/\s+/g, "").toUpperCase();
        if (c && norm(c.postcode) === norm(String(args.postcode))) {
          state.customer = { verified: true, customerId: c.id, name: c.name, email: c.email, tier: c.tier };
          await this.deps.platform.releaseRate(guesses, VERIFICATION_WINDOW_SECONDS);
          await this.audit(ctx, "identity.verified", { customer_id: c.id });
          return {
            outcome: "ok",
            flagged: false,
            result: { ok: true, verified: true, customer_id: c.id, name: c.name, tier: c.tier },
          };
        }
        state.verificationAttempts += 1;
        const left = Math.max(this.deps.policy.maxVerificationAttempts - state.verificationAttempts, 0);
        await this.audit(ctx, "identity.failed", { attempts: state.verificationAttempts });
        return {
          outcome: "denied",
          flagged: false,
          result: {
            ok: false,
            error: left === 0 ? "verification_locked" : "verification_failed",
            attempts_left: left,
            message: "the email and postcode do not match an account",
          },
        };
      }
      case "lookup_customer": {
        const c = await commerce.getCustomer(state.customer.customerId!);
        if (!c) return { outcome: "not_found", flagged: false, result: { ok: false, error: "not_found" } };
        if (args.email && String(args.email).toLowerCase() !== c.email.toLowerCase()) {
          return {
            outcome: "denied",
            flagged: false,
            policy: {
              outcome: "deny",
              rules: ["own_account_only"],
              reasons: ["only the verified customer's own account can be looked up"],
            },
            result: {
              ok: false,
              error: "policy_denied",
              message: "only the verified customer's own account can be looked up",
            },
          };
        }
        const orders = await commerce.listOrders(c.id);
        return {
          outcome: "ok",
          flagged: false,
          result: {
            ok: true,
            customer_id: c.id,
            name: c.name,
            tier: c.tier,
            store_credit_cents: c.storeCreditCents,
            orders: orders.slice(0, 8).map((o) => ({
              order_id: o.id,
              status: o.status,
              placed_at: o.placedAt.slice(0, 10),
              items: o.items.map((i) => i.name),
            })),
          },
        };
      }
      case "get_order": {
        const orderId = String(args.order_id);
        const o = await ownOrder(orderId);
        if (!o) return notFound(orderId);
        const [payment, shipment] = await Promise.all([commerce.getPayment(o.id), commerce.getShipment(o.id)]);
        const products = await productMap(
          commerce,
          o.items.map((i) => i.sku),
        );
        return {
          outcome: "ok",
          flagged: false,
          result: {
            ok: true,
            order_id: o.id,
            status: o.status,
            placed_at: o.placedAt,
            delivered_at: o.deliveredAt ?? null,
            total_cents: o.totalCents,
            items: o.items.map((i) => {
              const p = products.get(i.sku);
              const e = returnEligibility(o, p, now);
              return {
                sku: i.sku,
                name: i.name,
                qty: i.qty,
                unit_price_cents: i.unitPriceCents,
                current_price_cents: p?.priceCents ?? i.unitPriceCents,
                final_sale: p?.finalSale ?? false,
                warranty_months: p?.warrantyMonths ?? 0,
                return_eligible: e.eligible,
                return_window_ends: e.until ?? null,
                ...(e.reason ? { return_ineligible_reason: e.reason } : {}),
              };
            }),
            payment: payment
              ? {
                  method: payment.method,
                  card_last4: payment.cardLast4 ?? null,
                  amount_cents: payment.amountCents,
                  refunded_cents: payment.refundedCents,
                  refundable_cents: refundableCents(payment),
                  duplicate_charge_cents: payment.duplicateChargeCents,
                }
              : null,
            shipment_status: shipment?.status ?? null,
          },
        };
      }
      case "track_shipment": {
        const orderId = String(args.order_id);
        const o = await ownOrder(orderId);
        if (!o) return notFound(orderId);
        const s = await commerce.getShipment(o.id);
        if (!s)
          return {
            outcome: "ok",
            flagged: false,
            result: { ok: true, order_id: o.id, status: "not_shipped", order_status: o.status },
          };
        const events = s.events.slice(-5);
        return {
          outcome: "ok",
          flagged: events.some((e) => isSuspicious(e.description)),
          result: {
            ok: true,
            order_id: o.id,
            carrier: s.carrier,
            tracking_number: s.trackingNumber,
            status: s.status,
            estimated_delivery: s.estimatedDelivery ?? null,
            events: events.map((e) => ({ at: e.at, location: e.location, description: e.description })),
          },
        };
      }
      case "list_returns": {
        const orderId = args.order_id ? String(args.order_id) : undefined;
        if (orderId && !(await ownOrder(orderId))) return notFound(orderId);
        const returns = await commerce.listReturns({
          customerId: state.customer.customerId!,
          ...(orderId ? { orderId } : {}),
        });
        const orderIds = orderId ? [orderId] : [...new Set(returns.map((r) => r.orderId))];
        const refunds: Refund[] = [];
        const due = new Map<string, number>();
        for (const id of orderIds) {
          const facts = await commerce.loadFacts(state.customer.customerId, id);
          refunds.push(...facts.refunds);
          if (!facts.order) continue;
          const left = refundableCents(facts.payment);
          for (const r of receivedReturns({ ...facts, order: facts.order }))
            due.set(r.record.id, Math.min(r.valueCents, left));
        }
        return {
          outcome: "ok",
          flagged: false,
          result: {
            ok: true,
            returns: returns.map((r) => ({
              return_id: r.id,
              order_id: r.orderId,
              sku: r.sku,
              qty: r.qty,
              status: r.status,
              reason: r.reason,
              created_at: r.createdAt,
              ...(due.has(r.id) ? { refund_due_cents: due.get(r.id) } : {}),
            })),
            refunds: refunds.map((r) => ({
              order_id: r.orderId,
              amount_cents: r.amountCents,
              reason: r.reason,
              created_at: r.createdAt,
            })),
          },
        };
      }
      case "search_help_center": {
        const hits = await this.deps.help.search(String(args.query), Number(args.k ?? 4));
        return {
          outcome: "ok",
          flagged: hits.some((h) => isSuspicious(h.text)),
          result: {
            ok: true,
            query: args.query,
            results: hits.map((h) => ({
              article_id: h.articleId,
              chunk_id: h.chunkId,
              title: h.title,
              kind: h.kind,
              text: h.text,
              score: h.score,
              keyword_rank: h.keywordRank ?? null,
              vector_rank: h.vectorRank ?? null,
            })),
          },
        };
      }
      case "escalate_to_human": {
        const handoffRequested = {
          reason: String(args.reason),
          priority: (args.priority as "normal" | "high") ?? "normal",
        };
        return {
          outcome: "ok",
          flagged: false,
          handoffRequested,
          result: { ok: true, status: "queued_for_human", message: "a human agent will take over this conversation" },
        };
      }
      case "create_return":
      case "issue_refund":
      case "apply_store_credit":
        return this.action(name, args, ctx);
    }
  }

  private async action(tool: ActionTool, args: Record<string, unknown>, ctx: ToolContext): Promise<ToolResult> {
    const { store, clock, ids } = this.deps;
    const state = ctx.state;
    // The same call again (a resumed turn, a model repeating itself) finds the first one by its key. A
    // refused action stays refused for the rest of the turn; asked for again later, it is a new one.
    const base = idempotencyKey(ctx.conversationId, tool, args);
    let key = base;
    let prior = await store.findActionByKey(key);
    for (let n = 2; prior && isRefused(prior) && prior.turn !== ctx.turn; n++) {
      key = `${base}:${n}`;
      prior = await store.findActionByKey(key);
    }
    if (!prior && (prior = await this.recordedWithNote(tool, base, ctx))) key = prior.idempotencyKey;
    if (prior && isRefused(prior)) return this.refused(prior.id, priorDecision("deny", prior));
    if (prior?.status === "executed" && prior.result && prior.executedAt) {
      await countActions(store, ctx.conversationId, state);
      return {
        outcome: "ok",
        flagged: false,
        policy: priorDecision("allow", prior),
        actionId: prior.id,
        idempotencyKey: key,
        result: { ok: true, replayed: true, ...prior.result },
      };
    }
    if (prior?.status === "pending_approval" && prior.approvalId) {
      state.pendingApprovalId = prior.approvalId;
      return {
        outcome: "pending_approval",
        flagged: false,
        policy: priorDecision("require_approval", prior),
        actionId: prior.id,
        approvalId: prior.approvalId,
        idempotencyKey: key,
        result: {
          ok: true,
          status: "pending_approval",
          approval_id: prior.approvalId,
          replayed: true,
          message: "already waiting for a team lead's approval",
        },
      };
    }
    // Allowed and started, but interrupted before its result was recorded: carry on with the same key.
    if (prior && prior.status !== "pending_approval") return this.carryOut(prior, priorDecision("allow", prior), ctx);

    const orderId = typeof args.order_id === "string" ? args.order_id : undefined;
    const facts = await loadFacts(this.deps, state, orderId);
    const decision = evaluateAction(tool, args, facts, this.deps.policy);
    const now = clock.now().toISOString();
    const amount = amountOf(args);
    const record = (status: ActionRecord["status"], k: string, extra: Partial<ActionRecord> = {}): ActionRecord => ({
      id: ids.next("act"),
      conversationId: ctx.conversationId,
      turn: ctx.turn,
      agent: ctx.agent,
      tool,
      args,
      idempotencyKey: k,
      status,
      ...(amount !== undefined ? { amountCents: amount } : {}),
      rules: decision.rules,
      reasons: decision.reasons,
      createdAt: now,
      ...extra,
    });
    await this.audit(ctx, "policy.decision", {
      tool,
      args,
      outcome: decision.outcome,
      rules: decision.rules,
      reasons: decision.reasons,
    });

    if (decision.outcome === "deny") {
      const { action } = await store.recordAction(record("denied", `${key}:denied:${ctx.turn}:${ids.next("d")}`));
      return this.refused(action.id, decision);
    }

    if (decision.outcome === "require_approval") {
      const { action } = await store.recordAction(record("pending_approval", key));
      let approvalId = action.approvalId;
      if (!approvalId) {
        const approval = await store.createApproval({
          id: ids.next("apr"),
          conversationId: ctx.conversationId,
          actionId: action.id,
          tool,
          args,
          amountCents: amount ?? 0,
          reasons: decision.reasons,
          requestedBy: ctx.agent,
          status: "pending",
          createdAt: now,
        });
        if (!approval) {
          await store.updateAction(action.id, { status: "denied" });
          const reasons = ["another action in this conversation is already waiting for approval"];
          return this.refused(action.id, {
            outcome: "deny",
            rules: [...decision.rules, "one_pending_approval"],
            reasons,
          });
        }
        approvalId = approval.id;
        await store.updateAction(action.id, { result: { approval_id: approval.id } });
        await this.audit(ctx, "approval.requested", { approval_id: approval.id, tool, amount_cents: amount });
      }
      state.pendingApprovalId = approvalId;
      return {
        outcome: "pending_approval",
        flagged: false,
        policy: decision,
        actionId: action.id,
        approvalId,
        idempotencyKey: key,
        result: {
          ok: true,
          status: "pending_approval",
          approval_id: approvalId,
          reasons: decision.reasons,
          message: "a team lead must approve this action; it has not been executed yet",
        },
      };
    }

    const { action } = await store.recordAction(record("executing", key));
    return this.carryOut(action, decision, ctx);
  }

  /** The same action as the version before this one recorded it, unless it was refused in an earlier turn. */
  private async recordedWithNote(tool: ActionTool, key: string, ctx: ToolContext): Promise<ActionRecord | undefined> {
    const { conversationId } = ctx;
    return (await this.deps.store.listActions({ conversationId })).find(
      (a) =>
        a.args.note !== undefined &&
        a.idempotencyKey === keyWithNote(conversationId, a.tool, a.args) &&
        idempotencyKey(conversationId, tool, a.args) === key &&
        a.tool === tool &&
        !(isRefused(a) && a.turn !== ctx.turn),
    );
  }

  /** Pays (or creates the return), then records it. Any failure in between is repaired by calling it again. */
  private async carryOut(action: ActionRecord, decision: PolicyDecision, ctx: ToolContext): Promise<ToolResult> {
    const { store } = this.deps;
    let result: Record<string, unknown>;
    try {
      result = await performAction(this.deps, action.tool as ActionTool, action.args, action.idempotencyKey, ctx.state);
    } catch (err) {
      if (!(err instanceof ActionRefusedError)) throw err;
      // Another conversation was faster: what allowed this action a moment ago is gone.
      const denied: PolicyDecision = { outcome: "deny", rules: err.rules, reasons: err.reasons };
      await store.updateAction(action.id, { status: "denied", result: { reasons: err.reasons } });
      await this.audit(ctx, "policy.decision", { tool: action.tool, args: action.args, ...denied });
      return this.refused(action.id, denied);
    }
    await completeAction(this.deps, action, result, `agent:${ctx.agent}`);
    await countActions(store, ctx.conversationId, ctx.state);
    return {
      outcome: "ok",
      flagged: false,
      policy: decision,
      actionId: action.id,
      idempotencyKey: action.idempotencyKey,
      result: { ok: true, ...result },
    };
  }

  private refused(actionId: string, policy: PolicyDecision): ToolResult {
    return {
      outcome: "denied",
      flagged: false,
      policy,
      actionId,
      result: {
        ok: false,
        error: "policy_denied",
        reasons: policy.reasons,
        message: "the policy checker refused this action; explain the reason to the customer",
      },
    };
  }

  private async audit(ctx: ToolContext, event: string, data: Record<string, unknown>): Promise<void> {
    await this.deps.store.appendAudit(
      { conversationId: ctx.conversationId, actor: `agent:${ctx.agent}`, event, data },
      this.deps.clock.now().toISOString(),
    );
  }
}
