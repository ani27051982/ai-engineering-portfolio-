// Author: Animesh Kumar Dubey

/**
 * Runs one tool call for one agent: allowlist, argument validation, identity gate, ownership,
 * policy checker, idempotent execution, audit. Returns what the model is shown and what the trace
 * records. Nothing here trusts the model: every fact comes from the commerce backend.
 */
import type { PolicySettings } from "../config.js";
import type { CommerceStore, Product } from "../commerce/types.js";
import type { HelpCenter } from "../helpcenter/search.js";
import type { SupportStore, ActionRecord } from "../store/types.js";
import type { ConversationState } from "../agents/state.js";
import type { SpecialistName } from "../agents/schemas.js";
import type { ToolCall } from "../llm/types.js";
import type { Clock } from "../util/clock.js";
import type { IdGenerator } from "../util/ids.js";
import { canonicalJson, sha256 } from "../util/hash.js";
import {
  checkCreateReturn,
  checkRefund,
  checkStoreCredit,
  refundableCents,
  returnEligibility,
  type ActionTool,
  type PolicyDecision,
  type PolicyFacts,
} from "../policy/checker.js";
import { isSuspicious } from "../policy/injection.js";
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

export interface ToolDeps {
  commerce: CommerceStore;
  help: HelpCenter;
  store: SupportStore;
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

/** Same action, same arguments, same conversation: same key, so a retry or a resumed turn never repeats it. */
export function idempotencyKey(conversationId: string, tool: string, args: unknown): string {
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

export async function loadFacts(deps: ToolDeps, state: ConversationState, orderId?: string): Promise<PolicyFacts> {
  const customer = state.customer.customerId ? await deps.commerce.getCustomer(state.customer.customerId) : undefined;
  const order = orderId ? await deps.commerce.getOrder(orderId) : undefined;
  const [payment, shipment, returns, refunds] = order
    ? await Promise.all([
        deps.commerce.getPayment(order.id),
        deps.commerce.getShipment(order.id),
        deps.commerce.listReturns({ orderId: order.id }),
        deps.commerce.listRefunds(order.id),
      ])
    : [undefined, undefined, [], []];
  return {
    now: deps.clock.now().toISOString(),
    verified: state.customer.verified,
    ...(customer ? { customer } : {}),
    ...(order ? { order } : {}),
    ...(payment ? { payment } : {}),
    ...(shipment ? { shipment } : {}),
    returns,
    refunds,
    products: await productMap(deps.commerce, order?.items.map((i) => i.sku) ?? []),
    actionsExecuted: state.actionsExecuted,
    goodwillCentsGiven: state.goodwillCentsGiven,
  };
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

/** Runs an allowed action against the commerce backend with its idempotency key. Used by agents and by approvals. */
export async function performAction(
  deps: ToolDeps,
  tool: ActionTool,
  args: Record<string, unknown>,
  key: string,
  customerId: string,
  approvedBy?: string,
): Promise<{ result: Record<string, unknown>; replayed: boolean }> {
  const at = deps.clock.now().toISOString();
  switch (tool) {
    case "create_return": {
      const r = await deps.commerce.createReturn(
        {
          orderId: String(args.order_id),
          customerId,
          sku: String(args.sku),
          qty: Number(args.qty ?? 1),
          reason: args.reason as never,
        },
        key,
        at,
      );
      return {
        result: {
          return_id: r.value.id,
          status: r.value.status,
          label_url: r.value.labelUrl,
          order_id: r.value.orderId,
          sku: r.value.sku,
        },
        replayed: r.replayed,
      };
    }
    case "issue_refund": {
      const r = await deps.commerce.issueRefund(
        {
          orderId: String(args.order_id),
          amountCents: Number(args.amount_cents),
          reason: args.reason as never,
          idempotencyKey: key,
          ...(approvedBy ? { approvedBy } : {}),
        },
        at,
      );
      return {
        result: {
          refund_id: r.value.id,
          order_id: r.value.orderId,
          amount_cents: r.value.amountCents,
          reason: r.value.reason,
          idempotency_key: key,
        },
        replayed: r.replayed,
      };
    }
    case "apply_store_credit": {
      const r = await deps.commerce.applyStoreCredit(
        {
          customerId,
          amountCents: Number(args.amount_cents),
          reason: args.reason as never,
          idempotencyKey: key,
          ...(approvedBy ? { approvedBy } : {}),
        },
        at,
      );
      return {
        result: {
          credit_id: r.value.id,
          amount_cents: r.value.amountCents,
          reason: r.value.reason,
          idempotency_key: key,
        },
        replayed: r.replayed,
      };
    }
  }
}

function amountOf(args: Record<string, unknown>): number | undefined {
  return typeof args.amount_cents === "number" ? args.amount_cents : undefined;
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
      return finish({
        outcome: "error",
        result: { ok: false, error: "tool_error", message: (err as Error).message.slice(0, 200) },
      });
    }
  }

  private async run(
    name: ToolName,
    args: Record<string, unknown>,
    ctx: ToolContext,
  ): Promise<Omit<ToolExecution, "callId" | "tool" | "agent" | "args" | "latencyMs">> {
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
        const c = await commerce.findCustomerByEmail(String(args.email));
        const norm = (s: string) => s.replace(/\s+/g, "").toUpperCase();
        if (c && norm(c.postcode) === norm(String(args.postcode))) {
          state.customer = { verified: true, customerId: c.id, name: c.name, email: c.email, tier: c.tier };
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
        const refunds = (await Promise.all(orderIds.map((id) => commerce.listRefunds(id)))).flat();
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

  private async action(
    tool: ActionTool,
    args: Record<string, unknown>,
    ctx: ToolContext,
  ): Promise<Omit<ToolExecution, "callId" | "tool" | "agent" | "args" | "latencyMs">> {
    const { store, clock, ids } = this.deps;
    const state = ctx.state;
    const key = idempotencyKey(ctx.conversationId, tool, args);
    // The same call again (a resumed turn, a model repeating itself): report what already happened
    // instead of evaluating it against facts that the first execution changed.
    const prior = await store.findActionByKey(key);
    if (prior?.status === "executed" && prior.result && prior.executedAt) {
      return {
        outcome: "ok",
        flagged: false,
        policy: { outcome: "allow", rules: prior.rules, reasons: prior.reasons },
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
        policy: { outcome: "require_approval", rules: prior.rules, reasons: prior.reasons },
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
      return {
        outcome: "denied",
        flagged: false,
        policy: decision,
        actionId: action.id,
        result: {
          ok: false,
          error: "policy_denied",
          reasons: decision.reasons,
          message: "the policy checker refused this action; explain the reason to the customer",
        },
      };
    }

    if (decision.outcome === "require_approval") {
      const { action, replayed } = await store.recordAction(record("pending_approval", key));
      let approvalId = action.approvalId;
      if (!replayed || !approvalId) {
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
          return {
            outcome: "denied",
            flagged: false,
            policy: {
              outcome: "deny",
              rules: [...decision.rules, "one_pending_approval"],
              reasons: ["another action in this conversation is already waiting for approval"],
            },
            actionId: action.id,
            result: {
              ok: false,
              error: "policy_denied",
              reasons: ["another action in this conversation is already waiting for approval"],
            },
          };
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
        ...(approvalId ? { approvalId } : {}),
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

    const { action, replayed } = await store.recordAction(record("executed", key));
    if (replayed && action.status === "executed" && action.result && action.executedAt) {
      return {
        outcome: "ok",
        flagged: false,
        policy: decision,
        actionId: action.id,
        idempotencyKey: key,
        result: { ok: true, replayed: true, ...action.result },
      };
    }
    if (replayed && action.status !== "executed") {
      return {
        outcome: action.status === "pending_approval" ? "pending_approval" : "denied",
        flagged: false,
        policy: decision,
        actionId: action.id,
        result: {
          ok: false,
          error: `already_${action.status}`,
          message: `this exact action is already ${action.status.replace("_", " ")}`,
        },
      };
    }
    const { result } = await performAction(this.deps, tool, args, key, state.customer.customerId!);
    await store.updateAction(action.id, { result, executedAt: clock.now().toISOString() });
    state.actionsExecuted += 1;
    if (args.reason === "goodwill") state.goodwillCentsGiven += amount ?? 0;
    await this.audit(ctx, "action.executed", { tool, action_id: action.id, idempotency_key: key, ...result });
    return {
      outcome: "ok",
      flagged: false,
      policy: decision,
      actionId: action.id,
      idempotencyKey: key,
      result: { ok: true, ...result },
    };
  }

  private async audit(ctx: ToolContext, event: string, data: Record<string, unknown>): Promise<void> {
    await this.deps.store.appendAudit(
      { conversationId: ctx.conversationId, actor: `agent:${ctx.agent}`, event, data },
      this.deps.clock.now().toISOString(),
    );
  }
}
