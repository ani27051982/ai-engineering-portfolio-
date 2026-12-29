// Issue agent service that calls the provider, applies the guardrails, caches
// decisions and runs reviews.
//
// Author: Animesh Kumar Dubey

import { randomUUID } from "node:crypto";
import type { Context, Tracer } from "@opentelemetry/api";
import type { AgentPolicy } from "../config.js";
import { TOPICS, type IssueContext, type ResolveIssue, type ReviewResolved } from "../contracts.js";
import type { Cache } from "../cache.js";
import type { Clock } from "../db.js";
import type { Handler } from "../messaging/consumer.js";
import { writeOutbox } from "../messaging/outbox.js";
import type { ModelCallRecord, ReviewRecord, Store } from "../store/types.js";
import { toStorableText } from "../text.js";
import { SpanKind, inSpan, injectTraceparent } from "../tracing.js";
import {
  ACTIONS_BY_CATEGORY,
  CATEGORIES_BY_TRIGGER,
  anythingToShip,
  applyGuardrails,
  offeredSubstitutes,
  type Action,
  type Category,
  type GuardedDecision,
} from "./policy.js";
import { SYSTEM_PROMPT, buildUserPrompt, type LlmProvider } from "./providers.js";

export interface Review {
  id: string;
  issueId: string;
  orderId: string;
  trigger: string;
  category: string | null;
  proposedAction: string | null;
  reasons: string[];
  allowedActions: Action[];
  status: "open" | "resolved";
  resolutionAction: string | null;
  reviewer: string | null;
  note: string | null;
  createdAt: number;
  resolvedAt: number | null;
}

export type ResolveResult =
  | { ok: true; review: Review }
  | { ok: false; status: 400 | 404 | 409; error: string };

/**
 * The order issue agent service. It owns the model call table (raw model output cached by issue
 * id), the decision table (the guarded decision per issue) and the review table (the human review
 * queue). The model is called at most once per issue: a redelivered or repeated ResolveIssue reuses
 * the stored decision (from Redis when configured, else the database), and a crash after the call
 * but before the decision commit reuses the stored output.
 */
export class IssueAgent {
  /** Number of provider calls made by this process; tests use it to prove caching. */
  calls = 0;

  constructor(
    private readonly store: Store,
    private readonly clock: Clock,
    private readonly tracer: Tracer,
    readonly provider: LlmProvider,
    readonly policy: AgentPolicy,
    private readonly cache: Cache,
  ) {}

  /** Redis first (decisions never change, so no invalidation), then the database, which refills Redis. */
  private async storedDecision(issueId: string): Promise<{ decision: GuardedDecision; source: "redis" | "database" } | null> {
    const cached = await this.cache.decision<GuardedDecision>(issueId);
    if (cached) return { decision: cached, source: "redis" };
    const stored = await this.store.agent.decision<GuardedDecision>(issueId);
    if (!stored) return null;
    await this.cache.putDecision(issueId, stored);
    return { decision: stored, source: "database" };
  }

  private async callModel(context: IssueContext, parent: Context): Promise<ModelCallRecord> {
    return inSpan(
      this.tracer,
      "llm.call",
      parent,
      SpanKind.CLIENT,
      { "gen_ai.system": this.provider.name, "gen_ai.request.model": this.provider.model },
      async (_ctx, span) => {
        const started = this.clock.now();
        const wallStart = performance.now();
        this.calls++;
        let record: ModelCallRecord;
        try {
          record = { raw: toStorableText(await this.provider.complete(SYSTEM_PROMPT, buildUserPrompt(context), context)), error: null };
        } catch (err) {
          record = { raw: null, error: toStorableText((err as Error).message) };
          span.setAttribute("error.type", (err as Error).name);
        }
        await this.store.agent.insertCall(context.issueId, this.provider.name, record, Math.round(performance.now() - wallStart), started);
        return record;
      },
    );
  }

  readonly handler: Handler = async (delivery, hc) => {
    const command = delivery.payload as ResolveIssue;
    await inSpan(
      this.tracer,
      "agent.decide",
      hc.ctx,
      SpanKind.INTERNAL,
      { "issue.id": command.issueId, "issue.trigger": command.context.trigger, "order.id": command.orderId },
      async (ctx, span) => {
        const existing = await this.storedDecision(command.issueId);
        if (existing) {
          span.setAttributes({ "agent.cache": "decision", "agent.cache.source": existing.source });
          await hc.transact(({ emit }) => emit({ topic: TOPICS.saga, type: "IssueDecided", payload: existing.decision }));
          return;
        }
        let call = await this.store.agent.call(command.issueId);
        span.setAttribute("agent.cache", call ? "model_output" : "miss");
        if (!call) call = await this.callModel(command.context, ctx);

        const decision = applyGuardrails(command.context, call.raw, call.error, this.policy, this.provider.name);
        span.setAttributes({
          "agent.action": decision.action,
          "agent.outcome": decision.outcome,
          "agent.reasons": decision.reasons.join(","),
        });
        await hc.transact(async ({ repos, emit }) => {
          await repos.agent.insertDecision(command.issueId, command.orderId, decision, this.clock.now());
          if (decision.reviewRequired) await this.openReview(repos.agent, command.context, decision);
          await emit({ topic: TOPICS.saga, type: "IssueDecided", payload: decision });
        });
        // Written after the commit, so Redis never holds a decision the database does not.
        await this.cache.putDecision(command.issueId, decision);
      },
    );
  };

  private async openReview(agent: Store["agent"], context: IssueContext, decision: GuardedDecision): Promise<void> {
    await agent.insertReview({
      id: `rev-${randomUUID().slice(0, 8)}`,
      issueId: decision.issueId,
      orderId: decision.orderId,
      trigger: decision.trigger,
      category: decision.category,
      proposedAction: decision.proposed?.action ?? null,
      reasons: decision.reasons.length ? decision.reasons : ["agent_escalated"],
      context,
      createdAt: this.clock.now(),
    });
  }

  /**
   * Actions a reviewer may pick: the category's allowlist (or every category of the trigger) minus
   * escalation, and minus ship_partial when nothing is available to ship.
   */
  static humanActions(context: IssueContext, category: string | null): Action[] {
    const { trigger } = context;
    const categories: readonly Category[] =
      category && (CATEGORIES_BY_TRIGGER[trigger] as readonly string[]).includes(category)
        ? [category as Category]
        : CATEGORIES_BY_TRIGGER[trigger];
    const actions = new Set(categories.flatMap((c) => ACTIONS_BY_CATEGORY[c]));
    actions.delete("escalate_to_human");
    if (!anythingToShip(context)) actions.delete("ship_partial");
    return [...actions];
  }

  private toReview(r: ReviewRecord): Review {
    return {
      id: r.id,
      issueId: r.issueId,
      orderId: r.orderId,
      trigger: r.trigger,
      category: r.category,
      proposedAction: r.proposedAction,
      reasons: r.reasons,
      allowedActions: IssueAgent.humanActions(r.context, r.category),
      status: r.status,
      resolutionAction: r.resolutionAction,
      reviewer: r.reviewer,
      note: r.note,
      createdAt: r.createdAt,
      resolvedAt: r.resolvedAt,
    };
  }

  async listReviews(status?: "open" | "resolved", limit = 200): Promise<Review[]> {
    return (await this.store.agent.reviews({ status, limit })).map((r) => this.toReview(r));
  }

  /** Records a reviewer's decision and sends it to the saga through the outbox, in one transaction. */
  resolveReview(
    id: string,
    input: { action: string; reviewer: string; reviewerId?: string; note?: string; substituteSku?: string },
    parent: Context,
  ): Promise<ResolveResult> {
    return this.store.transaction(async (tx) => {
      // Locked (Postgres) so two reviewers resolving at once cannot both succeed.
      const row = await tx.agent.review(id, { forUpdate: true });
      if (!row) return { ok: false, status: 404, error: "review not found" } as const;
      const review = this.toReview(row);
      if (review.status !== "open") return { ok: false, status: 409, error: "review already resolved" } as const;
      if (!(review.allowedActions as string[]).includes(input.action)) {
        return { ok: false, status: 400, error: `action must be one of: ${review.allowedActions.join(", ")}` } as const;
      }
      if (input.action === "substitute_item" && !offeredSubstitutes(row.context).some((o) => o.sku === input.substituteSku)) {
        return { ok: false, status: 400, error: "substitute_item needs a substituteSku from the offered substitutes" } as const;
      }
      await tx.agent.resolveReview(id, { action: input.action, reviewer: input.reviewer, reviewerId: input.reviewerId, note: input.note ?? null }, this.clock.now());
      const payload: ReviewResolved = {
        issueId: review.issueId,
        orderId: review.orderId,
        reviewId: id,
        action: input.action,
        substituteSku: input.substituteSku,
        reviewer: input.reviewer,
        note: input.note,
      };
      await writeOutbox(tx, this.clock, {
        topic: TOPICS.saga,
        type: "ReviewResolved",
        payload,
        headers: { orderId: review.orderId, traceparent: injectTraceparent(parent) },
      });
      const updated = await tx.agent.review(id);
      return { ok: true, review: this.toReview(updated!) } as const;
    });
  }
}
