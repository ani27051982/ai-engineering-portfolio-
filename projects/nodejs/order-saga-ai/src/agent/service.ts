import { randomUUID } from "node:crypto";
import type { Context, Tracer } from "@opentelemetry/api";
import type { AgentPolicy } from "../config.js";
import { TOPICS, type IssueContext, type ResolveIssue, type ReviewResolved } from "../contracts.js";
import { json, transaction, type Clock, type Db } from "../db.js";
import type { Handler } from "../messaging/consumer.js";
import { writeOutbox } from "../messaging/outbox.js";
import { SpanKind, inSpan, injectTraceparent } from "../tracing.js";
import {
  ACTIONS_BY_CATEGORY,
  CATEGORIES_BY_TRIGGER,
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

interface CallRecord {
  raw: string | null;
  error: string | null;
}

/**
 * The order issue agent service. It owns agent_calls (raw model output cached by issue id),
 * agent_decisions (the guarded decision per issue) and agent_reviews (the human review queue).
 * The model is called at most once per issue: a redelivered or repeated ResolveIssue reuses the
 * stored decision, and a crash after the call but before the decision commit reuses the stored output.
 */
export class IssueAgent {
  /** Number of provider calls made by this process; tests use it to prove caching. */
  calls = 0;

  constructor(
    private readonly db: Db,
    private readonly clock: Clock,
    private readonly tracer: Tracer,
    readonly provider: LlmProvider,
    readonly policy: AgentPolicy,
  ) {}

  private storedDecision(issueId: string): GuardedDecision | null {
    const row = this.db.prepare(`SELECT decision FROM agent_decisions WHERE issue_id = ?`).get(issueId);
    return row ? json<GuardedDecision>(row.decision) : null;
  }

  private storedCall(issueId: string): CallRecord | null {
    const row = this.db.prepare(`SELECT raw_output, error FROM agent_calls WHERE issue_id = ?`).get(issueId);
    if (!row) return null;
    return { raw: row.raw_output == null ? null : String(row.raw_output), error: row.error == null ? null : String(row.error) };
  }

  private async callModel(context: IssueContext, parent: Context): Promise<CallRecord> {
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
        let record: CallRecord;
        try {
          record = { raw: await this.provider.complete(SYSTEM_PROMPT, buildUserPrompt(context), context), error: null };
        } catch (err) {
          record = { raw: null, error: (err as Error).message };
          span.setAttribute("error.type", (err as Error).name);
        }
        this.db
          .prepare(
            `INSERT INTO agent_calls (issue_id, provider, raw_output, error, latency_ms, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
          )
          .run(context.issueId, this.provider.name, record.raw, record.error, Math.round(performance.now() - wallStart), started);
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
        const existing = this.storedDecision(command.issueId);
        if (existing) {
          span.setAttribute("agent.cache", "decision");
          hc.transact((tx) => tx.emit({ topic: TOPICS.saga, type: "IssueDecided", payload: existing }));
          return;
        }
        let call = this.storedCall(command.issueId);
        span.setAttribute("agent.cache", call ? "model_output" : "miss");
        if (!call) call = await this.callModel(command.context, ctx);

        const decision = applyGuardrails(command.context, call.raw, call.error, this.policy, this.provider.name);
        span.setAttributes({
          "agent.action": decision.action,
          "agent.outcome": decision.outcome,
          "agent.reasons": decision.reasons.join(","),
        });
        hc.transact((tx) => {
          this.db
            .prepare(`INSERT INTO agent_decisions (issue_id, order_id, decision, created_at) VALUES (?, ?, ?, ?)`)
            .run(command.issueId, command.orderId, JSON.stringify(decision), this.clock.now());
          if (decision.reviewRequired) this.openReview(command.context, decision);
          tx.emit({ topic: TOPICS.saga, type: "IssueDecided", payload: decision });
        });
      },
    );
  };

  private openReview(context: IssueContext, decision: GuardedDecision): void {
    this.db
      .prepare(
        `INSERT INTO agent_reviews (id, issue_id, order_id, trigger, category, proposed_action, reasons, context, status, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'open', ?)`,
      )
      .run(
        `rev-${randomUUID().slice(0, 8)}`,
        decision.issueId,
        decision.orderId,
        decision.trigger,
        decision.category,
        decision.proposed?.action ?? null,
        JSON.stringify(decision.reasons.length ? decision.reasons : ["agent_escalated"]),
        JSON.stringify(context),
        this.clock.now(),
      );
  }

  /** Actions a reviewer may pick: the category's allowlist (or every category of the trigger) minus escalation. */
  static humanActions(trigger: IssueContext["trigger"], category: string | null): Action[] {
    const categories: readonly Category[] =
      category && (CATEGORIES_BY_TRIGGER[trigger] as readonly string[]).includes(category)
        ? [category as Category]
        : CATEGORIES_BY_TRIGGER[trigger];
    const actions = new Set(categories.flatMap((c) => ACTIONS_BY_CATEGORY[c]));
    actions.delete("escalate_to_human");
    return [...actions];
  }

  private toReview(row: Record<string, unknown>): Review {
    const trigger = String(row.trigger) as IssueContext["trigger"];
    const category = row.category == null ? null : String(row.category);
    return {
      id: String(row.id),
      issueId: String(row.issue_id),
      orderId: String(row.order_id),
      trigger,
      category,
      proposedAction: row.proposed_action == null ? null : String(row.proposed_action),
      reasons: json<string[]>(row.reasons),
      allowedActions: IssueAgent.humanActions(trigger, category),
      status: String(row.status) as Review["status"],
      resolutionAction: row.resolution_action == null ? null : String(row.resolution_action),
      reviewer: row.reviewer == null ? null : String(row.reviewer),
      note: row.note == null ? null : String(row.note),
      createdAt: Number(row.created_at),
      resolvedAt: row.resolved_at == null ? null : Number(row.resolved_at),
    };
  }

  listReviews(status?: "open" | "resolved"): Review[] {
    const rows = status
      ? this.db.prepare(`SELECT * FROM agent_reviews WHERE status = ? ORDER BY created_at, id`).all(status)
      : this.db.prepare(`SELECT * FROM agent_reviews ORDER BY created_at, id`).all();
    return rows.map((r) => this.toReview(r));
  }

  /** Records a reviewer's decision and sends it to the saga through the outbox, in one transaction. */
  resolveReview(
    id: string,
    input: { action: string; reviewer: string; note?: string; substituteSku?: string },
    parent: Context,
  ): ResolveResult {
    return transaction(this.db, () => {
      const row = this.db.prepare(`SELECT * FROM agent_reviews WHERE id = ?`).get(id);
      if (!row) return { ok: false, status: 404, error: "review not found" } as const;
      const review = this.toReview(row);
      if (review.status !== "open") return { ok: false, status: 409, error: "review already resolved" } as const;
      if (!(review.allowedActions as string[]).includes(input.action)) {
        return { ok: false, status: 400, error: `action must be one of: ${review.allowedActions.join(", ")}` } as const;
      }
      if (input.action === "substitute_item") {
        const context = json<IssueContext>(row.context);
        if (!offeredSubstitutes(context).some((o) => o.sku === input.substituteSku)) {
          return { ok: false, status: 400, error: "substitute_item needs a substituteSku from the offered substitutes" } as const;
        }
      }
      this.db
        .prepare(
          `UPDATE agent_reviews SET status = 'resolved', resolution_action = ?, reviewer = ?, note = ?, resolved_at = ? WHERE id = ?`,
        )
        .run(input.action, input.reviewer, input.note ?? null, this.clock.now(), id);
      const payload: ReviewResolved = {
        issueId: review.issueId,
        orderId: review.orderId,
        reviewId: id,
        action: input.action,
        substituteSku: input.substituteSku,
        reviewer: input.reviewer,
        note: input.note,
      };
      writeOutbox(this.db, this.clock, {
        topic: TOPICS.saga,
        type: "ReviewResolved",
        payload,
        headers: { orderId: review.orderId, traceparent: injectTraceparent(parent) },
      });
      const updated = this.db.prepare(`SELECT * FROM agent_reviews WHERE id = ?`).get(id);
      return { ok: true, review: this.toReview(updated!) } as const;
    });
  }
}
