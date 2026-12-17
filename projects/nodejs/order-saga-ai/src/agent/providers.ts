// Agent providers: system prompt, rule-based stand-in, OpenAI and Anthropic
// clients and a factory.
//
// Author: Animesh Kumar Dubey

import type { Settings } from "../config.js";
import type { IssueContext } from "../contracts.js";
import { ACTIONS_BY_CATEGORY, CATEGORIES_BY_TRIGGER, offeredSubstitutes } from "./policy.js";

/** A source of raw agent output. The output is untrusted text until applyGuardrails has checked it. */
export interface LlmProvider {
  readonly name: string;
  readonly model: string;
  complete(system: string, user: string, ctx: IssueContext): Promise<string>;
}

export type FetchLike = (input: string, init: RequestInit) => Promise<Response>;

export const SYSTEM_PROMPT = `You are the order issue agent of Larkspur Trail Supply, an online outdoor gear shop.
An order workflow stopped on an issue. Classify it and choose one action from the allowed list.
Return only a JSON object with these keys:
  "category": one of the allowed categories,
  "action": one of the actions allowed for that category,
  "rationale": one or two sentences explaining the choice,
  "confidence": a number from 0 to 1,
  "customer_message": a short, polite draft message to the customer (it is reviewed before sending),
  "substitute_sku": only when action is substitute_item, a SKU from the offered substitutes.
Rules: never promise anything the action does not do. If unsure, choose escalate_to_human.
Refunds above the refund limit and substitutions above the substitution limit are rejected by the system.`;

/** User message: the issue context plus the allowlists for this trigger, as JSON. */
export function buildUserPrompt(ctx: IssueContext): string {
  const categories = CATEGORIES_BY_TRIGGER[ctx.trigger];
  return JSON.stringify(
    {
      issue: { id: ctx.issueId, trigger: ctx.trigger, failure: ctx.failure },
      order: ctx.order,
      saga: {
        completed_steps: ctx.completedSteps,
        payment_authorized: ctx.paymentAuthorized,
        payment_retries: ctx.paymentRetries,
      },
      allowed: Object.fromEntries(categories.map((c) => [c, ACTIONS_BY_CATEGORY[c]])),
      offered_substitutes: offeredSubstitutes(ctx),
    },
    null,
    2,
  );
}

function out(category: string, action: string, confidence: number, rationale: string, message: string, extra: object = {}): string {
  return JSON.stringify({ category, action, rationale, confidence, customer_message: message, ...extra });
}

/**
 * Deterministic rule-based classifier. It is a stand-in for an LLM, not a model: it lets the
 * project, tests and CI run offline with reproducible decisions. Its output goes through the
 * same parsing and guardrails as a real model's.
 */
export class RuleBasedStandIn implements LlmProvider {
  readonly name = "stub";
  readonly model = "rule-based stand-in (not a model)";

  async complete(_system: string, _user: string, ctx: IssueContext): Promise<string> {
    const id = ctx.orderId;
    switch (ctx.trigger) {
      case "payment_declined": {
        const code = ctx.failure.declineCode ?? "unknown";
        if (code === "processor_unavailable" || code === "issuer_timeout") {
          return ctx.paymentRetries === 0
            ? out("payment_declined", "retry_payment", 0.86, `Decline code ${code} is transient; one retry is reasonable.`,
                `We are confirming the payment for order ${id}. No action is needed from you.`)
            : out("payment_declined", "cancel_and_refund", 0.8, `Decline code ${code} repeated after a retry; cancel rather than hold stock.`,
                `We could not process the payment for order ${id}, so we have cancelled it. You have not been charged.`);
        }
        if (code === "insufficient_funds" || code === "card_expired") {
          return out("payment_declined", "request_customer_info", 0.82, `Decline code ${code} needs a different payment method from the customer.`,
            `Your payment for order ${id} was declined. Please add another payment method so we can ship your order.`);
        }
        if (code === "suspected_fraud") {
          return out("payment_declined", "escalate_to_human", 0.9, "Possible fraud must be reviewed by a person.",
            `We are reviewing order ${id} and will contact you shortly.`);
        }
        return out("payment_declined", "escalate_to_human", 0.5, `Unrecognised decline code ${code}.`, `We are reviewing order ${id}.`);
      }
      case "stock_shortage": {
        const shortages = ctx.failure.shortages ?? [];
        const only = shortages.length === 1 ? shortages[0] : undefined;
        const sub = only?.substitutes.find((s) => s.available >= only.requested);
        if (only && sub) {
          return out("stock_shortage", "substitute_item", 0.8,
            `${only.sku} is out of stock and ${sub.sku} is an approved substitute with enough stock.`,
            `${only.sku} is out of stock, so we are sending ${sub.sku} instead at the original price.`,
            { substitute_sku: sub.sku });
        }
        if (shortages.some((s) => s.available > 0)) {
          return out("stock_shortage", "ship_partial", 0.78, "Part of the order is available; ship it and refund the rest.",
            `Part of order ${id} is out of stock. We are shipping what we have and will not charge you for the missing items.`);
        }
        return out("stock_shortage", "cancel_and_refund", 0.75, "Nothing short is available and no substitute fits.",
          `Sorry, the items in order ${id} are out of stock, so we have cancelled it.`);
      }
      case "address_invalid":
        return out("address_invalid", "request_customer_info", 0.84,
          `The shipping address failed validation: ${(ctx.failure.addressProblems ?? []).join("; ")}.`,
          `We could not validate the shipping address for order ${id}. Please confirm your full address.`);
      case "customer_note": {
        const note = (ctx.order.note ?? "").toLowerCase();
        if (/\bcancel\b/.test(note)) {
          const conditional = /\b(if|unless|in case)\b/.test(note);
          return out("cancellation_request", "cancel_and_refund", conditional ? 0.55 : 0.85,
            conditional ? "The note asks for a conditional cancellation." : "The customer asks to cancel.",
            `We have cancelled order ${id} as you asked.`);
        }
        if (/\b(instead|swap|exchange|change|size)\b/.test(note)) {
          return out("change_request", "request_customer_info", 0.5, "The note asks to change an item; the exact change is unclear.",
            `Thanks for your note on order ${id}. Could you confirm exactly which item you want instead?`);
        }
        if (/\b(leave|door|porch|ring|reception|gate|neighbou?r)\b/.test(note)) {
          return out("delivery_instruction", "proceed", 0.9, "The note is a delivery instruction for the carrier.",
            `Thanks, we passed your delivery instruction for order ${id} to the carrier.`);
        }
        return out("question", "request_customer_info", 0.6, "The note asks something the agent cannot answer with confidence.",
          `Thanks for your note on order ${id}. We will get back to you.`);
      }
    }
  }
}

export class LlmHttpError extends Error {}

/** OpenAI Chat Completions over plain HTTP. */
export class OpenAiProvider implements LlmProvider {
  readonly name = "openai";
  constructor(
    private readonly apiKey: string,
    readonly model: string,
    private readonly baseUrl: string,
    private readonly timeoutMs: number,
    private readonly fetchImpl: FetchLike = fetch,
  ) {}

  async complete(system: string, user: string): Promise<string> {
    const res = await this.fetchImpl(`${this.baseUrl}/chat/completions`, {
      method: "POST",
      headers: { authorization: `Bearer ${this.apiKey}`, "content-type": "application/json" },
      body: JSON.stringify({
        model: this.model,
        temperature: 0,
        response_format: { type: "json_object" },
        messages: [
          { role: "system", content: system },
          { role: "user", content: user },
        ],
      }),
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (!res.ok) throw new LlmHttpError(`openai returned HTTP ${res.status}`);
    const body = (await res.json()) as { choices?: { message?: { content?: string | null } }[] };
    const content = body.choices?.[0]?.message?.content;
    if (typeof content !== "string") throw new LlmHttpError("openai response had no message content");
    return content;
  }
}

/** Anthropic Messages API over plain HTTP. */
export class AnthropicProvider implements LlmProvider {
  readonly name = "anthropic";
  constructor(
    private readonly apiKey: string,
    readonly model: string,
    private readonly timeoutMs: number,
    private readonly fetchImpl: FetchLike = fetch,
  ) {}

  async complete(system: string, user: string): Promise<string> {
    const res = await this.fetchImpl("https://api.anthropic.com/v1/messages", {
      method: "POST",
      headers: {
        "x-api-key": this.apiKey,
        "anthropic-version": "2026-10-21",
        "content-type": "application/json",
      },
      body: JSON.stringify({
        model: this.model,
        max_tokens: 4096,
        system,
        messages: [{ role: "user", content: user }],
      }),
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (!res.ok) throw new LlmHttpError(`anthropic returned HTTP ${res.status}`);
    const body = (await res.json()) as { stop_reason?: string; content?: { type: string; text?: string }[] };
    if (body.stop_reason === "refusal") throw new LlmHttpError("anthropic declined the request");
    const text = (body.content ?? [])
      .filter((b) => b.type === "text" && typeof b.text === "string")
      .map((b) => b.text)
      .join("");
    if (!text) throw new LlmHttpError("anthropic response had no text content");
    return text;
  }
}

export function createProvider(settings: Settings, fetchImpl: FetchLike = fetch): LlmProvider {
  switch (settings.provider) {
    case "openai":
      if (!settings.openaiApiKey) throw new Error("LLM_PROVIDER=openai needs OPENAI_API_KEY");
      return new OpenAiProvider(settings.openaiApiKey, settings.openaiModel, settings.openaiBaseUrl, settings.llmTimeoutMs, fetchImpl);
    case "anthropic":
      if (!settings.anthropicApiKey) throw new Error("LLM_PROVIDER=anthropic needs ANTHROPIC_API_KEY");
      return new AnthropicProvider(settings.anthropicApiKey, settings.anthropicModel, settings.llmTimeoutMs, fetchImpl);
    default:
      return new RuleBasedStandIn();
  }
}
