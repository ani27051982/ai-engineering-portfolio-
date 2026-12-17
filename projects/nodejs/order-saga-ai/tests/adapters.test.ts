// Tests for the OpenAI and Anthropic adapters with stubbed fetch, provider
// selection and settings.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from "vitest";
import {
  AnthropicProvider,
  LlmHttpError,
  OpenAiProvider,
  RuleBasedStandIn,
  SYSTEM_PROMPT,
  buildUserPrompt,
  createProvider,
  type FetchLike,
} from "../src/agent/providers.js";
import { loadSettings, selectProvider } from "../src/config.js";
import type { IssueContext } from "../src/contracts.js";
import { ADDRESS, decisionJson } from "./helpers.js";

const ctx: IssueContext = {
  issueId: "ord-1-issue-1",
  orderId: "ord-1",
  trigger: "stock_shortage",
  order: {
    customerId: "c",
    lines: [{ sku: "LAMP-150", name: "150 lumen headlamp", quantity: 1, unitPriceCents: 2900 }],
    totalCents: 2900,
    note: null,
    shippingAddress: ADDRESS,
  },
  completedSteps: [],
  paymentAuthorized: false,
  paymentRetries: 0,
  failure: { shortages: [{ sku: "LAMP-150", requested: 1, available: 0, unitPriceCents: 2900, substitutes: [{ sku: "LAMP-300", unitPriceCents: 3900, available: 5 }] }] },
};

interface Captured {
  url: string;
  headers: Record<string, string>;
  body: Record<string, unknown>;
}

function stubFetch(status: number, response: unknown, captured: Captured[]): FetchLike {
  return async (url, init) => {
    captured.push({ url, headers: init.headers as Record<string, string>, body: JSON.parse(String(init.body)) });
    return new Response(JSON.stringify(response), { status, headers: { "content-type": "application/json" } });
  };
}

describe("LLM adapters (stubbed fetch, no network)", () => {
  it("OpenAI: sends a Chat Completions request in JSON mode and returns the message content", async () => {
    const captured: Captured[] = [];
    const content = decisionJson({ category: "stock_shortage", action: "substitute_item", substitute_sku: "LAMP-300" });
    const provider = new OpenAiProvider("sk-test", "gpt-4o-mini", "http://localhost:9999/v1", 1000,
      stubFetch(200, { choices: [{ message: { role: "assistant", content } }] }, captured));
    expect(await provider.complete(SYSTEM_PROMPT, buildUserPrompt(ctx))).toBe(content);
    const [req] = captured;
    expect(req!.url).toBe("http://localhost:9999/v1/chat/completions");
    expect(req!.headers.authorization).toBe("Bearer sk-test");
    expect(req!.body).toMatchObject({ model: "gpt-4o-mini", temperature: 0, response_format: { type: "json_object" } });
    const messages = req!.body.messages as { role: string; content: string }[];
    expect(messages.map((m) => m.role)).toEqual(["system", "user"]);
    expect(JSON.parse(messages[1]!.content)).toMatchObject({
      issue: { trigger: "stock_shortage" },
      allowed: { stock_shortage: ["ship_partial", "substitute_item", "request_customer_info", "cancel_and_refund", "escalate_to_human"] },
      offered_substitutes: [{ forSku: "LAMP-150", sku: "LAMP-300" }],
    });
  });

  it("Anthropic: sends a Messages API request and joins the text blocks", async () => {
    const captured: Captured[] = [];
    const provider = new AnthropicProvider("ak-test", "claude-sonnet-5-5", 1000,
      stubFetch(200, { stop_reason: "end_turn", content: [{ type: "thinking", thinking: "" }, { type: "text", text: '{"a":' }, { type: "text", text: "1}" }] }, captured));
    expect(await provider.complete(SYSTEM_PROMPT, "user text")).toBe('{"a":1}');
    const [req] = captured;
    expect(req!.url).toBe("https://api.anthropic.com/v1/messages");
    expect(req!.headers).toMatchObject({ "x-api-key": "ak-test", "anthropic-version": "2026-10-21" });
    expect(req!.body).toEqual({ model: "claude-sonnet-5-5", max_tokens: 4096, system: SYSTEM_PROMPT, messages: [{ role: "user", content: "user text" }] });
  });

  it("raises on HTTP errors, refusals and empty content so the guardrails escalate", async () => {
    const openai = new OpenAiProvider("k", "gpt-4o-mini", "http://localhost:1/v1", 1000, stubFetch(429, { error: "rate" }, []));
    await expect(openai.complete("s", "u")).rejects.toThrow("openai returned HTTP 429");
    const empty = new OpenAiProvider("k", "gpt-4o-mini", "http://localhost:1/v1", 1000, stubFetch(200, { choices: [] }, []));
    await expect(empty.complete("s", "u")).rejects.toThrow(LlmHttpError);
    const refusal = new AnthropicProvider("k", "claude-sonnet-5-5", 1000, stubFetch(200, { stop_reason: "refusal", content: [] }, []));
    await expect(refusal.complete("s", "u")).rejects.toThrow("declined");
  });

  it("selects the provider from the environment: explicit choice, then Anthropic, then OpenAI, then the stand-in", () => {
    expect(selectProvider({})).toBe("stub");
    expect(selectProvider({ OPENAI_API_KEY: "x" })).toBe("openai");
    expect(selectProvider({ OPENAI_API_KEY: "x", ANTHROPIC_API_KEY: "y" })).toBe("anthropic");
    expect(selectProvider({ ANTHROPIC_API_KEY: "y", LLM_PROVIDER: "stub" })).toBe("stub");
    expect(() => selectProvider({ LLM_PROVIDER: "other" })).toThrow();
    expect(createProvider(loadSettings({}))).toBeInstanceOf(RuleBasedStandIn);
    const anthropic = createProvider(loadSettings({ ANTHROPIC_API_KEY: "y" }));
    expect(anthropic).toBeInstanceOf(AnthropicProvider);
    expect(anthropic.model).toBe("claude-sonnet-5-5");
    const openai = createProvider(loadSettings({ OPENAI_API_KEY: "x", OPENAI_BASE_URL: "http://localhost:8080/v1/" }));
    expect(openai.model).toBe("gpt-4o-mini");
    expect(() => createProvider(loadSettings({ LLM_PROVIDER: "openai" }))).toThrow("OPENAI_API_KEY");
  });

  it("reads guardrail and broker settings from the environment", () => {
    const s = loadSettings({ AGENT_CONFIDENCE_THRESHOLD: "0.8", AGENT_REFUND_LIMIT_CENTS: "5000", BROKER_MAX_ATTEMPTS: "7" });
    expect(s.policy).toMatchObject({ confidenceThreshold: 0.8, refundLimitCents: 5000, substitutionLimitCents: 2000, maxPaymentRetries: 1 });
    expect(s.broker.maxAttempts).toBe(7);
    expect(() => loadSettings({ PORT: "abc" })).toThrow("PORT must be a number");
  });
});
