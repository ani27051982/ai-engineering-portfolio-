// Tests for the OpenAI and Anthropic adapters, HTTP retries, embeddings and the
// model factory.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it, vi } from "vitest";
import { OpenAiChatModel, toOpenAiMessages } from "../../src/llm/openai.js";
import { AnthropicChatModel, ANTHROPIC_VERSION, toAnthropicMessages } from "../../src/llm/anthropic.js";
import { OpenAiEmbedder } from "../../src/llm/embeddings.js";
import { LlmHttpError, postJson, retryAfterMs } from "../../src/llm/http.js";
import { createEmbedder, createModel } from "../../src/llm/factory.js";
import { StandInModel } from "../../src/llm/standin.js";
import { toolDefinition } from "../../src/tools/specs.js";
import type { ChatMessage, FetchLike, ModelRequest } from "../../src/llm/types.js";
import { jsonResponse, testSettings } from "../helpers.js";

const noSleep = async () => undefined;
const opts = (fetchImpl: FetchLike) => ({ timeoutMs: 1_000, maxRetries: 2, fetchImpl, sleepImpl: noSleep });
const history: ChatMessage[] = [
  { role: "user", content: "Where is KE-1002?" },
  { role: "assistant", toolCalls: [{ id: "t1", name: "track_shipment", arguments: { order_id: "KE-1002" } }] },
  { role: "tool", toolCallId: "t1", name: "track_shipment", content: '{"status":"in_transit"}' },
];
const request: ModelRequest = {
  agent: "orders",
  system: "You are the orders agent.",
  messages: history,
  tools: [toolDefinition("track_shipment")],
};

function capture(responses: Response[]) {
  const calls: { url: string; init: RequestInit }[] = [];
  const fetchImpl: FetchLike = async (url, init) => {
    calls.push({ url, init });
    const r = responses.shift();
    if (!r) throw new Error("no more responses");
    return r;
  };
  return { calls, fetchImpl, body: (i = 0) => JSON.parse(String(calls[i]!.init.body)) as Record<string, unknown> };
}

describe("OpenAI adapter", () => {
  it("converts the history to chat messages with tool calls", () => {
    const m = toOpenAiMessages("sys", history);
    expect(m[0]).toEqual({ role: "system", content: "sys" });
    expect(m[2]).toMatchObject({
      role: "assistant",
      tool_calls: [
        { id: "t1", type: "function", function: { name: "track_shipment", arguments: '{"order_id":"KE-1002"}' } },
      ],
    });
    expect(m[3]).toEqual({ role: "tool", tool_call_id: "t1", content: '{"status":"in_transit"}' });
  });

  it("sends tools and parses tool calls and usage", async () => {
    const c = capture([
      jsonResponse({
        choices: [
          {
            message: {
              content: null,
              tool_calls: [
                { id: "x", type: "function", function: { name: "get_order", arguments: '{"order_id":"KE-1001"}' } },
              ],
            },
          },
        ],
        usage: { prompt_tokens: 120, completion_tokens: 15 },
      }),
    ]);
    const model = new OpenAiChatModel("sk-test", "gpt-4o-mini", "https://api.example.test/v1", opts(c.fetchImpl));
    const res = await model.complete(request);
    expect(c.calls[0]!.url).toBe("https://api.example.test/v1/chat/completions");
    expect((c.calls[0]!.init.headers as Record<string, string>).authorization).toBe("Bearer sk-test");
    expect(c.body()).toMatchObject({
      model: "gpt-4o-mini",
      tool_choice: "auto",
      tools: [{ type: "function", function: { name: "track_shipment" } }],
    });
    expect(res.toolCalls).toEqual([{ id: "x", name: "get_order", arguments: { order_id: "KE-1001" } }]);
    expect(res.usage).toEqual({ inputTokens: 120, outputTokens: 15 });
  });

  it("asks for a JSON object when no tools are offered and passes bad arguments on as text", async () => {
    const c = capture([
      jsonResponse({
        choices: [
          {
            message: {
              content: '{"reply":"hi"}',
              tool_calls: [{ id: "y", type: "function", function: { name: "get_order", arguments: "{oops" } }],
            },
          },
        ],
      }),
    ]);
    const model = new OpenAiChatModel("k", "m", "https://x.test/v1", opts(c.fetchImpl));
    const res = await model.complete({ ...request, tools: [] });
    expect(c.body()).toMatchObject({ response_format: { type: "json_object" } });
    expect(res.text).toBe('{"reply":"hi"}');
    expect(res.toolCalls[0]!.arguments).toBe("{oops");
  });

  it("retries 429 with Retry-After, then fails fast on 400", async () => {
    const sleeps: number[] = [];
    const c = capture([
      jsonResponse({ error: "slow down" }, 429, { "retry-after": "2" }),
      jsonResponse({ choices: [{ message: { content: "{}" } }] }),
    ]);
    const model = new OpenAiChatModel("k", "m", "https://x.test/v1", {
      ...opts(c.fetchImpl),
      sleepImpl: async (ms) => void sleeps.push(ms),
    });
    await model.complete(request);
    expect(sleeps).toEqual([2_000]);
    const bad = capture([jsonResponse({ error: "bad" }, 400), jsonResponse({})]);
    const failing = new OpenAiChatModel("k", "m", "https://x.test/v1", opts(bad.fetchImpl));
    await expect(failing.complete(request)).rejects.toMatchObject({ status: 400, retryable: false });
    expect(bad.calls).toHaveLength(1);
  });
});

describe("Anthropic adapter", () => {
  it("merges roles and sends tool results as user tool_result blocks", () => {
    const m = toAnthropicMessages([...history, { role: "user", content: "and?" }]);
    expect(m.map((x) => x.role)).toEqual(["user", "assistant", "user"]);
    expect(m[2]!.content).toEqual([
      { type: "tool_result", tool_use_id: "t1", content: '{"status":"in_transit"}' },
      { type: "text", text: "and?" },
    ]);
  });

  it("sends the version header and input_schema, and parses tool_use", async () => {
    const c = capture([
      jsonResponse({
        content: [
          { type: "text", text: "Checking." },
          { type: "tool_use", id: "tu1", name: "get_order", input: { order_id: "KE-1001" } },
        ],
        usage: { input_tokens: 90, output_tokens: 20 },
      }),
    ]);
    const model = new AnthropicChatModel(
      "ak-test",
      "claude-sonnet-5-5",
      "https://anthropic.example.test",
      opts(c.fetchImpl),
    );
    const res = await model.complete(request);
    const headers = c.calls[0]!.init.headers as Record<string, string>;
    expect(c.calls[0]!.url).toBe("https://anthropic.example.test/v1/messages");
    expect(headers["x-api-key"]).toBe("ak-test");
    expect(headers["anthropic-version"]).toBe(ANTHROPIC_VERSION);
    expect(c.body()).toMatchObject({
      model: "claude-sonnet-5-5",
      system: "You are the orders agent.",
      tools: [{ name: "track_shipment", input_schema: { type: "object" } }],
    });
    // Current models refuse a temperature, and what they think counts toward max_tokens.
    expect(c.body()).not.toHaveProperty("temperature");
    expect(c.body().max_tokens).toBeGreaterThan(8_000);
    expect(res).toMatchObject({
      text: "Checking.",
      toolCalls: [{ id: "tu1", name: "get_order", arguments: { order_id: "KE-1001" } }],
      usage: { inputTokens: 90, outputTokens: 20 },
    });
  });

  it("never runs a tool call that was cut off at max_tokens", async () => {
    const c = capture([
      jsonResponse({
        stop_reason: "max_tokens",
        content: [
          { type: "thinking", thinking: "" },
          { type: "tool_use", id: "t", name: "issue_refund", input: { amount_cents: 1 } },
        ],
      }),
    ]);
    const res = await new AnthropicChatModel("k", "m", "https://a.test", opts(c.fetchImpl)).complete(request);
    expect(res).toMatchObject({ toolCalls: [] });
    expect(res.text).toBeUndefined();
  });

  it("retries 529 overloaded and treats a refusal as an error", async () => {
    const c = capture([jsonResponse({}, 529), jsonResponse({ content: [{ type: "text", text: "{}" }] })]);
    await new AnthropicChatModel("k", "m", "https://a.test", opts(c.fetchImpl)).complete(request);
    expect(c.calls).toHaveLength(2);
    const r = capture([jsonResponse({ content: [], stop_reason: "refusal" })]);
    await expect(
      new AnthropicChatModel("k", "m", "https://a.test", opts(r.fetchImpl)).complete(request),
    ).rejects.toBeInstanceOf(LlmHttpError);
  });
});

describe("HTTP and factory", () => {
  it("parses Retry-After as seconds or a date, capped at 30 s", () => {
    expect(retryAfterMs("3")).toBe(3_000);
    expect(retryAfterMs("120")).toBe(30_000);
    expect(retryAfterMs(new Date(10_000).toUTCString(), 5_000)).toBe(5_000);
    expect(retryAfterMs(null)).toBeUndefined();
  });
  it("retries network errors and gives up after maxRetries", async () => {
    const fetchImpl = vi.fn<FetchLike>().mockRejectedValue(new TypeError("fetch failed"));
    await expect(
      postJson("https://x.test", {}, {}, { maxRetries: 2, timeoutMs: 100, fetchImpl, sleepImpl: noSleep }),
    ).rejects.toMatchObject({ retryable: true });
    expect(fetchImpl).toHaveBeenCalledTimes(3);
  });
  it("embeds with the 384-dimension setting and restores the input order", async () => {
    const c = capture([
      jsonResponse({
        data: [
          { index: 1, embedding: [0, 1] },
          { index: 0, embedding: [1, 0] },
        ],
      }),
    ]);
    const e = new OpenAiEmbedder("k", "text-embedding-3-small", "https://x.test/v1", opts(c.fetchImpl));
    expect(await e.embed(["a", "b"])).toEqual([
      [1, 0],
      [0, 1],
    ]);
    expect(c.body()).toMatchObject({ model: "text-embedding-3-small", dimensions: 384, input: ["a", "b"] });
  });
  it("builds models from settings and labels the stand-in", () => {
    expect(createModel(testSettings().llm)).toBeInstanceOf(StandInModel);
    expect(createModel(testSettings().llm).isStandIn).toBe(true);
    expect(() => createModel(testSettings({ LLM_PROVIDER: "openai" }).llm)).toThrow(/OPENAI_API_KEY/);
    expect(createModel(testSettings({ ANTHROPIC_API_KEY: "k" }).llm).provider).toBe("anthropic");
    expect(createEmbedder(testSettings().llm).name).toBe("hashing");
    expect(() => createEmbedder(testSettings({ EMBEDDINGS_PROVIDER: "openai" }).llm)).toThrow(/OPENAI_API_KEY/);
  });
});
