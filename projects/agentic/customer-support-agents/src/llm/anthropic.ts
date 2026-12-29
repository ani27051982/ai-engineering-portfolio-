// Anthropic Messages API chat model with tool use, over fetch, including
// message format conversion.
//
// Author: Animesh Kumar Dubey

import type { ChatMessage, ChatModel, FetchLike, ModelRequest, ModelResponse, ToolCall } from "./types.js";
import { LlmHttpError, postJson } from "./http.js";

export const ANTHROPIC_VERSION = "2023-06-01";

type Block =
  | { type: "text"; text: string }
  | { type: "tool_use"; id: string; name: string; input: unknown }
  | { type: "tool_result"; tool_use_id: string; content: string };

interface AnthropicResponse {
  content?: { type: string; text?: string; id?: string; name?: string; input?: unknown }[];
  stop_reason?: string;
  usage?: { input_tokens?: number; output_tokens?: number };
}

/**
 * Messages API format: tool results are user messages with tool_result blocks, and roles must
 * alternate, so consecutive messages of the same role are merged into one.
 */
export function toAnthropicMessages(messages: ChatMessage[]): { role: "user" | "assistant"; content: Block[] }[] {
  const out: { role: "user" | "assistant"; content: Block[] }[] = [];
  const push = (role: "user" | "assistant", blocks: Block[]) => {
    const last = out[out.length - 1];
    if (last && last.role === role) last.content.push(...blocks);
    else out.push({ role, content: blocks });
  };
  for (const m of messages) {
    if (m.role === "user") push("user", [{ type: "text", text: m.content }]);
    else if (m.role === "tool") push("user", [{ type: "tool_result", tool_use_id: m.toolCallId, content: m.content }]);
    else {
      const blocks: Block[] = [];
      if (m.content) blocks.push({ type: "text", text: m.content });
      for (const c of m.toolCalls ?? [])
        blocks.push({ type: "tool_use", id: c.id, name: c.name, input: c.arguments ?? {} });
      if (blocks.length) push("assistant", blocks);
    }
  }
  return out;
}

/**
 * Current models think before they answer, and that counts toward max_tokens, so the limit leaves room
 * for it above what the answer itself needs. The turn's token budget still bounds the total.
 */
const THINKING_HEADROOM = 8_000;

/**
 * Anthropic Messages API with tool_use, over plain fetch. No temperature: current models refuse any
 * other than the default. Thinking blocks are not sent back: they are valid only while everything
 * before them stays the same, and the context block at the start changes with the conversation's state.
 */
export class AnthropicChatModel implements ChatModel {
  readonly provider = "anthropic";
  readonly isStandIn = false;
  constructor(
    private readonly apiKey: string,
    readonly model: string,
    private readonly baseUrl: string,
    private readonly opts: {
      timeoutMs: number;
      maxRetries: number;
      fetchImpl?: FetchLike;
      sleepImpl?: (ms: number) => Promise<void>;
    },
  ) {}

  async complete(req: ModelRequest): Promise<ModelResponse> {
    const body = {
      model: this.model,
      max_tokens: (req.maxTokens ?? 1024) + THINKING_HEADROOM,
      system: req.system,
      messages: toAnthropicMessages(req.messages),
      ...(req.tools.length
        ? { tools: req.tools.map((t) => ({ name: t.name, description: t.description, input_schema: t.parameters })) }
        : {}),
    };
    const res = (await postJson(
      `${this.baseUrl}/v1/messages`,
      { "x-api-key": this.apiKey, "anthropic-version": ANTHROPIC_VERSION },
      body,
      this.opts,
    )) as AnthropicResponse;
    if (res.stop_reason === "refusal") throw new LlmHttpError("anthropic declined the request");
    const blocks = res.content ?? [];
    const text = blocks
      .filter((b) => b.type === "text" && typeof b.text === "string")
      .map((b) => b.text)
      .join("");
    // Cut off at max_tokens, a tool call's arguments can be incomplete: such a call is never run. The cut
    // text goes through the same validation, retry and handoff as any other invalid answer.
    const cutOff = res.stop_reason === "max_tokens";
    const toolCalls: ToolCall[] = (cutOff ? [] : blocks)
      .filter((b) => b.type === "tool_use" && b.id && b.name)
      .map((b) => ({ id: b.id!, name: b.name!, arguments: b.input ?? {} }));
    if (!text && toolCalls.length === 0 && !cutOff)
      throw new LlmHttpError("anthropic response had no text or tool_use content");
    return {
      ...(text ? { text } : {}),
      toolCalls,
      usage: { inputTokens: res.usage?.input_tokens ?? 0, outputTokens: res.usage?.output_tokens ?? 0 },
    };
  }
}
