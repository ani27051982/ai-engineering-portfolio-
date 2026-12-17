// OpenAI Chat Completions chat model with function tools, over fetch, including
// message conversion.
//
// Author: Animesh Kumar Dubey

import type { ChatMessage, ChatModel, FetchLike, ModelRequest, ModelResponse, ToolCall } from "./types.js";
import { LlmHttpError, postJson } from "./http.js";

interface OpenAiToolCall {
  id: string;
  type: "function";
  function: { name: string; arguments: string };
}

interface OpenAiResponse {
  choices?: { message?: { content?: string | null; tool_calls?: OpenAiToolCall[] }; finish_reason?: string }[];
  usage?: { prompt_tokens?: number; completion_tokens?: number };
}

export function toOpenAiMessages(system: string, messages: ChatMessage[]): Record<string, unknown>[] {
  const out: Record<string, unknown>[] = [{ role: "system", content: system }];
  for (const m of messages) {
    if (m.role === "user") out.push({ role: "user", content: m.content });
    else if (m.role === "tool") out.push({ role: "tool", tool_call_id: m.toolCallId, content: m.content });
    else
      out.push({
        role: "assistant",
        content: m.content ?? null,
        ...(m.toolCalls?.length
          ? {
              tool_calls: m.toolCalls.map((c) => ({
                id: c.id,
                type: "function",
                function: { name: c.name, arguments: JSON.stringify(c.arguments ?? {}) },
              })),
            }
          : {}),
      });
  }
  return out;
}

/** Arguments arrive as a JSON string; malformed JSON is passed on as a string for the runtime to refuse. */
function parseArguments(raw: string): unknown {
  try {
    return JSON.parse(raw) as unknown;
  } catch {
    return raw;
  }
}

/** OpenAI Chat Completions with function tools, over plain fetch. */
export class OpenAiChatModel implements ChatModel {
  readonly provider = "openai";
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
      temperature: 0,
      max_tokens: req.maxTokens ?? 1024,
      messages: toOpenAiMessages(req.system, req.messages),
      ...(req.tools.length
        ? {
            tools: req.tools.map((t) => ({
              type: "function",
              function: { name: t.name, description: t.description, parameters: t.parameters },
            })),
            tool_choice: "auto",
          }
        : { response_format: { type: "json_object" } }),
    };
    const res = (await postJson(`${this.baseUrl}/chat/completions`, { authorization: `Bearer ${this.apiKey}` }, body, {
      ...this.opts,
    })) as OpenAiResponse;
    const message = res.choices?.[0]?.message;
    if (!message) throw new LlmHttpError("openai response had no choices");
    const toolCalls: ToolCall[] = (message.tool_calls ?? []).map((c) => ({
      id: c.id,
      name: c.function.name,
      arguments: parseArguments(c.function.arguments),
    }));
    return {
      ...(typeof message.content === "string" && message.content ? { text: message.content } : {}),
      toolCalls,
      usage: { inputTokens: res.usage?.prompt_tokens ?? 0, outputTokens: res.usage?.completion_tokens ?? 0 },
    };
  }
}
