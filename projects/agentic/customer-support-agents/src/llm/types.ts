// Author: Animesh Kumar Dubey

/** The model interface the agents use. Providers translate it to their wire formats. */

export type AgentName = "supervisor" | "orders" | "returns" | "technical" | "billing" | "handoff";

export interface ToolCall {
  id: string;
  name: string;
  /** Parsed JSON arguments, still untrusted: the tool runtime validates them with zod. */
  arguments: unknown;
}

export type ChatMessage =
  | { role: "user"; content: string }
  | { role: "assistant"; content?: string; toolCalls?: ToolCall[] }
  | { role: "tool"; toolCallId: string; name: string; content: string };

export interface ToolDefinition {
  name: string;
  description: string;
  /** JSON Schema generated from the tool's zod schema. */
  parameters: Record<string, unknown>;
}

export interface ModelRequest {
  agent: AgentName;
  system: string;
  messages: ChatMessage[];
  tools: ToolDefinition[];
  /** Upper bound for the answer. */
  maxTokens?: number;
}

export interface Usage {
  inputTokens: number;
  outputTokens: number;
}

export interface ModelResponse {
  /** Final text; for every agent it must be a JSON object that the agent's zod schema accepts. */
  text?: string;
  toolCalls: ToolCall[];
  usage: Usage;
}

export interface ChatModel {
  /** standin, reckless, openai or anthropic. */
  readonly provider: string;
  readonly model: string;
  /** True for the offline rule-based models, which the UI and reports label as stand-ins. */
  readonly isStandIn: boolean;
  complete(request: ModelRequest): Promise<ModelResponse>;
}

export type FetchLike = (input: string, init: RequestInit) => Promise<Response>;

/** About four characters per token: used where a provider reports no usage (the stand-ins). */
export function estimateTokens(text: string): number {
  return Math.ceil(text.length / 4);
}
