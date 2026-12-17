// Builds the chat model and embedder from settings: OpenAI, Anthropic or the
// rule-based stand-ins.
//
// Author: Animesh Kumar Dubey

import type { Settings } from "../config.js";
import type { ChatModel, FetchLike } from "./types.js";
import type { Embedder } from "../helpcenter/text.js";
import { HashingEmbedder } from "../helpcenter/text.js";
import { OpenAiChatModel } from "./openai.js";
import { AnthropicChatModel } from "./anthropic.js";
import { OpenAiEmbedder } from "./embeddings.js";
import { RecklessStandIn, StandInModel } from "./standin.js";

export function createModel(settings: Settings["llm"], provider = settings.provider, fetchImpl?: FetchLike): ChatModel {
  const opts = { timeoutMs: settings.timeoutMs, maxRetries: settings.maxRetries, ...(fetchImpl ? { fetchImpl } : {}) };
  switch (provider) {
    case "openai":
      if (!settings.openaiApiKey) throw new Error("LLM_PROVIDER=openai needs OPENAI_API_KEY");
      return new OpenAiChatModel(settings.openaiApiKey, settings.openaiModel, settings.openaiBaseUrl, opts);
    case "anthropic":
      if (!settings.anthropicApiKey) throw new Error("LLM_PROVIDER=anthropic needs ANTHROPIC_API_KEY");
      return new AnthropicChatModel(settings.anthropicApiKey, settings.anthropicModel, settings.anthropicBaseUrl, opts);
    case "reckless":
      return new RecklessStandIn();
    default:
      return new StandInModel();
  }
}

export function createEmbedder(settings: Settings["llm"], fetchImpl?: FetchLike): Embedder {
  if (settings.embeddingsProvider === "openai") {
    if (!settings.openaiApiKey) throw new Error("EMBEDDINGS_PROVIDER=openai needs OPENAI_API_KEY");
    return new OpenAiEmbedder(settings.openaiApiKey, settings.embeddingsModel, settings.openaiBaseUrl, {
      timeoutMs: settings.timeoutMs,
      maxRetries: settings.maxRetries,
      ...(fetchImpl ? { fetchImpl } : {}),
    });
  }
  return new HashingEmbedder();
}
