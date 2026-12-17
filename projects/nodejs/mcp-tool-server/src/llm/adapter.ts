// Author: Animesh Kumar Dubey

/**
 * LLM adapter: one small interface, three implementations.
 *
 * - stub: a deterministic stand-in summariser (not a model), used offline, in tests and in CI.
 * - openai: Chat Completions over plain HTTP with global fetch.
 * - anthropic: Messages API over plain HTTP with global fetch.
 */
import { AnthropicClient } from './anthropic.js';
import { OpenAiClient } from './openai.js';
import { StubClient } from './stub.js';

export interface CompletionRequest {
  system: string;
  user: string;
  maxTokens: number;
}

export interface LlmClient {
  readonly provider: 'stub' | 'openai' | 'anthropic';
  readonly model: string;
  complete(req: CompletionRequest): Promise<string>;
}

export type FetchFn = typeof fetch;

export class LlmError extends Error {
  constructor(
    message: string,
    readonly status?: number,
  ) {
    super(message);
    this.name = 'LlmError';
  }
}

export const LLM_TIMEOUT_MS = 30_000;

/** Picks the provider: LLM_PROVIDER if set, else anthropic or openai when a key is set, else the stub. */
export function createLlmClient(env: NodeJS.ProcessEnv = process.env, fetchFn: FetchFn = fetch): LlmClient {
  const requested = env.LLM_PROVIDER?.trim().toLowerCase();
  const provider = requested || (env.ANTHROPIC_API_KEY ? 'anthropic' : env.OPENAI_API_KEY ? 'openai' : 'stub');
  switch (provider) {
    case 'stub':
      return new StubClient();
    case 'openai': {
      if (!env.OPENAI_API_KEY) throw new Error('LLM_PROVIDER=openai needs OPENAI_API_KEY');
      return new OpenAiClient({
        apiKey: env.OPENAI_API_KEY,
        model: env.OPENAI_MODEL || 'gpt-4o-mini',
        baseUrl: env.OPENAI_BASE_URL || 'https://api.openai.com/v1',
        fetchFn,
      });
    }
    case 'anthropic': {
      if (!env.ANTHROPIC_API_KEY) throw new Error('LLM_PROVIDER=anthropic needs ANTHROPIC_API_KEY');
      return new AnthropicClient({
        apiKey: env.ANTHROPIC_API_KEY,
        model: env.ANTHROPIC_MODEL || 'claude-sonnet-5-5',
        fetchFn,
      });
    }
    default:
      throw new Error(`unknown LLM_PROVIDER "${provider}" (expected stub, openai or anthropic)`);
  }
}
