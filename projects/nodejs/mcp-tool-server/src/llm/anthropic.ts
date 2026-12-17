// Author: Animesh Kumar Dubey

/**
 * Anthropic Messages API over plain HTTP.
 *
 * No sampling parameters are sent (current models reject non-default temperature). Server-side
 * refusal fallback is requested with `fallbacks: "default"`, and a response that still ends with
 * `stop_reason: "refusal"` is treated as an error rather than parsed.
 */
import { LLM_TIMEOUT_MS, LlmError, type CompletionRequest, type FetchFn, type LlmClient } from './adapter.js';

export const ANTHROPIC_URL = 'https://api.anthropic.com/v1/messages';
export const ANTHROPIC_VERSION = '2023-06-01';
export const ANTHROPIC_FALLBACK_BETA = 'server-side-fallback-2026-07-01';

interface MessagesResponse {
  content?: { type: string; text?: string }[];
  stop_reason?: string;
}

export class AnthropicClient implements LlmClient {
  readonly provider = 'anthropic' as const;
  readonly model: string;
  private readonly apiKey: string;
  private readonly fetchFn: FetchFn;

  constructor(opts: { apiKey: string; model: string; fetchFn: FetchFn }) {
    this.apiKey = opts.apiKey;
    this.model = opts.model;
    this.fetchFn = opts.fetchFn;
  }

  async complete(req: CompletionRequest): Promise<string> {
    const res = await this.fetchFn(ANTHROPIC_URL, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-api-key': this.apiKey,
        'anthropic-version': ANTHROPIC_VERSION,
        'anthropic-beta': ANTHROPIC_FALLBACK_BETA,
      },
      body: JSON.stringify({
        model: this.model,
        max_tokens: req.maxTokens,
        system: req.system,
        fallbacks: 'default',
        messages: [{ role: 'user', content: req.user }],
      }),
      signal: AbortSignal.timeout(LLM_TIMEOUT_MS),
    });
    if (!res.ok) throw new LlmError(`anthropic returned HTTP ${res.status}`, res.status);
    const body = (await res.json()) as MessagesResponse;
    if (body.stop_reason === 'refusal') throw new LlmError('anthropic declined the request (stop_reason refusal)');
    const text = (body.content ?? [])
      .filter((b) => b.type === 'text' && typeof b.text === 'string')
      .map((b) => b.text)
      .join('');
    if (text === '') throw new LlmError('anthropic response had no text content');
    return text;
  }
}
