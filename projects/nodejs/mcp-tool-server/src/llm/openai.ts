// Author: Animesh Kumar Dubey

/** OpenAI Chat Completions over plain HTTP. */
import { LLM_TIMEOUT_MS, LlmError, type CompletionRequest, type FetchFn, type LlmClient } from './adapter.js';

interface ChatCompletionResponse {
  choices?: { message?: { content?: string | null }; finish_reason?: string }[];
}

export class OpenAiClient implements LlmClient {
  readonly provider = 'openai' as const;
  readonly model: string;
  private readonly apiKey: string;
  private readonly baseUrl: string;
  private readonly fetchFn: FetchFn;

  constructor(opts: { apiKey: string; model: string; baseUrl: string; fetchFn: FetchFn }) {
    this.apiKey = opts.apiKey;
    this.model = opts.model;
    this.baseUrl = opts.baseUrl.replace(/\/+$/, '');
    this.fetchFn = opts.fetchFn;
  }

  async complete(req: CompletionRequest): Promise<string> {
    const res = await this.fetchFn(`${this.baseUrl}/chat/completions`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${this.apiKey}` },
      body: JSON.stringify({
        model: this.model,
        max_tokens: req.maxTokens,
        temperature: 0,
        response_format: { type: 'json_object' },
        messages: [
          { role: 'system', content: req.system },
          { role: 'user', content: req.user },
        ],
      }),
      signal: AbortSignal.timeout(LLM_TIMEOUT_MS),
    });
    if (!res.ok) throw new LlmError(`openai returned HTTP ${res.status}`, res.status);
    const body = (await res.json()) as ChatCompletionResponse;
    const content = body.choices?.[0]?.message?.content;
    if (typeof content !== 'string' || content === '') throw new LlmError('openai response had no message content');
    return content;
  }
}
