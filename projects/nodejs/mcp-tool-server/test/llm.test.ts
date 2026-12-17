// Tests for LLM provider selection, the OpenAI and Anthropic adapters and
// summary parsing.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it, vi } from 'vitest';
import { createLlmClient, LlmError, type FetchFn } from '../src/llm/adapter.js';
import { ANTHROPIC_FALLBACK_BETA, ANTHROPIC_URL } from '../src/llm/anthropic.js';
import { parseSummary } from '../src/tools/summarize.js';
import { connectInMemory, makeServices, resultJson } from './helpers.js';

const SUMMARY = {
  impact: 'Slow route quotes for 28 minutes.',
  timeline: [{ at: '11:16 UTC', event: 'latency alert' }],
  suspected_cause: 'Release 2.9.0',
  next_steps: ['Fix the cache'],
};

function stubFetch(status: number, body: unknown) {
  return vi.fn<FetchFn>(async () => new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } }));
}

function sent(fetchMock: ReturnType<typeof stubFetch>) {
  const [url, init] = fetchMock.mock.calls[0]!;
  return { url: String(url), headers: init!.headers as Record<string, string>, body: JSON.parse(String(init!.body)) };
}

describe('provider selection', () => {
  it('defaults to the stub and prefers anthropic, then openai, when keys are set', () => {
    expect(createLlmClient({}).provider).toBe('stub');
    expect(createLlmClient({ OPENAI_API_KEY: 'o' }).provider).toBe('openai');
    const both = createLlmClient({ OPENAI_API_KEY: 'o', ANTHROPIC_API_KEY: 'a' });
    expect([both.provider, both.model]).toEqual(['anthropic', 'claude-sonnet-5-5']);
    expect(createLlmClient({ OPENAI_API_KEY: 'o', LLM_PROVIDER: 'stub' }).provider).toBe('stub');
  });

  it('fails fast on a provider without a key or an unknown provider', () => {
    expect(() => createLlmClient({ LLM_PROVIDER: 'openai' })).toThrow(/OPENAI_API_KEY/);
    expect(() => createLlmClient({ LLM_PROVIDER: 'other' })).toThrow(/unknown LLM_PROVIDER/);
  });
});

describe('OpenAI adapter', () => {
  it('sends a Chat Completions request and reads the message content', async () => {
    const fetchMock = stubFetch(200, { choices: [{ message: { content: '{"ok":true}' } }] });
    const llm = createLlmClient({ OPENAI_API_KEY: 'sk-test', OPENAI_BASE_URL: 'http://llm.local/v1/' }, fetchMock);
    expect(await llm.complete({ system: 'sys', user: 'hello', maxTokens: 300 })).toBe('{"ok":true}');
    const { url, headers, body } = sent(fetchMock);
    expect(url).toBe('http://llm.local/v1/chat/completions');
    expect(headers.authorization).toBe('Bearer sk-test');
    expect(body).toEqual({
      model: 'gpt-4o-mini',
      max_tokens: 300,
      temperature: 0,
      response_format: { type: 'json_object' },
      messages: [
        { role: 'system', content: 'sys' },
        { role: 'user', content: 'hello' },
      ],
    });
  });

  it('raises LlmError with the HTTP status on failure', async () => {
    const llm = createLlmClient({ OPENAI_API_KEY: 'sk-test' }, stubFetch(429, { error: 'slow down' }));
    const err = await llm.complete({ system: 's', user: 'u', maxTokens: 10 }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(LlmError);
    expect((err as LlmError).status).toBe(429);
  });
});

describe('Anthropic adapter', () => {
  it('sends a Messages API request without sampling parameters and joins text blocks', async () => {
    const fetchMock = stubFetch(200, {
      stop_reason: 'end_turn',
      content: [
        { type: 'text', text: '{"a":' },
        { type: 'text', text: '1}' },
      ],
    });
    const llm = createLlmClient({ ANTHROPIC_API_KEY: 'ak-test', ANTHROPIC_MODEL: 'claude-sonnet-5-5' }, fetchMock);
    expect(await llm.complete({ system: 'sys', user: 'hello', maxTokens: 500 })).toBe('{"a":1}');
    const { url, headers, body } = sent(fetchMock);
    expect(url).toBe(ANTHROPIC_URL);
    expect(headers).toMatchObject({ 'x-api-key': 'ak-test', 'anthropic-version': '2023-06-01', 'anthropic-beta': ANTHROPIC_FALLBACK_BETA });
    expect(body).toEqual({
      model: 'claude-sonnet-5-5',
      max_tokens: 500,
      system: 'sys',
      fallbacks: 'default',
      messages: [{ role: 'user', content: 'hello' }],
    });
  });

  it('treats a refusal as an error instead of parsing it', async () => {
    const llm = createLlmClient({ ANTHROPIC_API_KEY: 'ak-test' }, stubFetch(200, { stop_reason: 'refusal', content: [] }));
    await expect(llm.complete({ system: 's', user: 'u', maxTokens: 10 })).rejects.toThrow(/refusal/);
  });

  it('powers summarize_incident end to end through a stubbed HTTP response', async () => {
    const fetchMock = stubFetch(200, { stop_reason: 'end_turn', content: [{ type: 'text', text: `\`\`\`json\n${JSON.stringify(SUMMARY)}\n\`\`\`` }] });
    const services = makeServices({ llm: createLlmClient({ ANTHROPIC_API_KEY: 'ak-test' }, fetchMock) });
    const client = await connectInMemory(services, 'ops');
    await client.listTools();
    const json = resultJson(await client.callTool({ name: 'summarize_incident', arguments: { incident_id: 'INC-2041' } }));
    expect(json.summary).toEqual(SUMMARY);
    expect(json.generated_by).toEqual({ provider: 'anthropic', model: 'claude-sonnet-5-5', stand_in: false });
    const prompt = sent(fetchMock).body.messages[0].content as string;
    expect(prompt).toContain('<events>\n{"at":"2026-12-01T11:02:00Z","kind":"deploy"');
  });
});

describe('summary parsing', () => {
  it('rejects output that misses fields or adds unexpected ones', () => {
    expect(() => parseSummary(JSON.stringify({ ...SUMMARY, next_steps: [] }))).toThrow(/next_steps/);
    expect(() => parseSummary(JSON.stringify({ ...SUMMARY, extra: 1 }))).toThrow(/validation/);
    expect(() => parseSummary('I could not do that.')).toThrow(/no JSON object/);
  });
});
