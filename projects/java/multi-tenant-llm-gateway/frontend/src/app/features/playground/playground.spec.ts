// Tests for the playground page: sending chats, cost lookup retries and gateway
// errors.
//
// Author: Animesh Kumar Dubey

import { ChatResponse, TenantProfile, UsageRecord } from '../../core/api.models';
import { byTestId, render, text, typeInto } from '../../../testing/test-setup';
import { PlaygroundPage } from './playground';

const tenant: TenantProfile = {
  tenantId: 'alpha',
  allowedModels: ['fast', 'resilient', 'smart'],
  allowedTools: ['calculator'],
  requestsPerMinute: 60,
  monthlyTokenBudget: 1000,
};

const response: ChatResponse = {
  id: 'req-1',
  model: 'resilient',
  provider: 'echo',
  providerModel: 'echo-fast',
  content: 'echo: hello',
  cached: false,
  attempts: [
    { provider: 'failing', outcome: 'FAILED', latencyMs: 3, error: 'simulated outage' },
    { provider: 'echo', outcome: 'OK', latencyMs: 1, error: null },
  ],
  ragSources: [{ documentId: 'handbook', chunkIndex: 2, score: 0.8123 }],
  usage: { promptTokens: 5, completionTokens: 7, totalTokens: 12 },
};

function record(requestId: string, costUsd: number): UsageRecord {
  return {
    requestId,
    occurredAt: '2026-12-16T10:00:00Z',
    model: 'resilient',
    provider: 'echo',
    providerModel: 'echo-fast',
    cacheHit: false,
    promptTokens: 5,
    completionTokens: 7,
    totalTokens: 12,
    costUsd,
  };
}

async function ready() {
  const harness = await render(PlaygroundPage, { apiKey: 'alpha-key' });
  harness.http.expectOne('/api/v1/tenant').flush(tenant);
  await harness.settle();
  return harness;
}

async function sendHello(harness: Awaited<ReturnType<typeof ready>>) {
  typeInto(byTestId<HTMLTextAreaElement>(harness.el, 'message-input'), 'hello');
  await harness.settle();
  byTestId<HTMLButtonElement>(harness.el, 'send').click();
  await harness.settle();
}

describe('PlaygroundPage', () => {
  afterEach(() => vi.useRealTimers());

  it('sends the conversation as the tenant and shows provider, fallback, sources, tokens and cost', async () => {
    const harness = await ready();
    const { http, el, settle } = harness;
    await sendHello(harness);

    const chat = http.expectOne('/api/v1/chat');
    expect(chat.request.headers.get('X-Api-Key')).toBe('alpha-key');
    expect(chat.request.body).toEqual({
      model: 'fast',
      messages: [{ role: 'user', content: 'hello' }],
      useRag: false,
      tools: [],
    });
    chat.flush(response);
    await settle();
    http.expectOne((r) => r.url === '/api/v1/usage/records').flush([record('req-1', 0)]);
    await settle();

    const badges = text(byTestId(el, 'result-badges'));
    expect(badges).toContain('echo / echo-fast');
    expect(badges).toContain('offline stand-in');
    expect(badges).toContain('not cached');
    expect(badges).toContain('fallback used');
    expect(text(el)).toContain('5 prompt + 7 completion = 12');
    expect(text(el)).toContain('simulated outage');
    expect(text(el)).toContain('handbook');
    expect(text(el)).toContain('0.812');
    expect(text(byTestId(el, 'cost'))).toBe('$0.00');
    expect(text(el)).toContain('echo: hello'); // added to the conversation
  });

  it('keeps an empty answer out of the history, so the conversation can go on', async () => {
    const harness = await ready();
    const { http, el, settle } = harness;
    await sendHello(harness);
    http.expectOne('/api/v1/chat').flush({ ...response, content: '' });
    await settle();
    http.expectOne((r) => r.url === '/api/v1/usage/records').flush([record('req-1', 0)]);
    await settle();
    expect(text(byTestId(el, 'result-badges'))).toContain('echo / echo-fast');
    expect(text(el)).toContain('The model answered without any text');
    expect(byTestId<HTMLTextAreaElement>(el, 'message-input').value).toBe('hello');

    byTestId<HTMLButtonElement>(el, 'send').click();
    await settle();
    expect(http.expectOne('/api/v1/chat').request.body.messages).toEqual([
      { role: 'user', content: 'hello' },
    ]);
  });

  it('retries the cost lookup while the ledger trails, then says it is pending', async () => {
    vi.useFakeTimers();
    const harness = await ready();
    const { http, el, settle } = harness;
    await sendHello(harness);
    http.expectOne('/api/v1/chat').flush({ ...response, attempts: [] });
    await settle();

    for (let attempt = 0; attempt < 3; attempt++) {
      http.expectOne((r) => r.url === '/api/v1/usage/records').flush([record('other', 1)]);
      await settle();
      vi.advanceTimersByTime(1500);
      await settle();
    }
    http.expectNone((r) => r.url === '/api/v1/usage/records');
    expect(text(byTestId(el, 'cost'))).toContain('not in the ledger yet');
  });

  it('shows the gateway error when a request is rejected', async () => {
    const harness = await ready();
    await sendHello(harness);
    harness.http
      .expectOne('/api/v1/chat')
      .flush(
        { status: 403, error: 'model_not_allowed', message: "Model 'smart' is not allowed" },
        { status: 403, statusText: 'Forbidden' },
      );
    await harness.settle();
    expect(text(harness.el)).toContain("Model 'smart' is not allowed");
  });

  it('sends the system prompt, history, RAG and tools, sends on Ctrl+Enter and clears the conversation', async () => {
    const harness = await ready();
    const { http, el, settle } = harness;
    const calculator = el.querySelector<HTMLInputElement>('mat-checkbox input');
    const rag = el.querySelector<HTMLButtonElement>('mat-slide-toggle button');
    const system = el.querySelector<HTMLTextAreaElement>('textarea:not([data-testid])');
    if (!calculator || !rag || !system) {
      throw new Error('missing a control');
    }
    calculator.click();
    rag.click();
    typeInto(system, '  Answer briefly.  ');
    await sendHello(harness);
    const first = http.expectOne('/api/v1/chat');
    expect(first.request.body).toEqual({
      model: 'fast',
      messages: [
        { role: 'system', content: 'Answer briefly.' },
        { role: 'user', content: 'hello' },
      ],
      useRag: true,
      tools: ['calculator'],
    });
    first.flush(response);
    await settle();
    // The ledger cannot be read: the cost is reported as unavailable.
    http
      .expectOne((r) => r.url === '/api/v1/usage/records')
      .flush({ error: 'internal', message: 'down' }, { status: 500, statusText: 'Server Error' });
    await settle();
    expect(text(byTestId(el, 'cost'))).toBe('unavailable');

    // Untick the tool, then send the follow-up with Ctrl+Enter; plain Enter does not send.
    calculator.click();
    const input = byTestId<HTMLTextAreaElement>(el, 'message-input');
    typeInto(input, 'and again');
    await settle();
    input.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter' }));
    await settle();
    http.expectNone('/api/v1/chat');
    input.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', ctrlKey: true }));
    await settle();
    const second = http.expectOne('/api/v1/chat');
    expect(second.request.body.tools).toEqual([]);
    expect(second.request.body.messages).toEqual([
      { role: 'system', content: 'Answer briefly.' },
      { role: 'user', content: 'hello' },
      { role: 'assistant', content: 'echo: hello' },
      { role: 'user', content: 'and again' },
    ]);
    second.flush({ ...response, id: 'req-2', content: 'echo: and again' });
    await settle();

    const clear = Array.from(el.querySelectorAll('button')).find((b) =>
      b.textContent?.includes('Clear conversation'),
    ) as HTMLButtonElement;
    clear.click();
    await settle();
    expect(text(el)).not.toContain('echo: and again');
    expect(el.querySelector('[data-testid="result-badges"]')).toBeNull();
    // The cost lookup of the cleared response is ignored when it answers.
    http.expectOne((r) => r.url === '/api/v1/usage/records').flush([record('req-2', 1)]);
    await settle();
  });
});
