// Tests for the documents page: listing, ingesting, id validation and a RAG
// retrieval check.
//
// Author: Animesh Kumar Dubey

import { TenantProfile } from '../../core/api.models';
import { byTestId, render, text, typeInto } from '../../../testing/test-setup';
import { DocumentsPage, MAX_DOCUMENT_CHARS } from './documents';

const tenant: TenantProfile = {
  tenantId: 'alpha',
  allowedModels: ['fast'],
  allowedTools: [],
  requestsPerMinute: 60,
  monthlyTokenBudget: 1000,
};

async function ready(
  docs = [{ documentId: 'handbook', chunks: 3, updatedAt: '2026-12-16T09:00:00Z' }],
) {
  const harness = await render(DocumentsPage, { apiKey: 'alpha-key' });
  harness.http.expectOne('/api/v1/tenant').flush(tenant);
  await harness.settle();
  harness.http.expectOne('/api/v1/tenants/alpha/documents').flush(docs);
  await harness.settle();
  return harness;
}

describe('DocumentsPage', () => {
  it("lists the tenant's own collection", async () => {
    const { el } = await ready();
    const table = text(byTestId(el, 'documents-table'));
    expect(table).toContain('handbook');
    expect(table).toContain('3');
  });

  it('ingests a document into the tenant collection and reloads the list', async () => {
    const { http, el, settle } = await ready([]);
    expect(text(el)).toContain('No documents');

    typeInto(byTestId<HTMLInputElement>(el, 'document-id'), 'refund-policy');
    typeInto(byTestId<HTMLTextAreaElement>(el, 'document-text'), 'Refunds within 30 days.');
    byTestId<HTMLButtonElement>(el, 'ingest').click();
    await settle();

    const req = http.expectOne('/api/v1/tenants/alpha/documents');
    expect(req.request.method).toBe('POST');
    expect(req.request.body).toEqual({
      documentId: 'refund-policy',
      text: 'Refunds within 30 days.',
    });
    req.flush({ tenantId: 'alpha', documentId: 'refund-policy', chunks: 1 });
    await settle();

    expect(text(el)).toContain('refund-policy');
    http
      .expectOne((r) => r.method === 'GET' && r.url === '/api/v1/tenants/alpha/documents')
      .flush([{ documentId: 'refund-policy', chunks: 1, updatedAt: null }]);
    await settle();
    expect(text(byTestId(el, 'documents-table'))).toContain('refund-policy');
  });

  it('loads the tenant again on Retry when that call was the one that failed', async () => {
    const { http, el, settle } = await render(DocumentsPage, { apiKey: 'alpha-key' });
    http
      .expectOne('/api/v1/tenant')
      .flush('<html>Bad Gateway</html>', { status: 502, statusText: 'Bad Gateway' });
    await settle();
    expect(text(el)).toContain('not reachable');

    Array.from(el.querySelectorAll('button'))
      .find((b) => b.textContent?.includes('Retry'))
      ?.click();
    await settle();
    http.expectOne('/api/v1/tenant').flush(tenant);
    await settle();
    http.expectOne('/api/v1/tenants/alpha/documents').flush([]);
    await settle();
    expect(text(el)).not.toContain('not reachable');
    expect(text(el)).toContain('No documents yet');
  });

  it("rejects a document id outside the console's pattern without calling the gateway", async () => {
    const { http, el, settle } = await ready([]);
    typeInto(byTestId<HTMLInputElement>(el, 'document-id'), '../etc');
    typeInto(byTestId<HTMLTextAreaElement>(el, 'document-text'), 'x');
    byTestId<HTMLButtonElement>(el, 'ingest').click();
    await settle();
    http.expectNone((r) => r.method === 'POST');
    expect(text(el)).toMatch(/letters, digits/i);
  });

  it('runs a retrieval check through chat with RAG and lists the sources', async () => {
    const { http, el, settle } = await ready();
    typeInto(byTestId<HTMLInputElement>(el, 'query'), 'How long do refunds take?');
    byTestId<HTMLButtonElement>(el, 'retrieve').click();
    await settle();

    const req = http.expectOne('/api/v1/chat');
    expect(req.request.body).toEqual({
      model: 'fast',
      useRag: true,
      messages: [{ role: 'user', content: 'How long do refunds take?' }],
    });
    req.flush({
      id: 'r1',
      model: 'fast',
      provider: 'echo',
      providerModel: 'echo-fast',
      content: 'Refunds within 30 days.',
      cached: false,
      ragSources: [{ documentId: 'handbook', chunkIndex: 1, score: 0.5 }],
      usage: { promptTokens: 1, completionTokens: 1, totalTokens: 2 },
    });
    await settle();
    expect(text(byTestId(el, 'sources-table'))).toContain('handbook');
    expect(text(el)).toContain('Refunds within 30 days.');
  });

  /** Picks a local file in the page's file input, as the browser would after the file dialog. */
  async function pickFile(el: HTMLElement, file: File | null, settle: () => Promise<void>) {
    const input = el.querySelector<HTMLInputElement>('input[type="file"]');
    if (!input) {
      throw new Error('no file input');
    }
    Object.defineProperty(input, 'files', { value: file ? [file] : [], configurable: true });
    input.dispatchEvent(new Event('change'));
    // file.text() resolves on a later task.
    await new Promise((resolve) => setTimeout(resolve, 0));
    await settle();
  }

  it('reads a local file into the form and derives the document id from its name', async () => {
    const { el, settle } = await ready([]);
    await pickFile(el, new File(['Refunds within 30 days.'], 'Refund policy (v2).md'), settle);
    expect(byTestId<HTMLInputElement>(el, 'document-id').value).toBe('Refund-policy--v2-');
    expect(byTestId<HTMLTextAreaElement>(el, 'document-text').value).toBe(
      'Refunds within 30 days.',
    );
    expect(text(el)).toContain('Refund policy (v2).md: 23 characters');
  });

  it('keeps a typed document id and truncates a file over the size limit', async () => {
    const { el, settle } = await ready([]);
    typeInto(byTestId<HTMLInputElement>(el, 'document-id'), 'handbook');
    await pickFile(el, new File(['x'.repeat(MAX_DOCUMENT_CHARS + 5)], 'big.txt'), settle);
    expect(byTestId<HTMLInputElement>(el, 'document-id').value).toBe('handbook');
    expect(byTestId<HTMLTextAreaElement>(el, 'document-text').value).toHaveLength(
      MAX_DOCUMENT_CHARS,
    );
    expect(text(el)).toContain('big.txt: truncated to 200,000 characters');
  });

  it('does nothing when the file dialog is cancelled', async () => {
    const { el, settle } = await ready([]);
    await pickFile(el, null, settle);
    expect(byTestId<HTMLTextAreaElement>(el, 'document-text').value).toBe('');
  });

  it('shows the problem when the gateway refuses an ingest', async () => {
    const { http, el, settle } = await ready([]);
    typeInto(byTestId<HTMLInputElement>(el, 'document-id'), 'handbook');
    typeInto(byTestId<HTMLTextAreaElement>(el, 'document-text'), 'text');
    byTestId<HTMLButtonElement>(el, 'ingest').click();
    await settle();
    http
      .expectOne((r) => r.method === 'POST')
      .flush(
        { error: 'document_too_large', message: 'document too large' },
        { status: 413, statusText: 'Payload Too Large' },
      );
    await settle();
    expect(text(el)).toContain('document too large');
    expect(byTestId<HTMLButtonElement>(el, 'ingest').disabled).toBe(false);
  });

  it('asks for a question before a retrieval check and shows a failed one', async () => {
    const { http, el, settle } = await ready();
    byTestId<HTMLButtonElement>(el, 'retrieve').click();
    await settle();
    http.expectNone('/api/v1/chat');

    typeInto(byTestId<HTMLInputElement>(el, 'query'), 'refunds?');
    byTestId<HTMLButtonElement>(el, 'retrieve').click();
    await settle();
    http
      .expectOne('/api/v1/chat')
      .flush(
        { error: 'rate_limited', message: 'rate limit exceeded' },
        { status: 429, statusText: 'Too Many Requests' },
      );
    await settle();
    expect(text(el)).toContain('rate limit exceeded');
  });
});
