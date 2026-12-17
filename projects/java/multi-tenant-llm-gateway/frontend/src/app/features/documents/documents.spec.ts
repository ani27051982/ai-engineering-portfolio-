// Tests for the documents page: listing, ingesting, id validation and a RAG
// retrieval check.
//
// Author: Animesh Kumar Dubey

import { TenantProfile } from '../../core/api.models';
import { byTestId, render, text, typeInto } from '../../../testing/test-setup';
import { DocumentsPage } from './documents';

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

  it('rejects a document id the gateway would refuse without calling it', async () => {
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
});
