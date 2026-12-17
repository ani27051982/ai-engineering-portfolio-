// Author: Animesh Kumar Dubey

// Payloads recorded from the Go API (`ragsvc serve --seed data/corpus`, offline stand-ins),
// trimmed to the fields the UI reads.
import type {
  CitationsEvent,
  DocumentRecord,
  DoneEvent,
  Readiness,
  RetrievalEvent,
  SearchResponse,
  Stats,
} from '../api/types';

export const readiness: Readiness = {
  status: 'ready',
  checks: { store: 'ok' },
  info: {
    cache: 'memory',
    embedder: 'hashing-stand-in-384',
    generator: 'extractive-stand-in',
    ingest_mode: 'sync',
    limiter: 'memory',
    retrieval: 'hybrid',
    store: 'memory',
  },
};

export const stats: Stats = {
  documents: 35,
  chunks: 167,
  by_status: { indexed: 35 },
  revision: 35,
};

export const documents: DocumentRecord[] = [
  {
    tenant_id: 'demo',
    id: 'eng-api-versioning',
    title: 'Public API versioning',
    source: 'engineering/api-versioning.md',
    content_hash: 'b5bc8047afdc72504d404ccd2dfad2c53ce7e17466e18b61fb8e03c383465fe9',
    metadata: { category: 'engineering', tags: 'api,compatibility' },
    status: 'indexed',
    chunk_count: 4,
    embedder: 'hashing-stand-in-384',
    created_at: '2026-12-16T09:58:03.367158915Z',
    updated_at: '2026-12-16T09:58:03.367425158Z',
    indexed_at: '2026-12-16T09:58:03.367425158Z',
  },
  {
    tenant_id: 'demo',
    id: 'pol-travel',
    title: 'Business travel',
    source: 'policies/travel.md',
    content_hash: '9a1c',
    metadata: { category: 'policy', tags: 'travel' },
    status: 'queued',
    chunk_count: 0,
    created_at: '2026-12-16T09:58:03Z',
    updated_at: '2026-12-16T09:58:03Z',
  },
];

export const retrieval: RetrievalEvent = {
  question: 'How many approvals does a tier 1 change need?',
  retrieval_query: 'How many approvals does a tier 1 change need?',
  mode: 'hybrid',
  revision: 35,
  cached: false,
  support: 0.7307,
  sources: [
    {
      n: 1,
      doc_id: 'eng-code-review',
      chunk_id: 'eng-code-review#1',
      title: 'Code review guidelines',
      heading: 'Approvals',
      start: 157,
      end: 444,
      score: 0.032522,
      keyword: { rank: 1, score: 15.061093 },
      vector: { rank: 2, score: 0.451117 },
      snippet:
        'Changes to tier 1 services need two approvals, one of them from a member of the owning team.',
    },
    {
      n: 2,
      doc_id: 'eng-service-ownership',
      chunk_id: 'eng-service-ownership#2',
      title: 'Service ownership and tiers',
      heading: 'Requirements by tier',
      start: 356,
      end: 586,
      score: 0.032522,
      keyword: { rank: 2, score: 14.345774 },
      vector: { rank: 1, score: 0.453391 },
      snippet:
        'Tier 1 services need an on-call rotation, a runbook, SLOs, two approvals per change.',
    },
  ],
};

export const answer =
  'Changes to tier 1 services need two approvals, one of them from a member of the owning team [1].';

export const citations: CitationsEvent = {
  answer,
  citations: [
    {
      n: 1,
      doc_id: 'eng-code-review',
      chunk_id: 'eng-code-review#1',
      title: 'Code review guidelines',
      heading: 'Approvals',
      start: 157,
      end: 444,
      snippet:
        'Changes to tier 1 services need two approvals, one of them from a member of the owning team.',
    },
  ],
  dropped_sentences: [],
};

export const done: DoneEvent = {
  refused: false,
  cached: false,
  generator: 'extractive-stand-in',
  usage: { input_tokens: 637, output_tokens: 26, estimated: true },
  timings_us: { embed: 33, generate: 254, keyword: 20, retrieval: 195, total: 1153, vector: 108 },
};

export const searchResponse: SearchResponse = {
  query: 'desk booking',
  mode: 'hybrid',
  mmr: false,
  revision: 35,
  results: [
    {
      n: 1,
      doc_id: 'pol-travel',
      chunk_id: 'pol-travel#0',
      title: 'Business travel',
      heading: '',
      start: 0,
      end: 99,
      score: 0.032522,
      keyword: { rank: 2, score: 4.351912 },
      vector: { rank: 1, score: 0.234525 },
      snippet:
        'Travel when meeting in person clearly adds value, and book through Roam, the company travel portal.',
    },
  ],
  timings_us: { embed: 10, keyword: 2700, vector: 2692 },
};

/** Serialises events the way the Go sseWriter does: id, event and data lines, blank line. */
export function sseBody(events: [string, unknown][]): string {
  return events
    .map(([type, data], i) => `id: ${i + 1}\nevent: ${type}\ndata: ${JSON.stringify(data)}\n\n`)
    .join('');
}

/** The answer above split into the token events the stand-in emits. */
export function answerTokens(text = answer): [string, unknown][] {
  return text.split(/(?<= )/).map((t) => ['token', { text: t }]);
}
