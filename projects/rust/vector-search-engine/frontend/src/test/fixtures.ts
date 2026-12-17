// Author: Animesh Kumar Dubey

// Payloads recorded from the Rust API (`vse serve` with SEED_COLLECTION=larkspur and the
// offline stand-ins), trimmed to what the screens use. Synthetic corpus, no real data.
import type {
  AskResponse,
  CollectionInfo,
  Readiness,
  RetrievalEvent,
  SearchResponse,
} from '../api/types';

export const readiness: Readiness = {
  collections: 2,
  events: 'none',
  redis: null,
  status: 'ready',
  store: { error: null, kind: 'memory', ok: true },
};

export const larkspur: CollectionInfo = {
  created_at: '2026-12-16T10:09:13.037729769+00:00',
  dimension: 384,
  documents: 31,
  embedder: 'hashing-stand-in-384',
  hnsw: { ef_construction: 200, ef_search: 64, m: 16, seed: 24301 },
  max_level: 1,
  memory_bytes: 190888,
  metric: 'cosine',
  name: 'larkspur',
  tombstones: 0,
  vectors: 94,
  version: 1,
};

export const vecs: CollectionInfo = {
  created_at: '2026-12-16T10:09:16.080776443+00:00',
  dimension: 3,
  documents: 1,
  embedder: null,
  hnsw: { ef_construction: 200, ef_search: 64, m: 16, seed: 24301 },
  max_level: 1,
  memory_bytes: 244,
  metric: 'l2',
  name: 'vecs',
  tombstones: 0,
  vectors: 1,
  version: 1,
};

const meta = { doc_id: 'volume-snapshots', source: 'larkspur-corpus', topic: 'volume-snapshots' };

export const searchResponse: SearchResponse = {
  collection: 'larkspur',
  version: 1,
  hits: [
    {
      id: 'volume-snapshots',
      chunk: 0,
      score: 0.46218926,
      distance: 0.53781074,
      title: 'Volume snapshots',
      heading: 'Volume snapshots',
      text: 'Larkspur takes an automatic snapshot of every block volume at 02:00 UTC each night. Automatic snapshots are kept for 35 days. Manual snapshots are kept until they are deleted.',
      metadata: meta,
    },
    {
      id: 'volume-snapshots',
      chunk: 1,
      score: 0.45774686,
      distance: 0.54225314,
      title: 'Volume snapshots',
      heading: 'Copies',
      text: 'Snapshots are incremental: only blocks that changed since the previous snapshot are stored. A snapshot can be copied to another region for disaster recovery.',
      metadata: meta,
    },
  ],
  stats: {
    strategy: 'hnsw',
    ef: 64,
    distance_computations: 93,
    selectivity: 1.0,
    index_micros: 67,
  },
  cached: false,
};

export const emptySearch: SearchResponse = {
  collection: 'larkspur',
  version: 1,
  hits: [],
  stats: {
    strategy: 'brute_force',
    ef: 64,
    distance_computations: 0,
    selectivity: 0.0,
    index_micros: 27,
  },
  cached: false,
};

const sources = [
  {
    chunk: 0,
    heading: 'Volume snapshots',
    id: 'volume-snapshots',
    n: 1,
    score: 0.5844372510910034,
    text: 'Larkspur takes an automatic snapshot of every block volume at 02:00 UTC each night. Automatic snapshots are kept for 35 days. Manual snapshots are kept until they are deleted.',
    title: 'Volume snapshots',
  },
  {
    chunk: 1,
    heading: 'Copies',
    id: 'volume-snapshots',
    n: 2,
    score: 0.2985656261444092,
    text: 'Snapshots are incremental: only blocks that changed since the previous snapshot are stored. A snapshot can be copied to another region for disaster recovery.',
    title: 'Volume snapshots',
  },
];

export const retrieval: RetrievalEvent = { min_support: 0.5, sources, support: 1.0, version: 1 };

export const sentence = { citations: [1], text: 'Automatic snapshots are kept for 35 days. [1]' };

export const done: AskResponse = {
  question: 'How long are automatic snapshots kept?',
  answer: 'Automatic snapshots are kept for 35 days [1].',
  refused: false,
  reason: null,
  support: 1.0,
  min_support: 0.5,
  generator: 'extractive-stand-in',
  citations: [
    {
      n: 1,
      id: 'volume-snapshots',
      chunk: 0,
      title: 'Volume snapshots',
      heading: 'Volume snapshots',
      snippet: sources[0]?.text ?? '',
    },
  ],
  sources,
  sentences: [{ text: 'Automatic snapshots are kept for 35 days.', citations: [1], valid: true }],
  dropped_sentences: 0,
  version: 1,
  cached: false,
};

export const refused: AskResponse = {
  ...done,
  question: 'What is the capital of Peru?',
  answer: 'I cannot answer that from the documents in this collection.',
  refused: true,
  reason: 'support -0.000 is below min_support 0.50',
  support: -0.0,
  citations: [],
  sentences: [],
};

/** Formats events as a text/event-stream body. */
export function sseBody(events: [string, unknown][]): string {
  return events
    .map(([event, data]) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`)
    .join('');
}
