// Author: Animesh Kumar Dubey

// Payloads recorded from the FastAPI service (docqa/api.py) with the offline stand-ins:
// the five sample documents ingested synchronously, and an upload through the Kafka path on
// the in-memory broker the backend tests use (queued, then ingested or failed by the worker).
import type {
  Answer,
  DocumentEntry,
  Health,
  IngestJob,
  IngestResult,
  SearchResponse,
} from '../api/types';

export const health: Health = {
  status: 'ok',
  documents: 5,
  chunks: 38,
  store: 'sqlite',
  ask_mode: 'hybrid',
  embedder: 'hashing-stand-in-1024',
  generator: 'extractive-stand-in',
  modes: ['bm25', 'vector', 'hybrid'],
  cache: null,
  ingest_mode: 'sync',
  events: {
    kafka: false,
    uploads: null,
    analytics: null,
  },
};

export const healthKafka: Health = {
  status: 'ok',
  documents: 0,
  chunks: 0,
  store: 'sqlite',
  ask_mode: 'hybrid',
  embedder: 'hashing-stand-in-1024',
  generator: 'extractive-stand-in',
  modes: ['bm25', 'vector', 'hybrid'],
  cache: null,
  ingest_mode: 'kafka',
  ingest_jobs: {
    queued: 1,
    ingested: 0,
    failed: 0,
  },
  events: {
    kafka: true,
    uploads: {
      published: 1,
      failed: 0,
    },
    analytics: {
      enqueued: 0,
      delivered: 0,
      delivery_failed: 0,
      dropped_buffer_full: 0,
      dropped_invalid: 0,
      errors: 0,
      in_buffer: 0,
    },
  },
};

export const documents: DocumentEntry[] = [
  {
    id: '783d81be6441fbb4',
    slug: 'employee-handbook',
    title: 'Employee Handbook',
    source: 'employee-handbook.pdf',
    content_type: 'application/pdf',
    sha256: '783d81be6441fbb481f4438286d8d9a6c7e854254ffa04c636f5891ed611856c',
    pages: 4,
    chunks: 11,
    created_at: '2026-12-16T10:29:23+00:00',
    status: 'ingested',
  },
  {
    id: '91058b2ae0314219',
    slug: 'it-security-policy',
    title: 'IT Security Policy',
    source: 'it-security-policy.pdf',
    content_type: 'application/pdf',
    sha256: '91058b2ae03142199a88e10d2d495cda08a712bcfa2503bb3d1dcfb1faa14049',
    pages: 4,
    chunks: 8,
    created_at: '2026-12-16T10:29:23+00:00',
    status: 'ingested',
  },
  {
    id: 'e189a07b1b1a7099',
    slug: 'office-guide',
    title: 'Alder Falls Office Guide',
    source: 'office-guide.md',
    content_type: 'text/markdown',
    sha256: 'e189a07b1b1a709917ad09bab051f82df610cfd9191e66c48364a738b19003dc',
    pages: 1,
    chunks: 2,
    created_at: '2026-12-16T10:29:23+00:00',
    status: 'ingested',
  },
  {
    id: 'c3153854755f37c8',
    slug: 'product-warranty-guide',
    title: 'Product Warranty Guide',
    source: 'product-warranty-guide.pdf',
    content_type: 'application/pdf',
    sha256: 'c3153854755f37c86a7349cb1d25ff3d0820c86b6dc95876aa9122e0b5409b68',
    pages: 4,
    chunks: 8,
    created_at: '2026-12-16T10:29:23+00:00',
    status: 'ingested',
  },
  {
    id: 'e4205707296ea8de',
    slug: 'travel-expense-policy',
    title: 'Travel and Expense Policy',
    source: 'travel-expense-policy.pdf',
    content_type: 'application/pdf',
    sha256: 'e4205707296ea8de2123f9153628d9a752bed19498cceb20d58f26d10c7e7559',
    pages: 4,
    chunks: 9,
    created_at: '2026-12-16T10:29:23+00:00',
    status: 'ingested',
  },
];

export const answer: Answer = {
  question: 'How many days of annual leave do full-time employees get?',
  answer:
    'Full-time employees receive 27 days of paid annual leave per calendar year, in addition to public holidays [1].',
  refused: false,
  reason: null,
  support: 1.0,
  generator: 'extractive-stand-in',
  mode: 'hybrid',
  sentences: [
    {
      text: 'Full-time employees receive 27 days of paid annual leave per calendar year, in addition to public holidays.',
      citations: [1],
      valid: true,
      issue: null,
    },
  ],
  dropped_sentences: [],
  citations: [
    {
      n: 1,
      doc_id: '783d81be6441fbb4',
      title: 'Employee Handbook',
      page: 3,
      chunk_id: 7,
      snippet:
        'Full-time employees receive 27 days of paid annual leave per calendar year, in addition to public holidays.',
    },
  ],
  sources: [
    {
      n: 1,
      chunk_id: 7,
      doc_id: '783d81be6441fbb4',
      title: 'Employee Handbook',
      page: 3,
      start: 0,
      end: 643,
      score: 0.032787,
      bm25: {
        rank: 1,
        score: 13.2881,
      },
      vector: {
        rank: 1,
        score: 0.4334,
      },
    },
    {
      n: 2,
      chunk_id: 8,
      doc_id: '783d81be6441fbb4',
      title: 'Employee Handbook',
      page: 3,
      start: 574,
      end: 1277,
      score: 0.032258,
      bm25: {
        rank: 2,
        score: 11.6634,
      },
      vector: {
        rank: 2,
        score: 0.3338,
      },
    },
    {
      n: 3,
      chunk_id: 11,
      doc_id: '783d81be6441fbb4',
      title: 'Employee Handbook',
      page: 4,
      start: 607,
      end: 1241,
      score: 0.031498,
      bm25: {
        rank: 3,
        score: 7.8191,
      },
      vector: {
        rank: 4,
        score: 0.2489,
      },
    },
  ],
};

export const refusal: Answer = {
  question: 'What is the capital of Mars?',
  answer: 'Not found in the documents.',
  refused: true,
  reason: 'support 0.000 is below MIN_SUPPORT 0.45',
  support: 0.0,
  generator: 'extractive-stand-in',
  mode: 'hybrid',
  sentences: [],
  dropped_sentences: [],
  citations: [],
  sources: [
    {
      n: 1,
      chunk_id: 26,
      doc_id: 'c3153854755f37c8',
      title: 'Product Warranty Guide',
      page: 3,
      start: 0,
      end: 617,
      score: 0.016393,
      bm25: null,
      vector: {
        rank: 1,
        score: 0.1796,
      },
    },
    {
      n: 2,
      chunk_id: 36,
      doc_id: 'e4205707296ea8de',
      title: 'Travel and Expense Policy',
      page: 3,
      start: 591,
      end: 1113,
      score: 0.016129,
      bm25: null,
      vector: {
        rank: 2,
        score: 0.1631,
      },
    },
  ],
};

export const searchResponse: SearchResponse = {
  query: 'annual leave',
  mode: 'bm25',
  results: [
    {
      chunk_id: 7,
      doc_id: '783d81be6441fbb4',
      title: 'Employee Handbook',
      page: 3,
      start: 0,
      end: 643,
      score: 7.017314,
      bm25: {
        rank: 1,
        score: 7.0173,
      },
      vector: null,
      text: 'Annual leave\n\nFull-time employees receive 27 days of paid annual leave per calendar year, in addition to public holidays. Part-time employees receive leave in proportion to their contracted hours. Leave requests are submitted in the HR system and should be made at least two weeks in advance for absences longer than three days. Up to five unused leave days can be carried over into the next year. Ca',
    },
    {
      chunk_id: 11,
      doc_id: '783d81be6441fbb4',
      title: 'Employee Handbook',
      page: 4,
      start: 607,
      end: 1241,
      score: 6.147143,
      bm25: {
        rank: 2,
        score: 6.1471,
      },
      vector: null,
      text: 'Unused budget does not carry over. Requests above the annual budget can be approved by the department head when the training is required for the role.\n\nPerformance reviews\n\nPerformance reviews take place twice a year, in June and in December. Salary adjustments are decided once a year after the December review and take effect from 1 February.\n\nLeaving the company\n\nAfter probation, the notice perio',
    },
  ],
};

export const uploaded: IngestResult = {
  created: true,
  replaced: null,
  id: '331bde37121e7ce9',
  slug: 'calibration-lab-rules',
  title: 'Calibration Laboratory Rules',
  source: 'calibration-lab-rules.md',
  content_type: 'text/markdown',
  sha256: '331bde37121e7ce9fb92bb53a546bbb951b1e2d7412b02cf9c76769826bf8c5d',
  pages: 1,
  chunks: 1,
  created_at: '2026-12-16T10:29:23+00:00',
};

export const uploadedAgain: IngestResult = {
  created: false,
  replaced: null,
  id: '331bde37121e7ce9',
  slug: 'calibration-lab-rules',
  title: 'Calibration Laboratory Rules',
  source: 'calibration-lab-rules.md',
  content_type: 'text/markdown',
  sha256: '331bde37121e7ce9fb92bb53a546bbb951b1e2d7412b02cf9c76769826bf8c5d',
  pages: 1,
  chunks: 1,
  created_at: '2026-12-16T10:29:23+00:00',
};

export const queuedJob: IngestJob = {
  id: '91058b2ae0314219',
  sha256: '91058b2ae03142199a88e10d2d495cda08a712bcfa2503bb3d1dcfb1faa14049',
  source: 'it-security-policy.pdf',
  status: 'queued',
  attempts: 0,
  error: null,
  correlation_id: '84e41412aa624b36bb56844df0c0aa30',
  created_at: '2026-12-16T10:29:23+00:00',
  updated_at: '2026-12-16T10:29:23+00:00',
  event: {
    topic: 'docqa.document.uploaded',
    partition: 1,
    offset: 0,
  },
};

export const ingestedAfterQueue: DocumentEntry = {
  id: '91058b2ae0314219',
  slug: 'it-security-policy',
  title: 'IT Security Policy',
  source: 'it-security-policy.pdf',
  content_type: 'application/pdf',
  sha256: '91058b2ae03142199a88e10d2d495cda08a712bcfa2503bb3d1dcfb1faa14049',
  pages: 4,
  chunks: 8,
  created_at: '2026-12-16T10:29:23+00:00',
  status: 'ingested',
};

export const failedJob: IngestJob = {
  id: 'eca63d7a72833c49',
  sha256: 'eca63d7a72833c49336b150e9a442c6cf6e0024fa8a29344e638da878f2f9e9e',
  source: 'broken.pdf',
  status: 'failed',
  attempts: 1,
  error: 'IngestError: cannot read PDF: Stream has ended unexpectedly',
  correlation_id: '2f2adf8237e645548e79df9d637c1798',
  created_at: '2026-12-16T10:29:23+00:00',
  updated_at: '2026-12-16T10:29:23+00:00',
};
