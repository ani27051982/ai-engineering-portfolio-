// Author: Animesh Kumar Dubey

// Package store defines the storage interface that both the in-memory store
// (memstore) and the PostgreSQL + pgvector store (pgstore) implement. The service,
// the Kafka worker and the evaluation only see this interface, and the shared
// conformance suite in storetest runs against both.
package store

import (
	"context"
	"errors"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
)

// ErrUnavailable marks an error of the store itself (it is starting, shutting
// down, full, read only or out of connections), which no property of the document
// causes: the same call succeeds once the store is back.
var ErrUnavailable = errors.New("store unavailable")

// PutOutcome says what PutDocument did.
type PutOutcome string

// PutDocument outcomes.
const (
	// Created: a new document, waiting to be indexed.
	Created PutOutcome = "created"
	// Updated: new content (or a retry of content that was never indexed),
	// waiting to be indexed. The previous chunks stay searchable until then.
	Updated PutOutcome = "updated"
	// Unchanged: the same content is already indexed; nothing to index. A different
	// source is still stored, as it is not part of the content hash.
	Unchanged PutOutcome = "unchanged"
)

// NeedsIndexing reports whether the outcome requires chunking and embedding.
func (o PutOutcome) NeedsIndexing() bool { return o != Unchanged }

// IndexResult is returned by ReplaceChunks.
type IndexResult struct {
	Revision int64
	Chunks   int
}

// TermStats are document frequencies for the support gate.
type TermStats struct {
	N  int            // number of chunks of the tenant
	DF map[string]int // chunks containing each term
}

// Stats summarise one tenant's knowledge base.
type Stats struct {
	Documents int            `json:"documents"`
	Chunks    int            `json:"chunks"`
	ByStatus  map[string]int `json:"by_status"`
	Revision  int64          `json:"revision"`
}

// Store is the system of record for documents and chunks, and the search backend.
//
// Every method is scoped to one tenant; no method can read another tenant's data.
type Store interface {
	// Kind is "memory" or "postgres".
	Kind() string
	// ID identifies this store's content history. Revisions of two stores with
	// different ids are unrelated, so nothing cached for one is valid for the other.
	ID(ctx context.Context) (string, error)

	// PutDocument stores a document's content (status queued unless Unchanged)
	// and reports whether it needs indexing. Idempotent by content hash.
	PutDocument(ctx context.Context, doc domain.Document) (PutOutcome, domain.Document, error)
	GetDocument(ctx context.Context, tenant, id string) (domain.Document, error)
	ListDocuments(ctx context.Context, tenant string) ([]domain.Document, error)
	// DeleteDocument removes a document and its chunks and bumps the revision.
	DeleteDocument(ctx context.Context, tenant, id string) (int64, error)

	// ReplaceChunks atomically swaps a document's chunks, marks it indexed with
	// the embedder name and bumps the tenant's revision. It returns ErrStale if
	// the document's content hash is no longer contentHash, and ErrNotFound if
	// the document is gone.
	ReplaceChunks(ctx context.Context, tenant, docID, contentHash, embedder string, chunks []domain.Chunk) (IndexResult, error)
	// MarkFailed records an indexing failure for the given content hash. A document
	// that is already indexed with that content stays indexed.
	MarkFailed(ctx context.Context, tenant, docID, contentHash, reason string) error
	// ClaimQueued returns up to limit documents (without bodies) of any tenant that
	// have been queued for at least age, oldest first, and restarts their age, so
	// two callers never get the same document within one age.
	ClaimQueued(ctx context.Context, age time.Duration, limit int) ([]domain.Document, error)

	// Revision is the tenant's corpus revision; every index or delete bumps it.
	Revision(ctx context.Context, tenant string) (int64, error)
	Stats(ctx context.Context, tenant string) (Stats, error)

	// KeywordSearch ranks chunks by full-text relevance to query.
	KeywordSearch(ctx context.Context, tenant, query string, k int, f domain.Filter) ([]domain.Hit, error)
	// VectorSearch ranks chunks by cosine similarity to vec.
	VectorSearch(ctx context.Context, tenant string, vec []float32, k int, f domain.Filter) ([]domain.Hit, error)
	// TermStats returns document frequencies of terms (textproc tokens) over chunks.
	TermStats(ctx context.Context, tenant string, terms []string) (TermStats, error)
	// Chunk returns one chunk with its embedding.
	Chunk(ctx context.Context, tenant, docID string, ord int) (domain.Chunk, error)

	// EnsureEmbedder checks (and on an empty index, records) the embedder that
	// built the stored vectors. It returns ErrDimension on a mismatch.
	EnsureEmbedder(ctx context.Context, name string, dim int) error

	Ping(ctx context.Context) error
	Close()
}
