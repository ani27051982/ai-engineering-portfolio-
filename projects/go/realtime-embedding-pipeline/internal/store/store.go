// Author: Animesh Kumar Dubey

// Package store is the system of record of the semantic index. Implementations:
// memstore (in process, exact cosine search, optional JSON snapshot) and
// pgstore (PostgreSQL with pgvector HNSW indexes). storetest holds the
// conformance suite both must pass.
package store

import (
	"context"
	"strings"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
)

// Store applies index records idempotently and answers the query API.
type Store interface {
	// Kind is "memory" or "postgres".
	Kind() string
	// CheckEmbedder records which embedder builds the index, and fails if the
	// stored vectors come from another one.
	CheckEmbedder(ctx context.Context, name string, dim int) error
	// Apply writes one entity version. It is idempotent by entity id and
	// version: a version at or below the stored one changes nothing and
	// returns Applied false. A delete leaves a tombstone that keeps the version
	// and erases the text of the entity and of its earlier versions. A record the
	// store can never accept is a permanent error (retry.IsPermanent); any other
	// error means the store is unavailable. An applied write stays in Unannounced
	// until Announced confirms it.
	Apply(ctx context.Context, rec domain.IndexRecord) (domain.ApplyResult, error)
	// Unannounced lists the entity's writes that were applied but not confirmed as
	// published, oldest first.
	Unannounced(ctx context.Context, tenant, entityID string) ([]domain.Announcement, error)
	// Announced confirms that the writes (and any older one of the same entity) are published.
	Announced(ctx context.Context, as ...domain.Announcement) error
	// Version returns the stored version of an entity (0 when unknown).
	Version(ctx context.Context, tenant, entityID string) (int64, error)
	Get(ctx context.Context, tenant, entityID string) (domain.Entity, error)
	EntityVector(ctx context.Context, tenant, entityID string) ([]float32, error)
	History(ctx context.Context, tenant, entityID string, limit int) ([]domain.VersionEntry, error)
	List(ctx context.Context, tenant string, q domain.ListQuery) ([]domain.Entity, int, error)
	// SearchChunks ranks chunks by cosine similarity to vec, considers the
	// best `candidates` chunks, and returns the best chunk of each of the top k entities.
	SearchChunks(ctx context.Context, tenant string, vec []float32, f domain.Filter, k, candidates int) ([]domain.Hit, error)
	// SearchEntities ranks whole entities by their entity vector.
	SearchEntities(ctx context.Context, tenant string, vec []float32, f domain.Filter, k int) ([]domain.Hit, error)
	// AddDeadLetter keeps a dead letter for the browser (idempotent by topic, partition and offset).
	AddDeadLetter(ctx context.Context, dl domain.DeadLetter) error
	// DeadLetters lists a tenant's dead letters, newest first, plus the
	// unattributed ones (no parseable tenant) when withUnattributed is set.
	DeadLetters(ctx context.Context, tenant string, withUnattributed bool, limit int) ([]domain.DeadLetter, error)
	Stats(ctx context.Context, tenant string) (domain.StoreStats, error)
	Ping(ctx context.Context) error
	Close()
}

// CleanDeadLetter makes a dead letter storable whatever the record held: a
// poison record can be binary, and PostgreSQL text takes neither invalid UTF-8
// nor NUL characters. Both become the replacement character.
func CleanDeadLetter(d domain.DeadLetter) domain.DeadLetter {
	for _, s := range []*string{&d.TenantID, &d.EntityID, &d.Topic, &d.Key, &d.Reason, &d.Stage, &d.ErrorType, &d.ErrorMessage, &d.Payload} {
		*s = cleanText(*s)
	}
	h := make(map[string]string, len(d.Headers))
	for k, v := range d.Headers {
		h[cleanText(k)] = cleanText(v)
	}
	d.Headers = h
	return d
}

func cleanText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "\uFFFD")
}

// Snippet is the text shown for a hit: the chunk, cut to 280 characters.
func Snippet(s string) string {
	r := []rune(s)
	if len(r) <= 280 {
		return s
	}
	return string(r[:277]) + "..."
}
