// Author: Animesh Kumar Dubey

// Package memstore is the in-memory Store: BM25 for keyword search and an exact
// cosine index for vectors, rebuilt per tenant when its revision changes. It is
// the offline default, and can save to and load from a JSON snapshot file so
// separate CLI runs (ingest, then ask) share a corpus without any server.
package memstore

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/index"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/textproc"
)

// Store is a concurrency safe in-memory store.Store.
type Store struct {
	id       string
	mu       sync.RWMutex
	tenants  map[string]*tenant
	embedder string
	dim      int
	// Now is the clock (tests replace it).
	Now func() time.Time
	// K1 and B are the BM25 parameters.
	K1, B float64
}

type tenant struct {
	docs     map[string]*domain.Document
	chunks   map[string][]domain.Chunk
	revision int64
	idx      *tenantIndex
}

type tenantIndex struct {
	revision int64
	chunks   []domain.Chunk
	bm25     *index.BM25
	flat     *index.Flat
}

var _ store.Store = (*Store)(nil)

// New returns an empty store. Its id is random and not part of the snapshot: two
// processes that load the same snapshot can take different content to the same
// revision number.
func New() *Store {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return &Store{id: "memory-" + hex.EncodeToString(b[:]), tenants: map[string]*tenant{}, Now: time.Now, K1: 1.2, B: 0.75}
}

// Kind implements store.Store.
func (s *Store) Kind() string { return "memory" }

// ID implements store.Store.
func (s *Store) ID(context.Context) (string, error) { return s.id, nil }

func (s *Store) tenant(id string) *tenant {
	t := s.tenants[id]
	if t == nil {
		t = &tenant{docs: map[string]*domain.Document{}, chunks: map[string][]domain.Chunk{}}
		s.tenants[id] = t
	}
	return t
}

// PutDocument implements store.Store.
func (s *Store) PutDocument(_ context.Context, doc domain.Document) (store.PutOutcome, domain.Document, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.tenant(doc.TenantID)
	now := s.Now().UTC()
	old, ok := t.docs[doc.ID]
	if ok && old.ContentHash == doc.ContentHash && old.Status == domain.StatusIndexed {
		if old.Source != doc.Source {
			old.Source, old.UpdatedAt = doc.Source, now
		}
		return store.Unchanged, copyDoc(old), nil
	}
	d := doc
	d.Metadata = maps.Clone(doc.Metadata)
	d.Status = domain.StatusQueued
	d.Error = ""
	d.UpdatedAt = now
	outcome := store.Created
	if ok {
		outcome = store.Updated
		d.CreatedAt = old.CreatedAt
		d.ChunkCount = old.ChunkCount
		d.Embedder = old.Embedder
		d.IndexedAt = old.IndexedAt
	} else {
		d.CreatedAt = now
		d.ChunkCount = 0
		d.IndexedAt = nil
	}
	t.docs[doc.ID] = &d
	return outcome, copyDoc(&d), nil
}

// GetDocument implements store.Store.
func (s *Store) GetDocument(_ context.Context, tenantID, id string) (domain.Document, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if t := s.tenants[tenantID]; t != nil {
		if d, ok := t.docs[id]; ok {
			return copyDoc(d), nil
		}
	}
	return domain.Document{}, domain.ErrNotFound
}

// ListDocuments implements store.Store; bodies are omitted.
func (s *Store) ListDocuments(_ context.Context, tenantID string) ([]domain.Document, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t := s.tenants[tenantID]
	if t == nil {
		return []domain.Document{}, nil
	}
	out := make([]domain.Document, 0, len(t.docs))
	for _, d := range t.docs {
		c := copyDoc(d)
		c.Body = ""
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b domain.Document) int { return cmp.Compare(a.ID, b.ID) })
	return out, nil
}

// DeleteDocument implements store.Store.
func (s *Store) DeleteDocument(_ context.Context, tenantID, id string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.tenants[tenantID]
	if t == nil || t.docs[id] == nil {
		return 0, domain.ErrNotFound
	}
	delete(t.docs, id)
	delete(t.chunks, id)
	t.revision++
	return t.revision, nil
}

// ReplaceChunks implements store.Store.
func (s *Store) ReplaceChunks(_ context.Context, tenantID, docID, contentHash, embedder string, chunks []domain.Chunk) (store.IndexResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.embedder != "" && s.embedder != embedder {
		return store.IndexResult{}, fmt.Errorf("%w: store holds %s vectors, got %s", domain.ErrDimension, s.embedder, embedder)
	}
	t := s.tenants[tenantID]
	if t == nil || t.docs[docID] == nil {
		return store.IndexResult{}, domain.ErrNotFound
	}
	d := t.docs[docID]
	if d.ContentHash != contentHash {
		return store.IndexResult{}, domain.ErrStale
	}
	if s.embedder == "" && len(chunks) > 0 {
		s.embedder, s.dim = embedder, len(chunks[0].Embedding)
	}
	cs := make([]domain.Chunk, len(chunks))
	for i, c := range chunks {
		if s.dim != 0 && len(c.Embedding) != s.dim {
			return store.IndexResult{}, fmt.Errorf("%w: chunk %d has %d dimensions, want %d", domain.ErrDimension, i, len(c.Embedding), s.dim)
		}
		c.TenantID, c.DocID = tenantID, docID
		c.Metadata = maps.Clone(d.Metadata)
		c.Title = d.Title
		c.HeadingPath = slices.Clone(c.HeadingPath)
		c.Embedding = slices.Clone(c.Embedding)
		cs[i] = c
	}
	t.chunks[docID] = cs
	now := s.Now().UTC()
	d.Status = domain.StatusIndexed
	d.Error = ""
	d.ChunkCount = len(cs)
	d.Embedder = embedder
	d.IndexedAt = &now
	d.UpdatedAt = now
	t.revision++
	return store.IndexResult{Revision: t.revision, Chunks: len(cs)}, nil
}

// MarkFailed implements store.Store.
func (s *Store) MarkFailed(_ context.Context, tenantID, docID, contentHash, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.tenants[tenantID]
	if t == nil || t.docs[docID] == nil {
		return domain.ErrNotFound
	}
	d := t.docs[docID]
	if d.ContentHash != contentHash {
		return domain.ErrStale
	}
	if d.Status == domain.StatusIndexed {
		return nil // another submission or delivery of the same content succeeded
	}
	d.Status = domain.StatusFailed
	d.Error = reason
	d.UpdatedAt = s.Now().UTC()
	return nil
}

// ClaimQueued implements store.Store.
func (s *Store) ClaimQueued(_ context.Context, age time.Duration, limit int) ([]domain.Document, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.Now().UTC()
	var due []*domain.Document
	for _, t := range s.tenants {
		for _, d := range t.docs {
			if d.Status == domain.StatusQueued && now.Sub(d.UpdatedAt) >= age {
				due = append(due, d)
			}
		}
	}
	slices.SortFunc(due, func(a, b *domain.Document) int {
		return cmp.Or(a.UpdatedAt.Compare(b.UpdatedAt), cmp.Compare(a.TenantID, b.TenantID), cmp.Compare(a.ID, b.ID))
	})
	if len(due) > limit {
		due = due[:limit]
	}
	out := make([]domain.Document, len(due))
	for i, d := range due {
		d.UpdatedAt = now
		out[i] = copyDoc(d)
		out[i].Body = ""
	}
	return out, nil
}

// Revision implements store.Store.
func (s *Store) Revision(_ context.Context, tenantID string) (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if t := s.tenants[tenantID]; t != nil {
		return t.revision, nil
	}
	return 0, nil
}

// Stats implements store.Store.
func (s *Store) Stats(_ context.Context, tenantID string) (store.Stats, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := store.Stats{ByStatus: map[string]int{}}
	t := s.tenants[tenantID]
	if t == nil {
		return st, nil
	}
	st.Documents = len(t.docs)
	st.Revision = t.revision
	for _, d := range t.docs {
		st.ByStatus[d.Status]++
	}
	for _, cs := range t.chunks {
		st.Chunks += len(cs)
	}
	return st, nil
}

// snapshotIndex returns the tenant's index for its current revision, rebuilding it if needed.
func (s *Store) snapshotIndex(tenantID string) *tenantIndex {
	s.mu.RLock()
	t := s.tenants[tenantID]
	if t == nil {
		s.mu.RUnlock()
		return &tenantIndex{bm25: index.NewBM25(nil, s.K1, s.B), flat: index.NewFlat(nil)}
	}
	if t.idx != nil && t.idx.revision == t.revision {
		idx := t.idx
		s.mu.RUnlock()
		return idx
	}
	s.mu.RUnlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	if t.idx != nil && t.idx.revision == t.revision {
		return t.idx
	}
	ids := slices.Sorted(maps.Keys(t.chunks))
	var all []domain.Chunk
	for _, id := range ids {
		all = append(all, t.chunks[id]...)
	}
	toks := make([][]string, len(all))
	vecs := make([][]float32, len(all))
	for i, c := range all {
		toks[i] = textproc.Tokens(c.IndexText())
		vecs[i] = c.Embedding
	}
	t.idx = &tenantIndex{revision: t.revision, chunks: all, bm25: index.NewBM25(toks, s.K1, s.B), flat: index.NewFlat(vecs)}
	return t.idx
}

func keepFn(idx *tenantIndex, f domain.Filter) func(int) bool {
	if len(f.Metadata) == 0 && len(f.DocIDs) == 0 {
		return nil
	}
	return func(pos int) bool { return f.Match(idx.chunks[pos]) }
}

// KeywordSearch implements store.Store with BM25.
func (s *Store) KeywordSearch(_ context.Context, tenantID, query string, k int, f domain.Filter) ([]domain.Hit, error) {
	idx := s.snapshotIndex(tenantID)
	res := idx.bm25.Search(textproc.Tokens(query), k, keepFn(idx, f))
	return toHits(idx, res, false), nil
}

// VectorSearch implements store.Store with exact cosine similarity.
func (s *Store) VectorSearch(_ context.Context, tenantID string, vec []float32, k int, f domain.Filter) ([]domain.Hit, error) {
	idx := s.snapshotIndex(tenantID)
	res := idx.flat.Search(vec, k, keepFn(idx, f))
	return toHits(idx, res, true), nil
}

func toHits(idx *tenantIndex, res []index.Scored, vector bool) []domain.Hit {
	hits := make([]domain.Hit, len(res))
	for i, r := range res {
		sig := &domain.Signal{Rank: i + 1, Score: r.Score}
		hits[i] = domain.Hit{Chunk: idx.chunks[r.Pos], Score: r.Score}
		if vector {
			hits[i].Vector = sig
		} else {
			hits[i].Keyword = sig
		}
	}
	return hits
}

// TermStats implements store.Store.
func (s *Store) TermStats(_ context.Context, tenantID string, terms []string) (store.TermStats, error) {
	idx := s.snapshotIndex(tenantID)
	ts := store.TermStats{N: idx.bm25.N(), DF: map[string]int{}}
	for _, t := range terms {
		ts.DF[t] = idx.bm25.DF(t)
	}
	return ts, nil
}

// Chunk implements store.Store.
func (s *Store) Chunk(_ context.Context, tenantID, docID string, ord int) (domain.Chunk, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if t := s.tenants[tenantID]; t != nil {
		cs := t.chunks[docID]
		if ord >= 0 && ord < len(cs) {
			return cs[ord], nil
		}
	}
	return domain.Chunk{}, domain.ErrNotFound
}

// EnsureEmbedder implements store.Store.
func (s *Store) EnsureEmbedder(_ context.Context, name string, dim int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.embedder == "" || s.embedder == name && s.dim == dim || s.chunkCount() == 0 {
		s.embedder, s.dim = name, dim
		return nil
	}
	return fmt.Errorf("%w: store holds %s vectors (%d dimensions), configured %s (%d); re-index the corpus",
		domain.ErrDimension, s.embedder, s.dim, name, dim)
}

func (s *Store) chunkCount() int {
	n := 0
	for _, t := range s.tenants {
		for _, cs := range t.chunks {
			n += len(cs)
		}
	}
	return n
}

// Ping implements store.Store.
func (s *Store) Ping(context.Context) error { return nil }

// Close implements store.Store.
func (s *Store) Close() {}

func copyDoc(d *domain.Document) domain.Document {
	c := *d
	c.Metadata = maps.Clone(d.Metadata)
	if d.IndexedAt != nil {
		t := *d.IndexedAt
		c.IndexedAt = &t
	}
	return c
}

// snapshot is the on-disk format.
type snapshot struct {
	Version  int                        `json:"version"`
	Embedder string                     `json:"embedder"`
	Dim      int                        `json:"dim"`
	Tenants  map[string]*snapshotTenant `json:"tenants"`
}

type snapshotTenant struct {
	Revision int64             `json:"revision"`
	Docs     []domain.Document `json:"documents"`
	Chunks   []snapshotChunk   `json:"chunks"`
}

type snapshotChunk struct {
	domain.Chunk
	Vector []float32 `json:"embedding"`
}

// Save writes the store to path atomically (temporary file, then rename).
func (s *Store) Save(path string) error {
	s.mu.RLock()
	snap := snapshot{Version: 1, Embedder: s.embedder, Dim: s.dim, Tenants: map[string]*snapshotTenant{}}
	for id, t := range s.tenants {
		st := &snapshotTenant{Revision: t.revision}
		for _, docID := range slices.Sorted(maps.Keys(t.docs)) {
			st.Docs = append(st.Docs, *t.docs[docID])
			for _, c := range t.chunks[docID] {
				st.Chunks = append(st.Chunks, snapshotChunk{Chunk: c, Vector: c.Embedding})
			}
		}
		snap.Tenants[id] = st
	}
	s.mu.RUnlock()
	data, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".snapshot-*")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// Load replaces the store's content with the snapshot at path. A missing file
// is not an error: the store stays empty.
func (s *Store) Load(path string) error {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("snapshot %s: %w", path, err)
	}
	if snap.Version != 1 {
		return fmt.Errorf("snapshot %s: unsupported version %d", path, snap.Version)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tenants = map[string]*tenant{}
	s.embedder, s.dim = snap.Embedder, snap.Dim
	for id, st := range snap.Tenants {
		t := s.tenant(id)
		t.revision = st.Revision
		for i := range st.Docs {
			d := st.Docs[i]
			t.docs[d.ID] = &d
		}
		for _, sc := range st.Chunks {
			c := sc.Chunk
			c.Embedding = sc.Vector
			t.chunks[c.DocID] = append(t.chunks[c.DocID], c)
		}
	}
	return nil
}
