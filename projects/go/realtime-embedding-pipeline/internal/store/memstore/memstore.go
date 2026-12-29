// Author: Animesh Kumar Dubey

// Package memstore is the in-process store: maps under one lock, exact cosine
// search, and an optional JSON snapshot so that separate CLI commands
// (replay, then search) can share an index without a database.
package memstore

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store"
)

type row struct {
	Entity  domain.Entity         `json:"entity"`
	Vector  []float32             `json:"vector,omitempty"`
	Chunks  []domain.Chunk        `json:"chunks,omitempty"`
	Vectors [][]float32           `json:"vectors,omitempty"`
	History []domain.VersionEntry `json:"history"`
	// Pending are the writes whose announcement is not confirmed yet.
	Pending []domain.Announcement `json:"pending,omitempty"`
}

type state struct {
	Rows        map[string]*row     `json:"rows"` // tenant/entity -> row
	DeadLetters []domain.DeadLetter `json:"dead_letters"`
	Embedder    string              `json:"embedder"`
	Dim         int                 `json:"dim"`
	NextDLID    int64               `json:"next_dl_id"`
}

// Store is the in-memory store.
type Store struct {
	mu  sync.RWMutex
	st  state
	Now func() time.Time
}

// New returns an empty store.
func New() *Store {
	return &Store{st: state{Rows: map[string]*row{}}, Now: time.Now}
}

var _ store.Store = (*Store)(nil)

// Kind implements store.Store.
func (s *Store) Kind() string { return "memory" }

// CheckEmbedder implements store.Store.
func (s *Store) CheckEmbedder(_ context.Context, name string, dim int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.st.Embedder == "" || len(s.st.Rows) == 0 {
		s.st.Embedder, s.st.Dim = name, dim
		return nil
	}
	if s.st.Embedder != name || s.st.Dim != dim {
		return fmt.Errorf("memstore: the index was built with %s (%d dimensions), not %s (%d); start from an empty index",
			s.st.Embedder, s.st.Dim, name, dim)
	}
	return nil
}

// Apply implements store.Store.
func (s *Store) Apply(_ context.Context, rec domain.IndexRecord) (domain.ApplyResult, error) {
	if rec.TenantID == "" || rec.EntityID == "" || rec.Version < 1 {
		return domain.ApplyResult{}, retry.Permanent(errors.New("memstore: record without tenant, entity id or version"))
	}
	if !rec.Deleted() && len(rec.Chunks) != len(rec.Vectors) {
		return domain.ApplyResult{}, retry.Permanent(fmt.Errorf("memstore: %d chunks but %d vectors", len(rec.Chunks), len(rec.Vectors)))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := domain.Key(rec.TenantID, rec.EntityID)
	r := s.st.Rows[key]
	var prev int64
	if r != nil {
		prev = r.Entity.Version
		if prev >= rec.Version {
			return domain.ApplyResult{Applied: false, Previous: prev}, nil
		}
	} else {
		r = &row{}
		s.st.Rows[key] = r
	}
	now := s.Now().UTC()
	if rec.Deleted() {
		r.Entity.TenantID, r.Entity.EntityID, r.Entity.Kind = rec.TenantID, rec.EntityID, rec.Kind
		r.Entity.Version, r.Entity.Deleted = rec.Version, true
		r.eraseDeleted()
		r.Entity.SourceTime, r.Entity.IndexedAt = rec.SourceTime, now
		r.Vector, r.Chunks, r.Vectors = nil, nil, nil
	} else {
		st := rec.State
		r.Entity = domain.Entity{TenantID: rec.TenantID, EntityID: rec.EntityID, Kind: rec.Kind, Version: rec.Version,
			Title: st.Title, Body: st.Body, Product: st.Product, Status: st.Status, Priority: st.Priority, Channel: st.Channel,
			Tags: slices.Clone(st.Tags), Category: rec.Enrichment.Category, Sentiment: rec.Enrichment.Sentiment,
			Summary: rec.Enrichment.Summary, EnrichmentSource: rec.Enrichment.Source, EnrichmentModel: rec.Enrichment.Model,
			PII: rec.Enrichment.PII, ContentHash: rec.ContentHash, ChunkCount: len(rec.Chunks), Embedder: rec.Embedder,
			CreatedAt: st.CreatedAt, UpdatedAt: st.UpdatedAt, SourceTime: rec.SourceTime, IndexedAt: now}
		r.Vector = slices.Clone(rec.EntityVector)
		r.Chunks = slices.Clone(rec.Chunks)
		r.Vectors = slices.Clone(rec.Vectors)
	}
	r.History = append(r.History, domain.VersionEntry{Version: rec.Version, Op: rec.Op, Title: r.Entity.Title,
		Status: r.Entity.Status, Category: r.Entity.Category, Sentiment: r.Entity.Sentiment, Summary: r.Entity.Summary,
		ContentHash: r.Entity.ContentHash, EventID: rec.EventID, SourceTime: rec.SourceTime, AppliedAt: now,
		LagMS: now.Sub(rec.SourceTime).Milliseconds()})
	r.Pending = append(r.Pending, rec.Announcement(now))
	return domain.ApplyResult{Applied: true, Previous: prev}, nil
}

// eraseDeleted removes the text of a deleted entity and of its earlier versions.
func (r *row) eraseDeleted() {
	r.Entity.EraseText()
	for i := range r.History {
		r.History[i].Title, r.History[i].Summary = "", ""
	}
}

// Unannounced implements store.Store.
func (s *Store) Unannounced(_ context.Context, tenant, id string) ([]domain.Announcement, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if r := s.st.Rows[domain.Key(tenant, id)]; r != nil {
		return slices.Clone(r.Pending), nil
	}
	return nil, nil
}

// Announced implements store.Store.
func (s *Store) Announced(_ context.Context, as ...domain.Announcement) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range as {
		if r := s.st.Rows[domain.Key(a.TenantID, a.EntityID)]; r != nil {
			r.Pending = slices.DeleteFunc(r.Pending, func(p domain.Announcement) bool { return p.Version <= a.Version })
		}
	}
	return nil
}

// Version implements store.Store.
func (s *Store) Version(_ context.Context, tenant, id string) (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if r := s.st.Rows[domain.Key(tenant, id)]; r != nil {
		return r.Entity.Version, nil
	}
	return 0, nil
}

// Get implements store.Store.
func (s *Store) Get(_ context.Context, tenant, id string) (domain.Entity, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r := s.st.Rows[domain.Key(tenant, id)]
	if r == nil {
		return domain.Entity{}, domain.ErrNotFound
	}
	e := r.Entity
	e.Tags = slices.Clone(e.Tags)
	return e, nil
}

// EntityVector implements store.Store.
func (s *Store) EntityVector(_ context.Context, tenant, id string) ([]float32, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r := s.st.Rows[domain.Key(tenant, id)]
	if r == nil || r.Entity.Deleted || r.Vector == nil {
		return nil, domain.ErrNotFound
	}
	return slices.Clone(r.Vector), nil
}

// History implements store.Store (newest first).
func (s *Store) History(_ context.Context, tenant, id string, limit int) ([]domain.VersionEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r := s.st.Rows[domain.Key(tenant, id)]
	if r == nil {
		return nil, domain.ErrNotFound
	}
	out := slices.Clone(r.History)
	slices.Reverse(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// List implements store.Store (newest updated first).
func (s *Store) List(_ context.Context, tenant string, q domain.ListQuery) ([]domain.Entity, int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var all []domain.Entity
	for _, r := range s.st.Rows {
		e := r.Entity
		if e.TenantID != tenant || (q.Kind != "" && e.Kind != q.Kind) || (e.Deleted && !q.IncludeDeleted) {
			continue
		}
		all = append(all, e)
	}
	slices.SortFunc(all, func(a, b domain.Entity) int {
		if c := b.UpdatedAt.Compare(a.UpdatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.EntityID, b.EntityID)
	})
	total := len(all)
	lo := min(max(q.Offset, 0), total)
	hi := total
	if q.Limit > 0 {
		hi = min(lo+q.Limit, total)
	}
	return all[lo:hi], total, nil
}

func hitOf(e domain.Entity, score float64, ord int, text string) domain.Hit {
	return domain.Hit{EntityID: e.EntityID, Kind: e.Kind, Title: e.Title, Category: e.Category, Sentiment: e.Sentiment,
		Status: e.Status, Summary: e.Summary, Version: e.Version, UpdatedAt: e.UpdatedAt, Score: score, ChunkOrd: ord,
		Snippet: store.Snippet(text)}
}

func sortHits(hits []domain.Hit) {
	slices.SortFunc(hits, func(a, b domain.Hit) int {
		if c := cmp.Compare(b.Score, a.Score); c != 0 {
			return c
		}
		return cmp.Compare(a.EntityID, b.EntityID)
	})
}

// SearchChunks implements store.Store with an exact scan.
func (s *Store) SearchChunks(_ context.Context, tenant string, vec []float32, f domain.Filter, k, candidates int) ([]domain.Hit, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	type cand struct {
		r     *row
		ord   int
		score float64
	}
	var cs []cand
	for _, r := range s.st.Rows {
		if r.Entity.TenantID != tenant || !f.Matches(r.Entity) {
			continue
		}
		for i, v := range r.Vectors {
			cs = append(cs, cand{r, i, embed.Cosine(vec, v)})
		}
	}
	slices.SortFunc(cs, func(a, b cand) int {
		if c := cmp.Compare(b.score, a.score); c != 0 {
			return c
		}
		if c := cmp.Compare(a.r.Entity.EntityID, b.r.Entity.EntityID); c != 0 {
			return c
		}
		return a.ord - b.ord
	})
	if candidates > 0 && len(cs) > candidates {
		cs = cs[:candidates]
	}
	seen := map[string]bool{}
	var hits []domain.Hit
	for _, c := range cs {
		if seen[c.r.Entity.EntityID] {
			continue
		}
		seen[c.r.Entity.EntityID] = true
		hits = append(hits, hitOf(c.r.Entity, c.score, c.ord, c.r.Chunks[c.ord].Text))
		if len(hits) == k {
			break
		}
	}
	return hits, nil
}

// SearchEntities implements store.Store with an exact scan.
func (s *Store) SearchEntities(_ context.Context, tenant string, vec []float32, f domain.Filter, k int) ([]domain.Hit, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var hits []domain.Hit
	for _, r := range s.st.Rows {
		if r.Entity.TenantID != tenant || r.Vector == nil || !f.Matches(r.Entity) {
			continue
		}
		text := r.Entity.Summary
		if len(r.Chunks) > 0 {
			text = r.Chunks[0].Text
		}
		hits = append(hits, hitOf(r.Entity, embed.Cosine(vec, r.Vector), 0, text))
	}
	sortHits(hits)
	if len(hits) > k {
		hits = hits[:k]
	}
	return hits, nil
}

// AddDeadLetter implements store.Store.
func (s *Store) AddDeadLetter(_ context.Context, dl domain.DeadLetter) error {
	dl = store.CleanDeadLetter(dl)
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, d := range s.st.DeadLetters {
		if d.Topic == dl.Topic && d.Partition == dl.Partition && d.Offset == dl.Offset {
			dl.ID = d.ID
			s.st.DeadLetters[i] = dl
			return nil
		}
	}
	s.st.NextDLID++
	dl.ID = s.st.NextDLID
	if dl.FailedAt.IsZero() {
		dl.FailedAt = s.Now().UTC()
	}
	s.st.DeadLetters = append(s.st.DeadLetters, dl)
	return nil
}

// DeadLetters implements store.Store.
func (s *Store) DeadLetters(_ context.Context, tenant string, withUnattributed bool, limit int) ([]domain.DeadLetter, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []domain.DeadLetter
	for i := len(s.st.DeadLetters) - 1; i >= 0; i-- {
		d := s.st.DeadLetters[i]
		if d.TenantID == tenant || (withUnattributed && d.TenantID == "") {
			out = append(out, d)
		}
		if limit > 0 && len(out) == limit {
			break
		}
	}
	return out, nil
}

// Stats implements store.Store.
func (s *Store) Stats(_ context.Context, tenant string) (domain.StoreStats, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var st domain.StoreStats
	for _, r := range s.st.Rows {
		if r.Entity.TenantID != tenant {
			continue
		}
		st.Versions += int64(len(r.History))
		switch {
		case r.Entity.Deleted:
			st.Deleted++
		case r.Entity.Kind == domain.KindTicket:
			st.Tickets++
		default:
			st.Articles++
		}
		st.Chunks += int64(len(r.Chunks))
	}
	for _, d := range s.st.DeadLetters {
		if d.TenantID == tenant {
			st.DeadLetters++
		}
	}
	return st, nil
}

// Ping implements store.Store.
func (s *Store) Ping(context.Context) error { return nil }

// Close implements store.Store.
func (s *Store) Close() {}

// Save writes the store to path as JSON (atomically, through a temporary file).
func (s *Store) Save(path string) error {
	s.mu.RLock()
	data, err := json.Marshal(s.st)
	s.mu.RUnlock()
	if err != nil {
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

// Load reads a snapshot written by Save. A missing file leaves the store empty.
func (s *Store) Load(path string) error {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var st state
	if err := json.Unmarshal(data, &st); err != nil {
		return fmt.Errorf("memstore: snapshot %s: %w", path, err)
	}
	if st.Rows == nil {
		st.Rows = map[string]*row{}
	}
	for _, r := range st.Rows { // a snapshot of an earlier version kept the text of what was deleted
		if r.Entity.Deleted {
			r.Entity.EraseText()
		}
		erased := false
		for i := len(r.History) - 1; i >= 0; i-- {
			if erased = erased || r.History[i].Op == domain.OpDelete; erased {
				r.History[i].Title, r.History[i].Summary = "", ""
			}
		}
	}
	s.mu.Lock()
	s.st = st
	s.mu.Unlock()
	return nil
}
