// Tests for the in-memory store: conformance suite and snapshot saving and
// loading.
//
// Author: Animesh Kumar Dubey

package memstore

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store/storetest"
)

func TestConformance(t *testing.T) {
	storetest.Run(t, func(*testing.T) store.Store { return New() })
}

func TestSnapshotRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := New()
	d := storetest.Doc("acme", "travel", "Business travel", "## Hotels\n\nHotel costs are capped at 180 EUR per night.", map[string]string{"category": "policy"})
	storetest.Index(t, s, d)
	path := filepath.Join(t.TempDir(), "snap.json")
	if err := s.Save(path); err != nil {
		t.Fatal(err)
	}

	r := New()
	if err := r.Load(path); err != nil {
		t.Fatal(err)
	}
	got, err := r.GetDocument(ctx, "acme", "travel")
	if err != nil || got.ContentHash != d.ContentHash || got.Status != domain.StatusIndexed {
		t.Fatalf("loaded doc %+v %v", got, err)
	}
	if rev, _ := r.Revision(ctx, "acme"); rev != 1 {
		t.Fatalf("revision = %d", rev)
	}
	c, err := r.Chunk(ctx, "acme", "travel", 0)
	if err != nil || len(c.Embedding) != storetest.Dim {
		t.Fatalf("chunk after load: %v dim %d", err, len(c.Embedding))
	}
	hits, _ := r.VectorSearch(ctx, "acme", c.Embedding, 1, domain.Filter{})
	if len(hits) != 1 || hits[0].Score < 0.999 {
		t.Fatalf("vector search after load: %v", hits)
	}
	// The embedder identity survives too.
	if err := r.EnsureEmbedder(ctx, "something-else", 7); err == nil {
		t.Fatal("loaded store accepted a different embedder")
	}
}

func TestLoadMissingFileIsEmpty(t *testing.T) {
	s := New()
	if err := s.Load(filepath.Join(t.TempDir(), "absent.json")); err != nil {
		t.Fatalf("missing snapshot: %v", err)
	}
}

func TestLoadRejectsCorruptSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(path, []byte(`{"version": 99}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := New().Load(path); err == nil {
		t.Fatal("unknown snapshot version accepted")
	}
}

func TestSaveFailsUnderAFile(t *testing.T) {
	s := New()
	defer s.Close()
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(filepath.Join(file, "kb.json")); err == nil {
		t.Fatal("save under a file")
	}
}
