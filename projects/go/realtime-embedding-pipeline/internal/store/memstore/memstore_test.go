// Tests for the in-memory store: the shared conformance suite and saving and
// loading a snapshot.
//
// Author: Animesh Kumar Dubey

package memstore

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/storetest"
)

func TestConformance(t *testing.T) {
	storetest.Run(t, func(*testing.T) store.Store { return New() })
}

func TestSnapshotRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := New()
	r := storetest.Rec(t, "demo", "TCK-000001", domain.KindTicket, 1, "Card charged twice", "Charged twice for the renewal.", "billing", "negative", storetest.Del("", "", "", 1).SourceTime)
	if _, err := s.Apply(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := s.CheckEmbedder(ctx, r.Embedder, 384); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "index.json")
	if err := s.Save(path); err != nil {
		t.Fatal(err)
	}
	l := New()
	if err := l.Load(path); err != nil {
		t.Fatal(err)
	}
	e, err := l.Get(ctx, "demo", "TCK-000001")
	if err != nil || e.Title != "Card charged twice" {
		t.Fatalf("%+v %v", e, err)
	}
	hits, _ := l.SearchChunks(ctx, "demo", r.Vectors[0], domain.Filter{}, 1, 10)
	if len(hits) != 1 || hits[0].Score < 0.99 {
		t.Fatalf("vectors lost: %+v", hits)
	}
	if err := l.CheckEmbedder(ctx, "other", 384); err == nil {
		t.Fatal("embedder not kept in the snapshot")
	}
}
