//go:build integration

// Integration tests for the Postgres store: conformance, migrations, embedder
// retyping and concurrency.
//
// Author: Animesh Kumar Dubey

package pgstore

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/storetest"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/testenv"
)

func open(t *testing.T) *Store {
	t.Helper()
	s, err := Open(context.Background(), Options{URL: testenv.DatabaseURL(), Schema: testenv.Schema(t), MaxConns: 8, Migrate: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func TestConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store { return open(t) })
}

func TestMigrationsAreIdempotent(t *testing.T) {
	s := open(t)
	applied, err := s.Migrate(context.Background())
	if err != nil || len(applied) != 0 {
		t.Fatalf("second run applied %v (%v)", applied, err)
	}
	var n int
	if err := s.Pool.QueryRow(context.Background(), `SELECT count(*) FROM schema_migrations`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("schema_migrations rows %d (%v)", n, err)
	}
}

func TestEmptyIndexIsRetypedForAnotherEmbedder(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	if err := s.CheckEmbedder(ctx, "openai:text-embedding-3-small", 1536); err != nil {
		t.Fatal(err)
	}
	var mod int
	if err := s.Pool.QueryRow(ctx, `SELECT atttypmod FROM pg_attribute WHERE attrelid = 'entity_chunks'::regclass AND attname = 'embedding'`).Scan(&mod); err != nil || mod != 1536 {
		t.Fatalf("typmod %d (%v)", mod, err)
	}
	if err := s.CheckEmbedder(ctx, "hashing-stand-in-384", 384); err != nil {
		t.Fatalf("an empty index should be retyped back: %v", err)
	}
}

func TestConcurrentVersionsKeepTheNewest(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	base := time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC)
	for v := int64(1); v <= 8; v++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := storetest.Rec(t, "demo", "TCK-000777", domain.KindTicket, v, "Webhook signature", "Webhook signature fails, version update.", "integrations", "neutral", base.Add(time.Duration(v)*time.Minute))
			if _, err := s.Apply(ctx, r); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	e, err := s.Get(ctx, "demo", "TCK-000777")
	if err != nil || e.Version != 8 {
		t.Fatalf("version %d (%v)", e.Version, err)
	}
	var chunks int
	_ = s.Pool.QueryRow(ctx, `SELECT count(*) FROM entity_chunks WHERE entity_id = 'TCK-000777'`).Scan(&chunks)
	if chunks != e.ChunkCount {
		t.Fatalf("%d chunk rows for chunk_count %d", chunks, e.ChunkCount)
	}
}
