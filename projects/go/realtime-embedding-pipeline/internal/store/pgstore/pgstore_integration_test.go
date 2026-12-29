//go:build integration

// Integration tests for the Postgres store: conformance, migrations, embedder
// retyping and concurrency.
//
// Author: Animesh Kumar Dubey

package pgstore

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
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
	if err := s.Pool.QueryRow(context.Background(), `SELECT count(*) FROM schema_migrations`).Scan(&n); err != nil || n != 3 {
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

// randomVectors loads n chunks of random unit vectors for a tenant, one per entity.
func randomVectors(t *testing.T, s *Store, tenant string, n int, category string) {
	t.Helper()
	if _, err := s.Pool.Exec(context.Background(), `WITH v AS (
			SELECT i, (SELECT array_agg(random() - 0.5) FROM generate_series(1, 384) g WHERE g + i > 0)::vector AS e FROM generate_series(1, $2::int) i
		), en AS (
			INSERT INTO entities (tenant_id, entity_id, kind, version, title, category, embedding, source_ts)
			SELECT $1, $3 || i, 'ticket', 1, 't', $3, e, now() FROM v RETURNING tenant_id, entity_id
		)
		INSERT INTO entity_chunks (tenant_id, entity_id, ord, kind, category, content, tokens, embedding)
		SELECT $1, $3 || i, 0, 'ticket', $3, 'c', 1, e FROM v`, tenant, n, category); err != nil {
		t.Fatal(err)
	}
}

func TestASmallTenantAndANarrowFilterGetFullResults(t *testing.T) {
	ctx := context.Background()
	// the planner chooses the vector index once a tenant is large; these make it do so here.
	// The last one ends pgvector's iterative scan at once, as if the matching rows were far away
	// (versions before 0.8 have no such scan at all).
	url := testenv.DatabaseURL()
	if !strings.Contains(url, "?") {
		url += "?application_name=embedpipe-test"
	}
	s, err := Open(ctx, Options{URL: url + "&enable_seqscan=off&enable_bitmapscan=off&enable_sort=off&hnsw.max_scan_tuples=1",
		Schema: testenv.Schema(t), MaxConns: 2, Migrate: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	randomVectors(t, s, "big", 3000, "billing")
	randomVectors(t, s, "small", 200, "billing")
	randomVectors(t, s, "small", 15, "data")
	if _, err := s.Pool.Exec(ctx, `ANALYZE entities; ANALYZE entity_chunks`); err != nil {
		t.Fatal(err)
	}
	q := make([]float32, 384)
	for i := range q {
		q[i] = float32(i%7) - 3
	}
	for _, c := range []struct {
		name, tenant string
		f            domain.Filter
		k            int
	}{
		{"a small tenant beside a big one", "small", domain.Filter{}, 50},
		{"a narrow filter", "small", domain.Filter{Category: "data"}, 10},
		{"the big tenant", "big", domain.Filter{}, 10},
	} {
		if hits, err := s.SearchChunks(ctx, c.tenant, q, c.f, c.k, 60); err != nil || len(hits) != c.k {
			t.Errorf("%s: %d chunks hits, want %d (%v)", c.name, len(hits), c.k, err)
		}
		if hits, err := s.SearchEntities(ctx, c.tenant, q, c.f, c.k); err != nil || len(hits) != c.k {
			t.Errorf("%s: %d entity hits, want %d (%v)", c.name, len(hits), c.k, err)
		}
	}
}

func TestRefusedDataIsPermanentAndAnOutageIsNot(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	at := time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC)
	bad := storetest.Rec(t, "demo", "TCK-000001", domain.KindTicket, 1, "Pasted", "Binary text.", "other", "neutral", at)
	bad.State.Body = "a \x00 b"
	if _, err := s.Apply(ctx, bad); !retry.IsPermanent(err) {
		t.Errorf("a NUL character: %v", err)
	}
	kind := storetest.Rec(t, "demo", "TCK-000002", "note", 1, "Kind", "Unknown kind.", "other", "neutral", at)
	if _, err := s.Apply(ctx, kind); !retry.IsPermanent(err) {
		t.Errorf("a refused value: %v", err)
	}
	wrongDim := storetest.Rec(t, "demo", "TCK-000003", domain.KindTicket, 1, "Size", "Wrong vectors.", "other", "neutral", at)
	wrongDim.Vectors[0] = wrongDim.Vectors[0][:16]
	if _, err := s.Apply(ctx, wrongDim); err == nil || retry.IsPermanent(err) {
		t.Errorf("vectors of the wrong size are a configuration mistake: %v", err)
	}
	s.Pool.Close()
	if _, err := s.Apply(ctx, storetest.Del("demo", "TCK-000001", domain.KindTicket, 1)); err == nil || retry.IsPermanent(err) {
		t.Errorf("an unavailable database: %v", err)
	}
}

func TestMigrationErasesTheTextOldDeletesLeft(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	// what the previous version left behind: a deleted ticket, and one that was created again
	for _, q := range []string{
		`INSERT INTO entities (tenant_id, entity_id, kind, version, deleted, title, body, tags, summary, source_ts) VALUES
			('demo', 'TCK-000001', 'ticket', 2, true, 'Private', 'jo', '{vip}', 'jo', now()),
			('demo', 'TCK-000002', 'ticket', 3, false, 'New', 'text', '{}', 'New', now())`,
		`INSERT INTO entity_versions (tenant_id, entity_id, version, op, title, summary, event_id, source_ts) VALUES
			('demo', 'TCK-000001', 1, 'c', 'Private', 'jo', 'e1', now()), ('demo', 'TCK-000001', 2, 'd', '', '', 'e2', now()),
			('demo', 'TCK-000002', 1, 'c', 'Old', 'jo', 'e3', now()), ('demo', 'TCK-000002', 2, 'd', '', '', 'e4', now()),
			('demo', 'TCK-000002', 3, 'c', 'New', 'New', 'e5', now())`,
		`DELETE FROM schema_migrations WHERE version = 3`,
	} {
		if _, err := s.Pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	// a replica of the previous version can still write such rows during a rolling update: reads hide the text
	if e, err := s.Get(ctx, "demo", "TCK-000001"); err != nil || e.Title+e.Body+e.Summary != "" || !e.Deleted {
		t.Fatalf("%+v %v", e, err)
	}
	if h, err := s.History(ctx, "demo", "TCK-000002", 10); err != nil || len(h) != 3 || h[0].Title != "New" || h[2].Title+h[2].Summary != "" {
		t.Fatalf("%+v %v", h, err)
	}
	if applied, err := s.Migrate(ctx); err != nil || len(applied) != 1 {
		t.Fatalf("applied %v (%v)", applied, err)
	}
	var left string
	if err := s.Pool.QueryRow(ctx, `SELECT (SELECT string_agg(title || body || summary || array_to_string(tags, ''), '|' ORDER BY entity_id) FROM entities)
		|| ' ' || (SELECT string_agg(title || summary, '|' ORDER BY entity_id, version) FROM entity_versions)`).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != "|NewtextNew ||||NewNew" {
		t.Fatalf("left %q", left)
	}
}
