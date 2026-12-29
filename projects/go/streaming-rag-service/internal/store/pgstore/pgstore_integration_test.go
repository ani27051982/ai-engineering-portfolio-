//go:build integration

// Integration tests for the Postgres store: conformance, migrations, concurrent
// writes and search tuning.
//
// Author: Animesh Kumar Dubey

package pgstore_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/migrate"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store/pgstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store/storetest"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/migrations"
)

func databaseURL(t *testing.T) string {
	u := os.Getenv("DATABASE_URL")
	if u == "" {
		u = "postgresql://portfolio:portfolio@localhost:5432/ragsearch"
	}
	return u
}

// newSchema creates a uniquely named schema, dropped when the test ends, so
// tests never touch each other's tables or anything else in the database.
func newSchema(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	name := "it_" + hex.EncodeToString(b)
	conn, err := pgx.Connect(ctx, databaseURL(t))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c, err := pgx.Connect(context.Background(), databaseURL(t))
		if err != nil {
			t.Logf("cleanup connect: %v", err)
			return
		}
		defer c.Close(context.Background())
		if _, err := c.Exec(context.Background(), "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Logf("drop schema %s: %v", name, err)
		}
	})
	return name
}

func openStore(t *testing.T, schema string) *pgstore.Store {
	t.Helper()
	ctx := context.Background()
	s, err := pgstore.Open(ctx, databaseURL(t), pgstore.Options{Schema: schema, MaxConns: 8, EfSearch: 40})
	if err != nil {
		t.Fatal(err)
	}
	ms, err := migrate.Load(migrations.FS)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := migrate.Apply(ctx, s.Pool(), ms); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return s
}

func TestConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store { return openStore(t, newSchema(t)) })
}

func TestMigrationsAreIdempotentAndChecksummed(t *testing.T) {
	ctx := context.Background()
	schema := newSchema(t)
	s := openStore(t, schema)
	defer s.Close()
	ms, _ := migrate.Load(migrations.FS)
	applied, err := migrate.Apply(ctx, s.Pool(), ms)
	if err != nil || len(applied) != 0 {
		t.Fatalf("second apply: %v %v", applied, err)
	}
	tampered := append([]migrate.Migration(nil), ms...)
	tampered[0].Checksum = "0000"
	if _, err := migrate.Apply(ctx, s.Pool(), tampered); err == nil {
		t.Fatal("checksum mismatch not detected")
	}
	var idx string
	if err := s.Pool().QueryRow(ctx, `SELECT indexdef FROM pg_indexes WHERE schemaname = $1 AND indexname = 'chunks_embedding_hnsw_idx'`, schema).Scan(&idx); err != nil {
		t.Fatalf("hnsw index missing: %v", err)
	}
}

func TestConcurrentMigrationsSerialise(t *testing.T) {
	ctx := context.Background()
	schema := newSchema(t)
	s, err := pgstore.Open(ctx, databaseURL(t), pgstore.Options{Schema: schema, MaxConns: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ms, _ := migrate.Load(migrations.FS)
	var wg sync.WaitGroup
	errs := make([]error, 4)
	total := make([]int, 4)
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			a, err := migrate.Apply(ctx, s.Pool(), ms)
			errs[i], total[i] = err, len(a)
		}()
	}
	wg.Wait()
	sum := 0
	for i := range 4 {
		if errs[i] != nil {
			t.Fatalf("apply %d: %v", i, errs[i])
		}
		sum += total[i]
	}
	if sum != len(ms) {
		t.Fatalf("migrations applied %d times in total, want %d", sum, len(ms))
	}
}

func TestEnsureEmbedderRetypesEmptyIndex(t *testing.T) {
	ctx := context.Background()
	s := openStore(t, newSchema(t))
	defer s.Close()
	if err := s.EnsureEmbedder(ctx, "wide-embedder", 1536); err != nil {
		t.Fatalf("retype empty column: %v", err)
	}
	var typ string
	if err := s.Pool().QueryRow(ctx, `SELECT format_type(atttypid, atttypmod) FROM pg_attribute
		WHERE attrelid = 'chunks'::regclass AND attname = 'embedding'`).Scan(&typ); err != nil {
		t.Fatal(err)
	}
	if typ != "vector(1536)" {
		t.Fatalf("column type %s", typ)
	}
	if err := s.EnsureEmbedder(ctx, "huge", 4000); err == nil {
		t.Fatal("more than 2000 dimensions accepted (HNSW limit)")
	}
}

func TestConcurrentPutsOfSameDocument(t *testing.T) {
	ctx := context.Background()
	s := openStore(t, newSchema(t))
	defer s.Close()
	d := storetest.Doc("acme", "race", "Race", "## A\n\nSame body for everyone.", nil)
	var wg sync.WaitGroup
	outs := make([]store.PutOutcome, 8)
	errs := make([]error, 8)
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			outs[i], _, errs[i] = s.PutDocument(ctx, d)
		}()
	}
	wg.Wait()
	created := 0
	for i := range 8 {
		if errs[i] != nil {
			t.Fatalf("put %d: %v", i, errs[i])
		}
		if outs[i] == store.Created {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("%d puts reported created, want exactly 1", created)
	}
}

func TestLargeKRaisesEfSearch(t *testing.T) {
	ctx := context.Background()
	s := openStore(t, newSchema(t))
	defer s.Close()
	for i := range 60 {
		storetest.Index(t, s, storetest.Doc("acme", "d"+string(rune('a'+i%26))+string(rune('a'+i/26)), "T",
			"## S\n\nCommon words in every document number "+string(rune('a'+i%26))+".", nil))
	}
	vec, _ := storetest.Embedder.Embed(ctx, []string{"common words"})
	// EfSearch is 40 in this store; asking for 55 must still return 55 rows.
	hits, err := s.VectorSearch(ctx, "acme", vec[0], 55, domain.Filter{})
	if err != nil || len(hits) != 55 {
		t.Fatalf("got %d hits: %v", len(hits), err)
	}
}

// fill inserts n chunks of a tenant with random unit vectors, all in one document.
func fill(t *testing.T, s *pgstore.Store, tenant string, n int) {
	t.Helper()
	ctx := context.Background()
	if _, _, err := s.PutDocument(ctx, storetest.Doc(tenant, "bulk", "Bulk", "body", nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool().Exec(ctx, `INSERT INTO chunks (tenant_id, doc_id, ord, title, content, start_offset, end_offset, token_estimate, embedding)
		SELECT $1, 'bulk', i, 'Bulk', 'text ' || i, 0, 1, 1,
			(SELECT array_agg(random() - 0.5) FROM generate_series(1, 384) AS d WHERE d > 0 * i)::vector
		FROM generate_series(1, $2::int) AS i`, tenant, n); err != nil {
		t.Fatal(err)
	}
}

func TestVectorSearchUsesTheHNSWIndexAndStillFindsSmallTenants(t *testing.T) {
	ctx := context.Background()
	schema := newSchema(t)
	s := openStore(t, schema)
	defer s.Close()
	fill(t, s, "large", 3000)
	fill(t, s, "small", 60)
	if _, err := s.Pool().Exec(ctx, "ANALYZE chunks"); err != nil {
		t.Fatal(err)
	}
	scans := func() int64 {
		var n int64
		// a session of its own reports its counters when it ends; ask the server to
		// report those of the pool's sessions at once
		if _, err := s.Pool().Exec(ctx, "SELECT pg_stat_force_next_flush()"); err != nil {
			t.Fatal(err)
		}
		if err := s.Pool().QueryRow(ctx, `SELECT idx_scan FROM pg_stat_user_indexes
			WHERE schemaname = $1 AND indexrelname = 'chunks_embedding_hnsw_idx'`, schema).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	vec, err := s.Chunk(ctx, "large", "bulk", 1)
	if err != nil {
		t.Fatal(err)
	}
	before := scans()
	hits, err := s.VectorSearch(ctx, "large", vec.Embedding, 40, domain.Filter{})
	if err != nil || len(hits) != 40 || hits[0].Chunk.Ord != 1 {
		t.Fatalf("large tenant: %d hits, %v", len(hits), err)
	}
	for i := 1; i < len(hits); i++ {
		if hits[i].Score > hits[i-1].Score {
			t.Fatalf("hits out of order at %d", i)
		}
	}
	if after := scans(); after == before {
		t.Fatalf("the search did not use the HNSW index (%d scans)", after)
	}
	// Among the nearest rows of all tenants there are hardly any of a small one. The
	// planner knows that here; with sorts ruled out it takes the index anyway, as it
	// does by itself for a tenant of middling size. Iterative scans (pgvector 0.8 and
	// later) go on past ef_search but end too, at hnsw.max_scan_tuples.
	u, sep := databaseURL(t), "?"
	if strings.Contains(u, "?") {
		sep = "&"
	}
	u += sep + "enable_sort=off&hnsw.iterative_scan=off"
	forced, err := pgstore.Open(ctx, u, pgstore.Options{Schema: schema, MaxConns: 2, EfSearch: 40})
	if err != nil {
		t.Fatal(err)
	}
	defer forced.Close()
	for i, st := range []*pgstore.Store{s, forced} {
		if hits, err := st.VectorSearch(ctx, "small", vec.Embedding, 40, domain.Filter{}); err != nil || len(hits) != 40 {
			t.Fatalf("store %d: %d hits for the small tenant, want 40 (%v)", i, len(hits), err)
		}
		nobody := domain.Filter{Metadata: map[string]string{"team": "nobody"}}
		if hits, err := st.VectorSearch(ctx, "large", vec.Embedding, 40, nobody); err != nil || len(hits) != 0 {
			t.Fatalf("store %d: %d hits for a filter that matches nothing (%v)", i, len(hits), err)
		}
	}
}

func TestStoreIDIsSharedByReplicas(t *testing.T) {
	ctx := context.Background()
	schema := newSchema(t)
	a, b := openStore(t, schema), openStore(t, schema)
	defer a.Close()
	defer b.Close()
	ids := make([]string, 8)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ids[i], _ = []*pgstore.Store{a, b}[i%2].ID(ctx)
		}()
	}
	wg.Wait()
	for _, id := range ids {
		if id == "" || id != ids[0] {
			t.Fatalf("ids differ: %v", ids)
		}
	}
}

func TestCallsAreBounded(t *testing.T) {
	ctx := context.Background()
	schema := newSchema(t)
	s := openStore(t, schema)
	defer s.Close()
	d := storetest.Doc("acme", "d", "D", "## A\n\nBody.", nil)
	if _, _, err := s.PutDocument(ctx, d); err != nil {
		t.Fatal(err)
	}
	slow, err := pgstore.Open(ctx, databaseURL(t), pgstore.Options{Schema: schema, MaxConns: 2, Timeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	// Another session holds the row, as a host that vanished in a transaction would.
	tx, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SELECT 1 FROM documents WHERE doc_id = 'd' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- slow.MarkFailed(ctx, "acme", "d", d.ContentHash, "x") }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v, want a deadline error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a store call without an end")
	}
	// Claims skip rows that somebody else holds.
	if got, err := slow.ClaimQueued(ctx, 0, 10); err != nil || len(got) != 0 {
		t.Fatalf("claimed a locked row: %v %v", got, err)
	}
}

func TestOpenRejectsBadSchemaName(t *testing.T) {
	_, err := pgstore.Open(context.Background(), databaseURL(t), pgstore.Options{Schema: "x; drop table y"})
	if err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("bad schema accepted: %v", err)
	}
}
