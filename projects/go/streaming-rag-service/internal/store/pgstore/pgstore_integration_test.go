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
	"sync"
	"testing"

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

func TestOpenRejectsBadSchemaName(t *testing.T) {
	_, err := pgstore.Open(context.Background(), databaseURL(t), pgstore.Options{Schema: "x; drop table y"})
	if err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("bad schema accepted: %v", err)
	}
}
