// Tests for loading SQL migrations: ordering, checksums, duplicate versions and
// the embedded files.
//
// Author: Animesh Kumar Dubey

package migrate

import (
	"strings"
	"testing"
	"testing/fstest"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/migrations"
)

func TestLoadOrdersAndChecksums(t *testing.T) {
	fsys := fstest.MapFS{
		"010_later.sql":  {Data: []byte("SELECT 10;")},
		"002_second.sql": {Data: []byte("SELECT 2;")},
		"001_first.sql":  {Data: []byte("SELECT 1;")},
		"README.md":      {Data: []byte("ignored")},
		"3_bad_name.sql": {Data: []byte("ignored: needs three digits")},
	}
	ms, err := Load(fsys)
	if err != nil {
		t.Fatal(err)
	}
	if len(ms) != 3 || ms[0].Version != 1 || ms[1].Version != 2 || ms[2].Version != 10 || ms[0].Name != "first" {
		t.Fatalf("%+v", ms)
	}
	if len(ms[0].Checksum) != 64 || ms[0].Checksum == ms[1].Checksum {
		t.Fatal("checksums")
	}
}

func TestLoadRejectsDuplicateVersions(t *testing.T) {
	_, err := Load(fstest.MapFS{"001_a.sql": {Data: []byte("x")}, "0001_b.sql": {Data: []byte("y")}})
	if err == nil || !strings.Contains(err.Error(), "version 1") {
		t.Fatalf("err %v", err)
	}
}

func TestEmbeddedMigrations(t *testing.T) {
	ms, err := Load(migrations.FS)
	if err != nil || len(ms) == 0 || ms[0].Version != 1 {
		t.Fatalf("%v %v", ms, err)
	}
	sql := ms[0].SQL
	for _, want := range []string{"CREATE EXTENSION IF NOT EXISTS vector", "USING hnsw", "vector_cosine_ops", "to_tsvector('english'"} {
		if !strings.Contains(sql, want) {
			t.Errorf("first migration lacks %q", want)
		}
	}
}

func TestShort(t *testing.T) {
	if short("abc") != "abc" || short(strings.Repeat("a", 64)) != strings.Repeat("a", 12) {
		t.Fatal("short")
	}
}
