// Tests for Postgres store helpers: safe tsquery building, identifiers, pool
// config and filter SQL.
//
// Author: Animesh Kumar Dubey

package pgstore

import (
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store"
)

func TestOrTSQueryCannotInjectOperators(t *testing.T) {
	cases := map[string]string{
		"How many approvals does a tier 1 change need?": "many | approvals | tier | 1 | change | need",
		"rollback & (canary | !prod) <-> deploy:*":      "rollback | canary | prod | deploy",
		"The the THE":          "",
		"SLO SLO slo":          "slo",
		"Büro in München & 東京": "büro | münchen | 東京",
	}
	for in, want := range cases {
		got := OrTSQuery(in)
		if got != want {
			t.Errorf("%q: got %q want %q", in, got, want)
		}
		if strings.ContainsAny(strings.ReplaceAll(got, " | ", ""), "&|!():*<>'\\") {
			t.Errorf("%q: operator survived in %q", in, got)
		}
	}
}

func TestValidIdentAndPoolConfig(t *testing.T) {
	for _, ok := range []string{"public", "it_ab12", "rag"} {
		if !validIdent(ok) {
			t.Errorf("%s rejected", ok)
		}
	}
	for _, bad := range []string{"", "1abc", "Rag", "a-b", "a;drop", strings.Repeat("a", 64)} {
		if validIdent(bad) {
			t.Errorf("%q accepted", bad)
		}
	}
	cfg, err := PoolConfig("postgres://u:p@localhost:5432/db?sslmode=disable", Options{Schema: "tenant_kb", MaxConns: 7, EfSearch: 80})
	if err != nil {
		t.Fatal(err)
	}
	rp := cfg.ConnConfig.RuntimeParams
	if cfg.MaxConns != 7 || rp["search_path"] != "tenant_kb,public" || rp["hnsw.ef_search"] != "80" || rp["application_name"] != "ragsvc" {
		t.Fatalf("pool config %d %v", cfg.MaxConns, rp)
	}
	if _, err := PoolConfig("postgres://u:p@localhost/db", Options{Schema: "x;drop"}); err == nil {
		t.Fatal("bad schema accepted")
	}
}

func TestFilterSQLNumbersPlaceholders(t *testing.T) {
	sql, args := filterSQL(domain.Filter{Metadata: map[string]string{"team": "ops"}, DocIDs: []string{"a", "b"}}, []any{"tenant", "query"})
	if sql != " AND metadata @> $3::jsonb AND doc_id = ANY($4::text[])" || len(args) != 4 {
		t.Fatalf("%q %v", sql, args)
	}
	if string(args[2].([]byte)) != `{"team":"ops"}` {
		t.Fatalf("metadata arg %s", args[2])
	}
	if sql, args := filterSQL(domain.Filter{}, nil); sql != "" || len(args) != 0 {
		t.Fatal("empty filter")
	}
}

func TestUnavailableNamesServerProblemsOnly(t *testing.T) {
	for code, want := range map[string]bool{
		"57P01": true, "57P03": true, "53300": true, "53100": true, "25006": true,
		"22021": false, "23503": false, "40P01": false, "54000": false,
	} {
		err := unavailable(&pgconn.PgError{Code: code})
		if errors.Is(err, store.ErrUnavailable) != want {
			t.Errorf("SQLSTATE %s: %v", code, err)
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) {
			t.Errorf("SQLSTATE %s: the cause is lost", code)
		}
	}
	if unavailable(nil) != nil {
		t.Error("nil became an error")
	}
}
