// Tests for the API's failure paths: store errors, panics, timeouts, bad
// parameters and readiness checks.
//
// Author: Animesh Kumar Dubey

package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/chunk"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/metrics"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/query"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/ratelimit"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/memstore"
)

// failingStore is an empty in-memory store whose reads fail with err (or
// panic when err is nil).
type failingStore struct {
	*memstore.Store
	err error
}

func (f failingStore) fail() error {
	if f.err == nil {
		panic("store exploded")
	}
	return f.err
}

func (f failingStore) Ping(context.Context) error { return f.fail() }
func (f failingStore) Get(context.Context, string, string) (domain.Entity, error) {
	return domain.Entity{}, f.fail()
}
func (f failingStore) List(context.Context, string, domain.ListQuery) ([]domain.Entity, int, error) {
	return nil, 0, f.fail()
}
func (f failingStore) History(context.Context, string, string, int) ([]domain.VersionEntry, error) {
	return nil, f.fail()
}
func (f failingStore) DeadLetters(context.Context, string, bool, int) ([]domain.DeadLetter, error) {
	return nil, f.fail()
}
func (f failingStore) Stats(context.Context, string) (domain.StoreStats, error) {
	return domain.StoreStats{}, f.fail()
}
func (f failingStore) EntityVector(context.Context, string, string) ([]float32, error) {
	return nil, f.fail()
}
func (f failingStore) SearchChunks(context.Context, string, []float32, domain.Filter, int, int) ([]domain.Hit, error) {
	return nil, f.fail()
}
func (f failingStore) SearchEntities(context.Context, string, []float32, domain.Filter, int) ([]domain.Hit, error) {
	return nil, f.fail()
}

func failingServer(t *testing.T, st store.Store, ready func(context.Context) error) *httptest.Server {
	t.Helper()
	keys, _ := config.ParseAPIKeys(demoKey + "=demo")
	s := &Server{Store: st, Limiter: ratelimit.NewMemory(1000, 1000), Metrics: metrics.New(), Log: slog.New(slog.DiscardHandler),
		APIKeys: keys, Ready: ready,
		Query: &query.Service{Store: st, Embedder: embed.Hashing{D: 384}, Chunker: chunk.Chunker{MaxTokens: 60}}}
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return srv
}

func TestStoreErrorsMapToStatusCodes(t *testing.T) {
	paths := []struct{ method, path, body string }{
		{"GET", "/v1/entities", ""},
		{"GET", "/v1/entities/TCK-000001", ""},
		{"GET", "/v1/entities/TCK-000001/history", ""},
		{"GET", "/v1/tickets/TCK-000001/similar", ""},
		{"GET", "/v1/tickets/TCK-000001/suggestions", ""},
		{"GET", "/v1/dlq", ""},
		{"GET", "/v1/stats", ""},
		{"POST", "/v1/search", `{"query":"charged twice"}`},
		{"POST", "/v1/suggest", `{"title":"charged twice","body":"two charges"}`},
	}
	for _, c := range []struct {
		err  error
		code int
		kind string
	}{
		{errors.New("connection reset"), http.StatusInternalServerError, "internal"},
		{context.DeadlineExceeded, http.StatusGatewayTimeout, "timeout"},
		{context.Canceled, 499, "cancelled"},
		{domain.ErrNotFound, http.StatusNotFound, "not_found"},
		{nil, http.StatusInternalServerError, "internal"}, // a panic in the store
	} {
		srv := failingServer(t, failingStore{Store: memstore.New(), err: c.err}, nil)
		for _, p := range paths {
			if c.err == domain.ErrNotFound && (p.path == "/v1/stats" || p.path == "/v1/dlq" || p.path == "/v1/entities" || p.method == "POST") {
				continue
			}
			resp, body := do(t, srv, p.method, p.path, demoKey, p.body)
			if resp.StatusCode != c.code || body["error"] != c.kind {
				t.Errorf("%v %s %s: %d %v", c.err, p.method, p.path, resp.StatusCode, body)
			}
		}
	}
}

func TestBadParametersAreRejected(t *testing.T) {
	srv := server(t, nil)
	for _, path := range []string{
		"/v1/entities?kind=note",
		"/v1/entities?limit=-1",
		"/v1/entities?offset=x",
		"/v1/entities/TCK-000001/history?limit=x",
		"/v1/tickets/TCK-000001/similar?k=x",
		"/v1/tickets/TCK-000001/suggestions?k=-2",
		"/v1/dlq?limit=x",
		"/v1/entities/not%20an%20id/history",
		"/v1/tickets/x/similar",
		"/v1/tickets/x/suggestions",
	} {
		if resp, body := do(t, srv, "GET", path, demoKey, ""); resp.StatusCode != http.StatusBadRequest || body["error"] != "invalid_request" {
			t.Errorf("%s: %d %v", path, resp.StatusCode, body)
		}
	}
	if resp, body := do(t, srv, "POST", "/v1/suggest", demoKey, `{"nope":1}`); resp.StatusCode != http.StatusBadRequest || body["error"] != "invalid_json" {
		t.Errorf("suggest: %d %v", resp.StatusCode, body)
	}
	if resp, body := do(t, srv, "GET", "/v1/entities/TCK-000001/history?limit=1", demoKey, ""); resp.StatusCode != http.StatusOK || body["entity_id"] != "TCK-000001" {
		t.Errorf("history: %d %v", resp.StatusCode, body)
	}
	if resp, body := do(t, srv, "GET", "/v1/entities?kind=article&include_deleted=true&limit=500", demoKey, ""); resp.StatusCode != http.StatusOK || body["limit"] != float64(100) {
		t.Errorf("list: %d %v", resp.StatusCode, body)
	}
}

func TestReadiness(t *testing.T) {
	srv := server(t, nil)
	if resp, body := do(t, srv, "GET", "/readyz", "", ""); resp.StatusCode != http.StatusOK || body["ready"] != true {
		t.Fatalf("ready: %d %v", resp.StatusCode, body)
	}
	srv = failingServer(t, memstore.New(), func(context.Context) error { return errors.New("poll loop stalled") })
	resp, body := do(t, srv, "GET", "/readyz", "", "")
	checks, _ := body["checks"].(map[string]any)
	if resp.StatusCode != http.StatusServiceUnavailable || body["ready"] != false || checks["pipeline"] != "poll loop stalled" || checks["store"] != "ok" {
		t.Fatalf("not ready: %d %v", resp.StatusCode, body)
	}
	srv = failingServer(t, failingStore{Store: memstore.New(), err: errors.New("down")}, nil)
	if resp, body := do(t, srv, "GET", "/readyz", "", ""); resp.StatusCode != http.StatusServiceUnavailable || body["ready"] != false {
		t.Fatalf("store down: %d %v", resp.StatusCode, body)
	}
}

func TestStatsWithoutASource(t *testing.T) {
	srv := failingServer(t, memstore.New(), nil)
	resp, body := do(t, srv, "GET", "/v1/stats", demoKey, "")
	info, _ := body["info"].(map[string]any)
	if resp.StatusCode != http.StatusOK || info["stats_source"] != "none" {
		t.Fatalf("%d %v", resp.StatusCode, body)
	}
}
