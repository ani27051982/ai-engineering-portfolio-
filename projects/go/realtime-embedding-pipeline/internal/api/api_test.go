// Tests for the HTTP API: tenant auth, search, entities, suggestions, stats,
// DLQ, rate limits and CORS.
//
// Author: Animesh Kumar Dubey

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/chunk"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/metrics"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/query"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/ratelimit"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stats"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/memstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/storetest"
)

const demoKey, otherKey = "dev-key-0001", "dev-key-0002"

func server(t *testing.T, limiter ratelimit.Limiter) *httptest.Server {
	t.Helper()
	st := memstore.New()
	ctx := context.Background()
	t0 := time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC)
	for _, r := range []domain.IndexRecord{
		storetest.Rec(t, "demo", "TCK-000001", domain.KindTicket, 1, "Card charged twice", "Our card was charged twice for the renewal.", "billing", "negative", t0),
		storetest.Rec(t, "demo", "TCK-000001", domain.KindTicket, 2, "Card charged twice", "Our card was charged twice for the renewal. Update: still waiting.", "billing", "negative", t0.Add(time.Hour)),
		storetest.Rec(t, "demo", "TCK-000002", domain.KindTicket, 1, "Duplicate charge", "Two charges on the card for one renewal.", "billing", "neutral", t0),
		storetest.Rec(t, "demo", "KB-0101", domain.KindArticle, 1, "Why was my card charged twice?", "Symptoms: two charges.\n\nResolution: Request a refund of the duplicate.", "billing", "neutral", t0),
		storetest.Rec(t, "other", "TCK-000009", domain.KindTicket, 1, "Other tenant", "Private ticket of another tenant about charges.", "billing", "neutral", t0),
	} {
		if _, err := st.Apply(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	_ = st.AddDeadLetter(ctx, domain.DeadLetter{TenantID: "demo", Topic: "emb.cdc.events", Offset: 1, Reason: "poison", Stage: "decode"})
	_ = st.AddDeadLetter(ctx, domain.DeadLetter{Topic: "emb.cdc.events", Offset: 2, Reason: "poison", Stage: "decode"})
	if limiter == nil {
		limiter = ratelimit.NewMemory(1000, 1000)
	}
	col := stats.NewCollector("t")
	col.Add(stats.Upserted, 3)
	col.ObserveLag(40 * time.Millisecond)
	keys, _ := config.ParseAPIKeys(demoKey + "=demo," + otherKey + "=other")
	s := &Server{Store: st, Limiter: limiter, Metrics: metrics.New(), Log: slog.New(slog.DiscardHandler), APIKeys: keys,
		Operator: []string{"demo"}, CORS: []string{"http://localhost:5173"}, Local: col,
		Query: &query.Service{Store: st, Embedder: embed.Hashing{D: 384}, Chunker: chunk.Chunker{MaxTokens: 60}},
		Info:  Info{Embedder: "hashing-stand-in-384", EmbedderStandIn: true}}
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return srv
}

func do(t *testing.T, srv *httptest.Server, method, path, key, body string) (*http.Response, map[string]any) {
	t.Helper()
	req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
	if key != "" {
		req.Header.Set("X-API-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	return resp, out
}

func TestAuthIsRequiredAndSelectsTheTenant(t *testing.T) {
	srv := server(t, nil)
	if r, body := do(t, srv, "GET", "/v1/entities", "", ""); r.StatusCode != 401 || body["error"] != "unauthorized" {
		t.Fatalf("%d %v", r.StatusCode, body)
	}
	if r, _ := do(t, srv, "GET", "/v1/entities", "wrong-key-123", ""); r.StatusCode != 401 {
		t.Fatal(r.StatusCode)
	}
	if r, _ := do(t, srv, "GET", "/v1/entities/TCK-000009", demoKey, ""); r.StatusCode != 404 {
		t.Fatalf("tenant isolation: %d", r.StatusCode)
	}
	if r, _ := do(t, srv, "GET", "/v1/entities/TCK-000009", otherKey, ""); r.StatusCode != 200 {
		t.Fatal(r.StatusCode)
	}
	if r, _ := do(t, srv, "GET", "/healthz", "", ""); r.StatusCode != 200 || r.Header.Get("X-Request-Id") == "" {
		t.Fatal("healthz")
	}
}

func TestSearchAndEntities(t *testing.T) {
	srv := server(t, nil)
	r, body := do(t, srv, "POST", "/v1/search", demoKey, `{"query":"charged twice","filter":{"kinds":["ticket"]},"k":5}`)
	hits, _ := body["hits"].([]any)
	if r.StatusCode != 200 || len(hits) != 2 {
		t.Fatalf("%d %v", r.StatusCode, body)
	}
	if r, b := do(t, srv, "POST", "/v1/search", demoKey, `{"query":"x","bogus":1}`); r.StatusCode != 400 || b["error"] != "invalid_json" {
		t.Fatalf("unknown field: %d", r.StatusCode)
	}
	if r, b := do(t, srv, "POST", "/v1/search", demoKey, `{"query":"x","filter":{"category":"weather"}}`); r.StatusCode != 400 || b["error"] != "invalid_request" {
		t.Fatalf("bad category: %d", r.StatusCode)
	}
	_, list := do(t, srv, "GET", "/v1/entities?kind=ticket&limit=1", demoKey, "")
	if list["total"].(float64) != 2 || len(list["entities"].([]any)) != 1 {
		t.Fatalf("list %v", list)
	}
	if r, _ := do(t, srv, "GET", "/v1/entities?limit=-1", demoKey, ""); r.StatusCode != 400 {
		t.Fatal("negative limit")
	}
	_, h := do(t, srv, "GET", "/v1/entities/TCK-000001/history", demoKey, "")
	if v := h["versions"].([]any); len(v) != 2 || v[0].(map[string]any)["version"].(float64) != 2 {
		t.Fatalf("history %v", h)
	}
	if r, _ := do(t, srv, "GET", "/v1/entities/bad%20id", demoKey, ""); r.StatusCode != 400 {
		t.Fatal("bad id")
	}
}

func TestSimilarSuggestionsAndSuggest(t *testing.T) {
	srv := server(t, nil)
	_, sim := do(t, srv, "GET", "/v1/tickets/TCK-000001/similar?k=3", demoKey, "")
	if hits := sim["hits"].([]any); len(hits) != 1 || hits[0].(map[string]any)["entity_id"] != "TCK-000002" {
		t.Fatalf("similar %v", sim)
	}
	_, sug := do(t, srv, "GET", "/v1/tickets/TCK-000001/suggestions", demoKey, "")
	ans := sug["answer"].(map[string]any)
	if ans["stand_in"] != true || len(ans["citations"].([]any)) == 0 {
		t.Fatalf("suggestions %v", sug)
	}
	r, s := do(t, srv, "POST", "/v1/suggest", demoKey, `{"title":"Two charges","body":"We were charged two times on the card."}`)
	if r.StatusCode != 200 || len(s["articles"].([]any)) == 0 {
		t.Fatalf("suggest %d %v", r.StatusCode, s)
	}
	if r, _ := do(t, srv, "GET", "/v1/tickets/KB-0101/similar", demoKey, ""); r.StatusCode != 400 {
		t.Fatal("article as ticket")
	}
}

func TestStatsAndDLQ(t *testing.T) {
	srv := server(t, nil)
	_, st := do(t, srv, "GET", "/v1/stats", demoKey, "")
	p := st["pipeline"].(map[string]any)
	if p["instances"].(float64) != 1 || st["info"].(map[string]any)["stats_source"] != "local" || st["index"].(map[string]any)["tickets"].(float64) != 2 {
		t.Fatalf("stats %v", st)
	}
	_, dl := do(t, srv, "GET", "/v1/dlq", demoKey, "")
	if len(dl["dead_letters"].([]any)) != 2 || dl["includes_unattributed"] != true {
		t.Fatalf("operator dlq %v", dl)
	}
	_, dl = do(t, srv, "GET", "/v1/dlq", otherKey, "")
	if len(dl["dead_letters"].([]any)) != 0 {
		t.Fatalf("other tenant sees %v", dl)
	}
}

func TestRateLimitAndCORS(t *testing.T) {
	srv := server(t, ratelimit.NewMemory(0.001, 2))
	for range 2 {
		if r, _ := do(t, srv, "GET", "/v1/entities", demoKey, ""); r.StatusCode != 200 {
			t.Fatal(r.StatusCode)
		}
	}
	r, body := do(t, srv, "GET", "/v1/entities", demoKey, "")
	if r.StatusCode != 429 || r.Header.Get("Retry-After") == "" || body["error"] != "rate_limited" {
		t.Fatalf("%d %v", r.StatusCode, body)
	}
	if r, _ := do(t, srv, "GET", "/v1/entities", otherKey, ""); r.StatusCode != 200 {
		t.Fatal("another tenant was limited")
	}
	req, _ := http.NewRequest("OPTIONS", srv.URL+"/v1/search", bytes.NewReader(nil))
	req.Header.Set("Origin", "http://localhost:5173")
	resp, _ := http.DefaultClient.Do(req)
	resp.Body.Close()
	if resp.StatusCode != 204 || resp.Header.Get("Access-Control-Allow-Origin") != "http://localhost:5173" {
		t.Fatalf("preflight %d %v", resp.StatusCode, resp.Header)
	}
	req.Header.Set("Origin", "http://evil.example")
	resp, _ = http.DefaultClient.Do(req)
	resp.Body.Close()
	if resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatal("unknown origin allowed")
	}
	resp, _ = http.Get(srv.URL + "/metrics")
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(b), "emb_rate_limited_total 1") {
		t.Fatal("rate limit metric")
	}
}
