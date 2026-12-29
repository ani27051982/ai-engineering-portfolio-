// Tests for the HTTP API: auth, document lifecycle, tenant isolation, ask
// streaming and rate limits.
//
// Author: Animesh Kumar Dubey

package api

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/cache"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/chunk"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/events"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/guard"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/llm"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/metrics"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/rag"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/ratelimit"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/retrieve"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store/memstore"
)

const (
	keyAcme  = "acme-test-key-0001"
	keyOther = "other-test-key-0002"
)

const doc = `{"id":"travel","title":"Travel policy","metadata":{"team":"people"},
"text":"# Travel policy\n\n## Booking\n\nFlights must be booked through the travel desk at least 14 days before departure.\n\n## Hotels\n\nThe nightly hotel limit is 180 euros in most cities.\n"}`

func newServer(t *testing.T) *Server {
	t.Helper()
	st := memstore.New()
	emb := embed.NewHashing(64)
	v, err := events.NewValidator()
	if err != nil {
		t.Fatal(err)
	}
	m := metrics.New()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := &rag.Service{
		Store: st, Embedder: emb,
		Retriever: &retrieve.Retriever{Store: st, Embedder: emb, Params: retrieve.Params{Candidates: 20, RRFK: 60, KeywordWeight: 1, VectorWeight: 1, MMRLambda: 0.7}},
		Generator: &llm.Extractive{}, Splitter: chunk.Splitter{MaxTokens: 80, OverlapTokens: 10},
		Cache: cache.NewMemory(100, 0), Validator: v, Topic: "rag.document.submitted", Metrics: m, Log: log,
		Opts: rag.DefaultOptions(),
	}
	keys, err := config.ParseAPIKeys(keyAcme + "=acme," + keyOther + "=other")
	if err != nil {
		t.Fatal(err)
	}
	return &Server{
		Svc: svc, Metrics: m, Log: log, APIKeys: keys, AskTimeout: 5 * time.Second,
		Ready: map[string]func(context.Context) error{"store": st.Ping},
		Info:  map[string]string{"store": "memory"},
	}
}

func do(t *testing.T, h http.Handler, method, path, key, body string, hdr ...string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("X-API-Key", key)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeBody[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode %q: %v", rec.Body.String(), err)
	}
	return v
}

func TestAuthentication(t *testing.T) {
	h := newServer(t).Handler()
	if rec := do(t, h, "GET", "/v1/documents", "", ""); rec.Code != 401 {
		t.Fatalf("no key: %d", rec.Code)
	}
	rec := do(t, h, "GET", "/v1/documents", "wrong-key-123", "")
	if rec.Code != 401 || decodeBody[errorBody](t, rec).RequestID == "" {
		t.Fatalf("bad key: %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, h, "GET", "/v1/documents", keyAcme, ""); rec.Code != 200 {
		t.Fatalf("good key: %d", rec.Code)
	}
	// Probes and metrics need no key.
	for _, p := range []string{"/healthz", "/readyz", "/metrics"} {
		if rec := do(t, h, "GET", p, "", ""); rec.Code != 200 {
			t.Fatalf("%s: %d", p, rec.Code)
		}
	}
}

func TestDocumentLifecycleAndTenantIsolation(t *testing.T) {
	h := newServer(t).Handler()
	rec := do(t, h, "POST", "/v1/documents", keyAcme, doc)
	if rec.Code != 201 {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	res := decodeBody[rag.SubmitResult](t, rec)
	if res.Indexed == nil || res.Indexed.Chunks == 0 || res.Document.Body != "" {
		t.Fatalf("create body: %+v", res)
	}
	if rec := do(t, h, "POST", "/v1/documents", keyAcme, doc); rec.Code != 200 {
		t.Fatalf("unchanged resubmit: %d", rec.Code)
	}
	rec = do(t, h, "GET", "/v1/documents/travel?body=true", keyAcme, "")
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "14 days") {
		t.Fatalf("get with body: %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, h, "GET", "/v1/documents/travel", keyAcme, ""); strings.Contains(rec.Body.String(), "14 days") {
		t.Fatal("body returned without ?body=true")
	}
	if rec := do(t, h, "GET", "/v1/documents/travel", keyOther, ""); rec.Code != 404 {
		t.Fatalf("other tenant sees the document: %d", rec.Code)
	}
	rec = do(t, h, "GET", "/v1/stats", keyAcme, "")
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"documents":1`) {
		t.Fatalf("stats: %s", rec.Body)
	}
	if rec := do(t, h, "DELETE", "/v1/documents/travel", keyAcme, ""); rec.Code != 200 {
		t.Fatalf("delete: %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, h, "DELETE", "/v1/documents/travel", keyAcme, ""); rec.Code != 404 {
		t.Fatalf("second delete: %d", rec.Code)
	}
}

func TestBadRequests(t *testing.T) {
	h := newServer(t).Handler()
	cases := []struct{ method, path, body, ctype string }{
		{"POST", "/v1/documents", `{"title":"t","text":"x","extra":1}`, ""},
		{"POST", "/v1/documents", `{"title":"","text":"x"}`, ""},
		{"POST", "/v1/documents", `{"title":"t","text":"x"} {}`, ""},
		{"POST", "/v1/documents", `not json`, ""},
		{"POST", "/v1/documents", `{"title":"t","text":"x"}`, "text/plain"},
		{"POST", "/v1/documents", `{"title":"t","text":"a\u0000b"}`, ""},
		{"POST", "/v1/search", `{"query":"q","filter":{"metadata":{"k":"\u0000"}}}`, ""},
		{"POST", "/v1/ask", `{"question":""}`, ""},
		{"POST", "/v1/ask", `{"question":"q","k":99}`, ""},
		{"POST", "/v1/search", `{"query":"q","mode":"nope"}`, ""},
	}
	for _, c := range cases {
		var hdr []string
		if c.ctype != "" {
			hdr = []string{"Content-Type", c.ctype}
		}
		rec := do(t, h, c.method, c.path, keyAcme, c.body, hdr...)
		if rec.Code != 400 {
			t.Errorf("%s %s %s: %d %s", c.method, c.path, c.body, rec.Code, rec.Body)
		}
	}
	if rec := do(t, h, "GET", "/v1/nope", keyAcme, ""); rec.Code != 404 {
		t.Errorf("unknown route: %d", rec.Code)
	}
	if rec := do(t, h, "PUT", "/v1/ask", keyAcme, "{}"); rec.Code != 405 {
		t.Errorf("wrong method: %d", rec.Code)
	}
}

func TestAskJSONAndCacheHeader(t *testing.T) {
	h := newServer(t).Handler()
	do(t, h, "POST", "/v1/documents", keyAcme, doc)
	body := `{"question":"What is the nightly hotel limit?"}`
	rec := do(t, h, "POST", "/v1/ask", keyAcme, body)
	if rec.Code != 200 || rec.Header().Get("X-Cache") != "miss" {
		t.Fatalf("first ask: %d %v", rec.Code, rec.Header())
	}
	resp := decodeBody[rag.AskResponse](t, rec)
	if resp.Refused || !strings.Contains(resp.Answer, "180 euros") || len(resp.Citations) != 1 {
		t.Fatalf("answer %+v", resp)
	}
	if rec := do(t, h, "POST", "/v1/ask", keyAcme, body); rec.Header().Get("X-Cache") != "hit" {
		t.Fatalf("second ask: %v", rec.Header())
	}
	rec = do(t, h, "POST", "/v1/search", keyAcme, `{"query":"hotel limit","k":3}`)
	if rec.Code != 200 || len(decodeBody[rag.SearchResponse](t, rec).Results) == 0 {
		t.Fatalf("search: %d %s", rec.Code, rec.Body)
	}
}

type sseEvent struct {
	id, event, data string
}

func readSSE(t *testing.T, r io.Reader) []sseEvent {
	t.Helper()
	var out []sseEvent
	var cur sseEvent
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			out = append(out, cur)
			cur = sseEvent{}
		case strings.HasPrefix(line, "id: "):
			cur.id = line[4:]
		case strings.HasPrefix(line, "event: "):
			cur.event = line[7:]
		case strings.HasPrefix(line, "data: "):
			cur.data = line[6:]
		}
	}
	return out
}

func TestAskStreamOverRealHTTP(t *testing.T) {
	ts := httptest.NewServer(newServer(t).Handler())
	defer ts.Close()
	post := func(path, body string) *http.Response {
		req, _ := http.NewRequest("POST", ts.URL+path, strings.NewReader(body))
		req.Header.Set("X-API-Key", keyAcme)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	post("/v1/documents", doc).Body.Close()
	resp := post("/v1/ask/stream", `{"question":"How many days before departure must flights be booked?"}`)
	defer resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" || resp.Header.Get("X-Accel-Buffering") != "no" {
		t.Fatalf("stream response: %d %v", resp.StatusCode, resp.Header)
	}
	evs := readSSE(t, resp.Body)
	if len(evs) < 4 || evs[0].event != "retrieval" || evs[len(evs)-2].event != "citations" || evs[len(evs)-1].event != "done" {
		t.Fatalf("events %+v", evs)
	}
	var text strings.Builder
	for i, e := range evs {
		if e.id == "" || e.id != strings.TrimSpace(itoa(i+1)) {
			t.Fatalf("event %d id %q", i, e.id)
		}
		if e.event == "token" {
			var tok rag.TokenEvent
			if err := json.Unmarshal([]byte(e.data), &tok); err != nil {
				t.Fatal(err)
			}
			text.WriteString(tok.Text)
		}
	}
	var cit rag.CitationsEvent
	if err := json.Unmarshal([]byte(evs[len(evs)-2].data), &cit); err != nil || cit.Answer != text.String() || len(cit.Citations) == 0 {
		t.Fatalf("citations %+v (streamed %q) %v", cit, text.String(), err)
	}
	// A refusal streams the refusal sentence and a done event that says so.
	resp2 := post("/v1/ask/stream", `{"question":"What pension contribution does the employer make?"}`)
	defer resp2.Body.Close()
	evs = readSSE(t, resp2.Body)
	if !strings.Contains(evs[1].data, guard.Refusal) || !strings.Contains(evs[len(evs)-1].data, `"refused":true`) {
		t.Fatalf("refusal events %+v", evs)
	}
	// Errors before the stream starts are plain JSON.
	resp3 := post("/v1/ask/stream", `{"question":""}`)
	defer resp3.Body.Close()
	if resp3.StatusCode != 400 || !strings.HasPrefix(resp3.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("invalid stream request: %d %v", resp3.StatusCode, resp3.Header)
	}
}

func itoa(n int) string { b, _ := json.Marshal(n); return string(b) }

// failingGen streams one good sentence, then fails.
type failingGen struct{}

func (failingGen) Name() string { return "failing" }
func (failingGen) Stream(_ context.Context, _ llm.Request, onDelta func(string) error) (llm.Usage, error) {
	if err := onDelta("Flights are booked 14 days ahead [1]. "); err != nil {
		return llm.Usage{}, err
	}
	return llm.Usage{}, errors.New("connection reset by upstream")
}

func TestAskStreamErrorAfterStartIsAnEvent(t *testing.T) {
	s := newServer(t)
	h := s.Handler()
	do(t, h, "POST", "/v1/documents", keyAcme, doc)
	s.Svc.Generator = failingGen{}
	rec := do(t, h, "POST", "/v1/ask/stream", keyAcme, `{"question":"How many days before departure must flights be booked?"}`)
	evs := readSSE(t, rec.Body)
	last := evs[len(evs)-1]
	if rec.Code != 200 || last.event != "error" || strings.Contains(last.data, "connection reset") {
		t.Fatalf("code %d last event %+v", rec.Code, last)
	}
	// The JSON endpoint reports the same failure as a 500 without internals.
	rec = do(t, h, "POST", "/v1/ask", keyAcme, `{"question":"How many days before departure must flights be booked?","no_cache":true}`)
	if rec.Code != 500 || strings.Contains(rec.Body.String(), "connection reset") {
		t.Fatalf("json error: %d %s", rec.Code, rec.Body)
	}
}

// panickingGen streams one good sentence, then panics.
type panickingGen struct{}

func (panickingGen) Name() string { return "panicking" }
func (panickingGen) Stream(_ context.Context, _ llm.Request, onDelta func(string) error) (llm.Usage, error) {
	if err := onDelta("Flights are booked 14 days ahead [1]. "); err != nil {
		return llm.Usage{}, err
	}
	panic("boom")
}

func TestAPanicInAStreamEndsItWithAnErrorEvent(t *testing.T) {
	s := newServer(t)
	h := s.Handler()
	do(t, h, "POST", "/v1/documents", keyAcme, doc)
	s.Svc.Generator = panickingGen{}
	rec := do(t, h, "POST", "/v1/ask/stream", keyAcme, `{"question":"How many days before departure must flights be booked?"}`)
	if !strings.HasSuffix(rec.Body.String(), "\n\n") || strings.Contains(rec.Body.String(), `"internal error"`) {
		t.Fatalf("plain JSON inside the event stream:\n%s", rec.Body)
	}
	evs := readSSE(t, rec.Body)
	if last := evs[len(evs)-1]; last.event != "error" || !strings.Contains(last.data, "could not be completed") {
		t.Fatalf("last event %+v", last)
	}
}

func TestDocumentsUpToTheTextLimitAreAccepted(t *testing.T) {
	h := newServer(t).Handler()
	// Go escapes the line breaks (2 bytes for 1); other clients escape every
	// character beyond ASCII (6 bytes for 2).
	for name, text := range map[string]string{
		"line breaks": strings.Repeat(`a\n`, 500_000), "escaped letters": strings.Repeat(`\u0436`, 500_000),
	} {
		rec := do(t, h, "POST", "/v1/documents", keyAcme, `{"title":"Large","text":"`+text+`"}`)
		if rec.Code != 201 {
			t.Errorf("%s: 1,000,000 bytes of text: %d %.200s", name, rec.Code, rec.Body)
		}
	}
	rec := do(t, h, "POST", "/v1/documents", keyAcme, `{"title":"Large","text":"`+strings.Repeat("a", rag.MaxDocumentBytes+1)+`"}`)
	if rec.Code != 400 {
		t.Errorf("text above the limit: %d", rec.Code)
	}
}

func TestRateLimit(t *testing.T) {
	s := newServer(t)
	now := time.Unix(1_700_000_000, 0)
	lim := ratelimit.NewMemory(ratelimit.Params{Rate: 1, Burst: 2})
	lim.Now = func() time.Time { return now }
	s.Limiter = lim
	h := s.Handler()
	for i := 0; i < 2; i++ {
		rec := do(t, h, "POST", "/v1/search", keyAcme, `{"query":"hotel"}`)
		if rec.Code != 200 || rec.Header().Get("X-RateLimit-Limit") != "2" {
			t.Fatalf("request %d: %d %v", i, rec.Code, rec.Header())
		}
	}
	rec := do(t, h, "POST", "/v1/search", keyAcme, `{"query":"hotel"}`)
	if rec.Code != 429 || rec.Header().Get("Retry-After") != "1" || rec.Header().Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("limited: %d %v", rec.Code, rec.Header())
	}
	// Other tenants have their own bucket; reads are not limited.
	if rec := do(t, h, "POST", "/v1/search", keyOther, `{"query":"hotel"}`); rec.Code != 200 {
		t.Fatalf("other tenant: %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/documents", keyAcme, ""); rec.Code != 200 {
		t.Fatalf("list while limited: %d", rec.Code)
	}
	now = now.Add(time.Second)
	if rec := do(t, h, "POST", "/v1/search", keyAcme, `{"query":"hotel"}`); rec.Code != 200 {
		t.Fatalf("after refill: %d", rec.Code)
	}
	if !strings.Contains(do(t, h, "GET", "/metrics", "", "").Body.String(), "rag_rate_limited_total 1") {
		t.Fatal("rate limited counter not exported")
	}
}

type brokenLimiter struct{}

func (brokenLimiter) Allow(context.Context, string, int) (ratelimit.Decision, error) {
	return ratelimit.Decision{}, errors.New("redis down")
}
func (brokenLimiter) Kind() string { return "broken" }

func TestRateLimiterFailureFailsOpen(t *testing.T) {
	s := newServer(t)
	s.Limiter = brokenLimiter{}
	if rec := do(t, s.Handler(), "POST", "/v1/search", keyAcme, `{"query":"hotel"}`); rec.Code != 200 {
		t.Fatalf("got %d", rec.Code)
	}
}

func TestReadinessRequestIDsAndPanics(t *testing.T) {
	s := newServer(t)
	s.Ready["kafka"] = func(context.Context) error { return errors.New("no brokers at 10.0.0.7") }
	s.Optional = []string{"redis", "kafka"}
	h := s.Handler()
	// Questions are answered without the event bus, so the pod stays in the Service.
	rec := do(t, h, "GET", "/readyz", "", "")
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"status":"degraded"`) || !strings.Contains(rec.Body.String(), `"kafka":"error"`) || !strings.Contains(rec.Body.String(), `"store":"ok"`) {
		t.Fatalf("readyz without kafka: %d %s", rec.Code, rec.Body)
	}
	if strings.Contains(rec.Body.String(), "10.0.0.7") {
		t.Fatalf("readyz shows the error to anyone: %s", rec.Body)
	}
	// Nothing works without the store. A dependency that hangs must not hide that,
	// nor fail the store's check by using up its time.
	s.Ready["redis"] = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	rec = do(t, h, "GET", "/readyz", "", "")
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"store":"ok"`) {
		t.Fatalf("readyz with a hanging redis: %d %s", rec.Code, rec.Body)
	}
	delete(s.Ready, "redis")
	s.Ready["store"] = func(ctx context.Context) error { return cmp.Or(ctx.Err(), errors.New("no database")) }
	rec = do(t, h, "GET", "/readyz", "", "")
	if rec.Code != 503 || !strings.Contains(rec.Body.String(), `"status":"not ready"`) {
		t.Fatalf("readyz without the store: %d %s", rec.Code, rec.Body)
	}
	rec = do(t, h, "GET", "/healthz", "", "", "X-Request-ID", "abc-123")
	if rec.Header().Get("X-Request-ID") != "abc-123" {
		t.Fatalf("request id not echoed: %v", rec.Header())
	}
	rec = do(t, h, "GET", "/healthz", "", "", "X-Request-ID", "bad id\twith spaces")
	if id := rec.Header().Get("X-Request-ID"); len(id) != 24 {
		t.Fatalf("invalid request id kept or not replaced: %q", id)
	}
	// A handler panic becomes a 500 with the request id, and the server survives.
	s.Svc.Store = nil
	rec = do(t, h, "GET", "/v1/documents", keyAcme, "")
	if rec.Code != 500 || decodeBody[errorBody](t, rec).RequestID == "" {
		t.Fatalf("panic: %d %s", rec.Code, rec.Body)
	}
	m := do(t, h, "GET", "/metrics", "", "").Body.String()
	if !strings.Contains(m, `rag_http_request_duration_seconds_count{code="500",method="GET",route="/v1/documents"} 1`) {
		t.Fatalf("route metrics missing:\n%s", grep(m, "rag_http_request_duration_seconds_count"))
	}
}

func grep(s, sub string) string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if strings.Contains(l, sub) {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}
