// Author: Animesh Kumar Dubey

// Package api is the HTTP query API (net/http): semantic search, entities and
// their history, similar tickets, suggested articles with a cited answer,
// pipeline statistics and the dead-letter browser. Every /v1 route needs an
// API key, which selects the tenant; requests are rate limited per tenant.
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/metrics"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/query"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/ratelimit"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stats"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/textproc"
)

// Info describes the running configuration for /v1/stats and the UI.
type Info struct {
	Version     string `json:"version"`
	StoreKind   string `json:"store"`
	CacheKind   string `json:"embedding_cache"`
	StatsSource string `json:"stats_source"` // redis, local or none
	Embedder    string `json:"embedder"`
	EnrichModel string `json:"enrichment_model"`
	AnswerModel string `json:"answer_model"`
	// StandIn flags say which parts run on the offline stand-ins.
	EmbedderStandIn bool `json:"embedder_stand_in"`
	EnrichStandIn   bool `json:"enrichment_stand_in"`
	AnswerStandIn   bool `json:"answer_stand_in"`
}

// Server is the HTTP API.
type Server struct {
	Query    *query.Service
	Store    store.Store
	Limiter  ratelimit.Limiter
	Metrics  *metrics.Metrics
	Log      *slog.Logger
	Info     Info
	APIKeys  map[string]string // sha256 hex -> tenant
	Operator []string          // tenants that see unattributed dead letters
	CORS     []string

	// Stats sources: Redis snapshots of every pipeline process, or the local
	// collector of an embedded pipeline.
	Redis       redis.UniversalClient
	RedisPrefix string
	Local       *stats.Collector

	// Ready reports extra readiness (for example the embedded pipeline); may be nil.
	Ready func(ctx context.Context) error
}

type ctxKey int

const tenantKey ctxKey = 1

func tenantOf(r *http.Request) string { s, _ := r.Context().Value(tenantKey).(string); return s }

// Handler builds the router with its middleware.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.Metrics.Registry, promhttp.HandlerOpts{}))

	v1 := func(pattern string, h http.HandlerFunc) {
		route := pattern[strings.IndexByte(pattern, ' ')+1:]
		mux.Handle(pattern, s.observe(route, s.auth(s.limit(h))))
	}
	v1("GET /v1/stats", s.stats)
	v1("POST /v1/search", s.search)
	v1("GET /v1/entities", s.listEntities)
	v1("GET /v1/entities/{id}", s.getEntity)
	v1("GET /v1/entities/{id}/history", s.history)
	v1("GET /v1/tickets/{id}/similar", s.similar)
	v1("GET /v1/tickets/{id}/suggestions", s.suggestions)
	v1("POST /v1/suggest", s.suggest)
	v1("GET /v1/dlq", s.dlq)
	return s.recoverer(s.requestID(s.cors(mux)))
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	checks := map[string]string{}
	ok := true
	// the reason goes to the log: a driver's error names hosts, users and databases,
	// and this route needs no API key
	check := func(name string, err error) bool {
		if err != nil {
			s.Log.Warn("readiness check failed", "check", name, "err", err)
			checks[name] = "unavailable"
			return false
		}
		checks[name] = "ok"
		return true
	}
	ok = check("store", s.Store.Ping(ctx))
	if s.Ready != nil {
		if err := s.Ready(ctx); err != nil {
			checks["pipeline"], ok = err.Error(), false
		} else {
			checks["pipeline"] = "ok"
		}
	}
	if s.Redis != nil {
		// reported, but not required: without Redis every route still works
		rctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
		defer cancel()
		check("redis", s.Redis.Ping(rctx).Err())
	}
	code := http.StatusOK
	if !ok {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]any{"ready": ok, "checks": checks})
}

// errorBody is every error response.
type errorBody struct {
	Error     string `json:"error"`
	Message   string `json:"message"`
	RequestID string `json:"request_id,omitempty"`
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, r *http.Request, code int, kind, msg string) {
	writeJSON(w, code, errorBody{Error: kind, Message: msg, RequestID: w.Header().Get("X-Request-Id")})
}

func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, query.ErrInvalid):
		writeError(w, r, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, domain.ErrNotFound):
		writeError(w, r, http.StatusNotFound, "not_found", "no such entity for this tenant")
	case errors.Is(err, context.Canceled):
		writeError(w, r, 499, "cancelled", "the client went away")
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, r, http.StatusGatewayTimeout, "timeout", "the request took too long")
	default:
		s.Log.Error("request failed", "path", r.URL.Path, "err", err, "request_id", w.Header().Get("X-Request-Id"))
		writeError(w, r, http.StatusInternalServerError, "internal", "the request failed; see the server log")
	}
}

// --- middleware ---

func (s *Server) requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-Id")
		if id == "" || len(id) > 64 {
			var b [8]byte
			_, _ = rand.Read(b[:])
			id = hex.EncodeToString(b[:])
		}
		w.Header().Set("X-Request-Id", id)
		next.ServeHTTP(w, r)
	})
}

func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler {
					panic(v)
				}
				s.Log.Error("panic", "path", r.URL.Path, "panic", v, "stack", string(debug.Stack()))
				writeError(w, r, http.StatusInternalServerError, "internal", "the request failed; see the server log")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// cors allows the configured origins only (none by default: the UI's nginx
// proxies /api/ on the same origin).
func (s *Server) cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" && (slices.Contains(s.CORS, origin) || slices.Contains(s.CORS, "*")) {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-API-Key, Authorization, X-Request-Id")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Expose-Headers", "X-Request-Id, Retry-After, X-RateLimit-Remaining")
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.code = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *Server) observe(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.Metrics.HTTPDuration.WithLabelValues(route, r.Method, strconv.Itoa(rec.code)).Observe(time.Since(start).Seconds())
	})
}

func apiKey(r *http.Request) string {
	if k := r.Header.Get("X-API-Key"); k != "" {
		return k
	}
	if a := r.Header.Get("Authorization"); strings.HasPrefix(a, "Bearer ") {
		return strings.TrimPrefix(a, "Bearer ")
	}
	return ""
}

func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := apiKey(r)
		if key == "" {
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "send an API key in the X-API-Key header")
			return
		}
		tenant, ok := s.APIKeys[config.HashKey(key)]
		if !ok {
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "unknown API key")
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), tenantKey, tenant)))
	})
}

func (s *Server) limit(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lctx, cancel := context.WithTimeout(r.Context(), time.Second)
		d, err := s.Limiter.Allow(lctx, tenantOf(r))
		cancel()
		if err != nil {
			// fail open: a limiter outage must not take the API down
			s.Log.Warn("rate limiter unavailable; allowing the request", "err", err)
			next(w, r)
			return
		}
		w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(d.Remaining))
		if !d.Allowed {
			s.Metrics.RateLimited.Inc()
			secs := max(1, int((d.RetryAfter+time.Second-1)/time.Second))
			w.Header().Set("Retry-After", strconv.Itoa(secs))
			writeError(w, r, http.StatusTooManyRequests, "rate_limited", fmt.Sprintf("too many requests for this tenant; retry in %d s", secs))
			return
		}
		next(w, r)
	})
}

// --- handlers ---

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_json", err.Error())
		return false
	}
	return true
}

func intParam(r *http.Request, name string, def int) (int, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%w: %s must be a non-negative integer", query.ErrInvalid, name)
	}
	return n, nil
}

func validID(id string) bool {
	if len(id) == 0 || len(id) > 20 {
		return false
	}
	for _, c := range id {
		if !(c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

func (s *Server) pathID(w http.ResponseWriter, r *http.Request) (string, bool) {
	id := r.PathValue("id")
	if !validID(id) {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "entity ids look like TCK-000123 or KB-0101")
		return "", false
	}
	return id, true
}

func (s *Server) search(w http.ResponseWriter, r *http.Request) {
	var req query.SearchRequest
	if !decode(w, r, &req) {
		return
	}
	res, err := s.Query.Search(r.Context(), tenantOf(r), req)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// EntityList is GET /v1/entities.
type EntityList struct {
	Entities []domain.Entity `json:"entities"`
	Total    int             `json:"total"`
	Limit    int             `json:"limit"`
	Offset   int             `json:"offset"`
}

func (s *Server) listEntities(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	kind := q.Get("kind")
	if kind != "" && kind != domain.KindTicket && kind != domain.KindArticle {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "kind must be ticket or article")
		return
	}
	limit, err := intParam(r, "limit", 20)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	offset, err := intParam(r, "offset", 0)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	limit = min(max(limit, 1), 100)
	list, total, err := s.Store.List(r.Context(), tenantOf(r), domain.ListQuery{Kind: kind, Limit: limit, Offset: offset,
		IncludeDeleted: q.Get("include_deleted") == "true"})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if list == nil {
		list = []domain.Entity{}
	}
	writeJSON(w, http.StatusOK, EntityList{Entities: list, Total: total, Limit: limit, Offset: offset})
}

func (s *Server) getEntity(w http.ResponseWriter, r *http.Request) {
	id, ok := s.pathID(w, r)
	if !ok {
		return
	}
	e, err := s.Store.Get(r.Context(), tenantOf(r), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, e)
}

func (s *Server) history(w http.ResponseWriter, r *http.Request) {
	id, ok := s.pathID(w, r)
	if !ok {
		return
	}
	limit, err := intParam(r, "limit", 50)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	h, err := s.Query.History(r.Context(), tenantOf(r), id, limit)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"entity_id": id, "versions": h})
}

func (s *Server) similar(w http.ResponseWriter, r *http.Request) {
	id, ok := s.pathID(w, r)
	if !ok {
		return
	}
	k, err := intParam(r, "k", 5)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	res, err := s.Query.Similar(r.Context(), tenantOf(r), id, k)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) suggestions(w http.ResponseWriter, r *http.Request) {
	id, ok := s.pathID(w, r)
	if !ok {
		return
	}
	k, err := intParam(r, "k", 3)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	res, err := s.Query.SuggestForTicket(r.Context(), tenantOf(r), id, k)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) suggest(w http.ResponseWriter, r *http.Request) {
	var req query.SuggestRequest
	if !decode(w, r, &req) {
		return
	}
	res, err := s.Query.Suggest(r.Context(), tenantOf(r), req)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// DLQList is GET /v1/dlq.
type DLQList struct {
	DeadLetters []domain.DeadLetter `json:"dead_letters"`
	// IncludesUnattributed is true for operator tenants.
	IncludesUnattributed bool `json:"includes_unattributed"`
}

func (s *Server) dlq(w http.ResponseWriter, r *http.Request) {
	limit, err := intParam(r, "limit", 50)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	tenant := tenantOf(r)
	op := slices.Contains(s.Operator, tenant)
	list, err := s.Store.DeadLetters(r.Context(), tenant, op, min(max(limit, 1), 200))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if list == nil {
		list = []domain.DeadLetter{}
	}
	for i := range list { // rows written by an earlier version were stored as they came
		d := &list[i]
		d.Payload = textproc.RedactJSON(d.Payload)
		d.ErrorMessage, _ = textproc.Redact(d.ErrorMessage)
		d.Key, _ = textproc.Redact(d.Key)
		if msg, ok := d.Headers[stream.DLTErrorMessage]; ok {
			d.Headers = maps.Clone(d.Headers)
			d.Headers[stream.DLTErrorMessage], _ = textproc.Redact(msg)
		}
	}
	writeJSON(w, http.StatusOK, DLQList{DeadLetters: list, IncludesUnattributed: op})
}

// StatsResponse is GET /v1/stats.
type StatsResponse struct {
	Pipeline stats.Aggregate   `json:"pipeline"`
	Index    domain.StoreStats `json:"index"`
	Info     Info              `json:"info"`
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	var snaps []stats.Snapshot
	info := s.Info
	switch {
	case s.Redis != nil:
		rctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		got, err := stats.ReadRedis(rctx, s.Redis, s.RedisPrefix, 30*time.Second, now)
		cancel()
		if err != nil {
			s.Log.Warn("pipeline stats unavailable in Redis", "err", err)
		}
		snaps, info.StatsSource = got, "redis"
	case s.Local != nil:
		snaps, info.StatsSource = []stats.Snapshot{s.Local.Snapshot()}, "local"
	default:
		info.StatsSource = "none"
	}
	idx, err := s.Store.Stats(r.Context(), tenantOf(r))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, StatsResponse{Pipeline: stats.Merge(snaps, now), Index: idx, Info: info})
}
