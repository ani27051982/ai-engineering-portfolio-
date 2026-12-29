// Author: Animesh Kumar Dubey

// Package api is the HTTP interface: JSON endpoints for documents, search and
// answers, a Server-Sent Events endpoint that streams an answer as it is
// generated, health and readiness probes and Prometheus metrics. Routing uses the
// standard library's method and path patterns.
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/metrics"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/rag"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/ratelimit"
)

// Server holds the handlers' dependencies.
type Server struct {
	Svc     *rag.Service
	Limiter ratelimit.Limiter // nil: no rate limit
	Metrics *metrics.Metrics
	Log     *slog.Logger
	// APIKeys maps the SHA-256 of an API key to its tenant (config.ParseAPIKeys).
	APIKeys map[string]string
	// Ready lists dependency checks for /readyz by name.
	Ready map[string]func(context.Context) error
	// Optional names the checks whose failure is reported but keeps the service
	// ready, because it goes on answering without them.
	Optional []string
	// AskTimeout bounds one answer, streaming included.
	AskTimeout time.Duration
	// Info is reported by /readyz.
	Info map[string]string
}

type ctxKey int

const (
	tenantKey ctxKey = iota
	requestIDKey
)

// TenantFrom returns the authenticated tenant.
func TenantFrom(ctx context.Context) string { s, _ := ctx.Value(tenantKey).(string); return s }

// RequestIDFrom returns the request id.
func RequestIDFrom(ctx context.Context) string { s, _ := ctx.Value(requestIDKey).(string); return s }

// Handler builds the routed handler with its middleware.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.Metrics.Registry, promhttp.HandlerOpts{}))

	mux.Handle("POST /v1/documents", s.tenant(s.limited(http.HandlerFunc(s.postDocument))))
	mux.Handle("GET /v1/documents", s.tenant(http.HandlerFunc(s.listDocuments)))
	mux.Handle("GET /v1/documents/{id}", s.tenant(http.HandlerFunc(s.getDocument)))
	mux.Handle("DELETE /v1/documents/{id}", s.tenant(s.limited(http.HandlerFunc(s.deleteDocument))))
	mux.Handle("GET /v1/stats", s.tenant(http.HandlerFunc(s.stats)))
	mux.Handle("POST /v1/search", s.tenant(s.limited(http.HandlerFunc(s.search))))
	mux.Handle("POST /v1/ask", s.tenant(s.limited(http.HandlerFunc(s.ask))))
	mux.Handle("POST /v1/ask/stream", s.tenant(s.limited(http.HandlerFunc(s.askStream))))
	// recoverer is inside instrument, so a panicking request is still counted as a 500.
	return s.requestID(s.instrument(s.recoverer(mux)))
}

// ---- middleware ----

func newRequestID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func validRequestID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.') {
			return false
		}
	}
	return true
}

func (s *Server) requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if !validRequestID(id) {
			id = newRequestID()
		}
		w.Header().Set("X-Request-ID", id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey, id)))
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (w *statusRecorder) WriteHeader(code int) {
	if !w.wrote {
		w.status, w.wrote = code, true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusRecorder) Write(b []byte) (int, error) {
	if !w.wrote {
		w.status, w.wrote = http.StatusOK, true
	}
	return w.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach Flush on the real writer.
func (w *statusRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (s *Server) instrument(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		route := r.Pattern // set by ServeMux on this request
		if route == "" {
			route = "unmatched"
		} else if _, path, ok := strings.Cut(route, " "); ok {
			route = path
		}
		d := time.Since(start)
		s.Metrics.HTTPDuration.WithLabelValues(route, r.Method, strconv.Itoa(rec.status)).Observe(d.Seconds())
		if route != "/healthz" && route != "/readyz" && route != "/metrics" {
			s.Log.Info("request", "method", r.Method, "route", route, "status", rec.status,
				"duration_ms", float64(d.Microseconds())/1000, "request_id", RequestIDFrom(r.Context()))
		}
	})
}

func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler {
					panic(v)
				}
				s.Log.Error("panic", "value", fmt.Sprint(v), "stack", string(debug.Stack()), "request_id", RequestIDFrom(r.Context()))
				if rec, ok := w.(*statusRecorder); ok && rec.wrote {
					return // part of a response is out; a second one inside it helps nobody
				}
				writeError(w, http.StatusInternalServerError, "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// tenant authenticates X-API-Key. Only SHA-256 hashes of keys are held, and the
// lookup is by hash, so lookup timing says nothing useful about a key.
func (s *Server) tenant(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-API-Key")
		if key == "" {
			writeError(w, http.StatusUnauthorized, "missing X-API-Key header")
			return
		}
		tenant, ok := s.APIKeys[config.HashKey(key)]
		if !ok {
			writeError(w, http.StatusUnauthorized, "invalid API key")
			return
		}
		r.Header.Del("X-API-Key")
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), tenantKey, tenant)))
	})
}

// limited applies the per tenant token bucket. If the limiter itself fails (Redis
// down), the request is allowed and the error logged: availability over strictness.
func (s *Server) limited(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.Limiter == nil {
			next.ServeHTTP(w, r)
			return
		}
		d, err := s.Limiter.Allow(r.Context(), TenantFrom(r.Context()), 1)
		if err != nil {
			s.Log.Warn("rate limiter unavailable; allowing request", "err", err)
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("X-RateLimit-Limit", strconv.Itoa(d.Limit))
		w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(max(d.Remaining, 0)))
		if !d.Allowed {
			s.Metrics.RateLimited.Inc()
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(max(d.RetryAfter.Seconds(), 1)))))
			writeError(w, http.StatusTooManyRequests, "rate limit exceeded for this tenant")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// ---- helpers ----

type errorBody struct {
	Error     string `json:"error"`
	RequestID string `json:"request_id,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorBody{Error: msg, RequestID: w.Header().Get("X-Request-ID")})
}

// fail maps service errors to statuses; unexpected errors are logged, not shown.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	var ve *rag.ValidationError
	switch {
	case errors.As(err, &ve):
		writeError(w, http.StatusBadRequest, ve.Msg)
	case errors.Is(err, domain.ErrNotFound):
		writeError(w, http.StatusNotFound, "not found")
	case errors.Is(err, rag.ErrUnavailable):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, "the request took too long")
	default:
		s.Log.Error("request failed", "err", err, "request_id", RequestIDFrom(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

// decode reads a JSON body of at most limit bytes, rejecting unknown fields.
func decode(w http.ResponseWriter, r *http.Request, limit int64, v any) error {
	if ct := r.Header.Get("Content-Type"); ct != "" && !strings.HasPrefix(ct, "application/json") {
		return &rag.ValidationError{Msg: "Content-Type must be application/json"}
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return &rag.ValidationError{Msg: fmt.Sprintf("body is larger than %d bytes", limit)}
		}
		return &rag.ValidationError{Msg: "invalid JSON: " + err.Error()}
	}
	if dec.More() {
		return &rag.ValidationError{Msg: "body must contain a single JSON object"}
	}
	return nil
}

// ---- handlers ----

func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	checks := map[string]string{}
	status, word := http.StatusOK, "ready"
	// All at once, so that a dependency that hangs does not use up the others' time.
	type result struct {
		name string
		err  error
	}
	results := make(chan result, len(s.Ready))
	for name, check := range s.Ready {
		go func() { results <- result{name, check(ctx)} }()
	}
	for range s.Ready {
		res := <-results
		if res.err == nil {
			checks[res.name] = "ok"
			continue
		}
		// The route needs no key, and the error can name hosts, users and databases.
		checks[res.name] = "error"
		s.Log.Warn("readiness check failed", "check", res.name, "err", res.err)
		if !slices.Contains(s.Optional, res.name) {
			status, word = http.StatusServiceUnavailable, "not ready"
		} else if status == http.StatusOK {
			word = "degraded"
		}
	}
	writeJSON(w, status, map[string]any{"status": word, "checks": checks, "info": s.Info})
}

// maxDocumentBody leaves room for JSON escapes: a line break or quote takes 2 bytes
// for 1, and clients that escape everything beyond ASCII take 6 for 2.
const maxDocumentBody = 3*rag.MaxDocumentBytes + 64*1024

func (s *Server) postDocument(w http.ResponseWriter, r *http.Request) {
	var in rag.DocumentInput
	if err := decode(w, r, maxDocumentBody, &in); err != nil {
		s.fail(w, r, err)
		return
	}
	res, err := s.Svc.Submit(r.Context(), TenantFrom(r.Context()), in, RequestIDFrom(r.Context()))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	res.Document.Body = ""
	switch {
	case res.Queued:
		w.Header().Set("Location", "/v1/documents/"+res.Document.ID)
		writeJSON(w, http.StatusAccepted, res)
	case res.Outcome == "unchanged":
		writeJSON(w, http.StatusOK, res)
	default:
		writeJSON(w, http.StatusCreated, res)
	}
}

func (s *Server) listDocuments(w http.ResponseWriter, r *http.Request) {
	docs, err := s.Svc.Store.ListDocuments(r.Context(), TenantFrom(r.Context()))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"documents": docs})
}

func (s *Server) getDocument(w http.ResponseWriter, r *http.Request) {
	d, err := s.Svc.Store.GetDocument(r.Context(), TenantFrom(r.Context()), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if r.URL.Query().Get("body") != "true" {
		d.Body = ""
	}
	writeJSON(w, http.StatusOK, d)
}

func (s *Server) deleteDocument(w http.ResponseWriter, r *http.Request) {
	rev, err := s.Svc.Delete(r.Context(), TenantFrom(r.Context()), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": r.PathValue("id"), "revision": rev})
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	st, err := s.Svc.Store.Stats(r.Context(), TenantFrom(r.Context()))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) search(w http.ResponseWriter, r *http.Request) {
	var req rag.SearchRequest
	if err := decode(w, r, 64*1024, &req); err != nil {
		s.fail(w, r, err)
		return
	}
	ctx, cancel := s.askContext(r)
	defer cancel()
	res, err := s.Svc.Search(ctx, TenantFrom(r.Context()), req)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) askContext(r *http.Request) (context.Context, context.CancelFunc) {
	if s.AskTimeout > 0 {
		return context.WithTimeout(r.Context(), s.AskTimeout)
	}
	return context.WithCancel(r.Context())
}

func (s *Server) ask(w http.ResponseWriter, r *http.Request) {
	var req rag.AskRequest
	if err := decode(w, r, 64*1024, &req); err != nil {
		s.fail(w, r, err)
		return
	}
	ctx, cancel := s.askContext(r)
	defer cancel()
	res, err := s.Svc.Ask(ctx, TenantFrom(r.Context()), req, nil)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if res.Cached {
		w.Header().Set("X-Cache", "hit")
	} else {
		w.Header().Set("X-Cache", "miss")
	}
	writeJSON(w, http.StatusOK, res)
}

// askStream answers over Server-Sent Events: retrieval, token..., citations,
// done. Errors before the first event are ordinary JSON errors; later ones are
// an "error" event, since the status line has already been sent.
func (s *Server) askStream(w http.ResponseWriter, r *http.Request) {
	var req rag.AskRequest
	if err := decode(w, r, 64*1024, &req); err != nil {
		s.fail(w, r, err)
		return
	}
	ctx, cancel := s.askContext(r)
	defer cancel()
	sse := &sseWriter{w: w, rc: http.NewResponseController(w)}
	fail := func() {
		_ = sse.send(rag.Event{Type: "error", Data: errorBody{Error: "the answer could not be completed", RequestID: RequestIDFrom(r.Context())}})
	}
	defer func() {
		if v := recover(); v != nil {
			if sse.started {
				fail()
			}
			panic(v) // the recoverer logs it
		}
	}()
	_, err := s.Svc.Ask(ctx, TenantFrom(r.Context()), req, sse.send)
	if err == nil {
		return
	}
	if !sse.started {
		s.fail(w, r, err)
		return
	}
	if ctx.Err() != nil && r.Context().Err() != nil {
		return // the client went away
	}
	s.Log.Error("stream failed", "err", err, "request_id", RequestIDFrom(r.Context()))
	fail()
}

type sseWriter struct {
	w       http.ResponseWriter
	rc      *http.ResponseController
	started bool
	n       int
}

func (s *sseWriter) send(ev rag.Event) error {
	if !s.started {
		h := s.w.Header()
		h.Set("Content-Type", "text/event-stream")
		h.Set("Cache-Control", "no-cache")
		h.Set("Connection", "keep-alive")
		h.Set("X-Accel-Buffering", "no") // nginx and some ingresses buffer otherwise
		s.w.WriteHeader(http.StatusOK)
		s.started = true
	}
	data, err := json.Marshal(ev.Data)
	if err != nil {
		return err
	}
	s.n++
	if _, err := fmt.Fprintf(s.w, "id: %d\nevent: %s\ndata: %s\n\n", s.n, ev.Type, data); err != nil {
		return err
	}
	return s.rc.Flush()
}
