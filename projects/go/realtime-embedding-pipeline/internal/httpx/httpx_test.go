// Tests for the shared JSON POST helper: Retry-After handling and exhausting
// retries on server errors.
//
// Author: Animesh Kumar Dubey

package httpx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
)

func TestRetryAfterIsHonoured(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "2")
			w.WriteHeader(429)
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	var slept []time.Duration
	p := Poster{Retry: retry.Policy{MaxAttempts: 3, Base: time.Millisecond, Max: time.Millisecond,
		Sleep: func(_ context.Context, d time.Duration) error { slept = append(slept, d); return nil }}}
	var out struct{ OK bool }
	if err := p.PostJSON(context.Background(), srv.URL, nil, map[string]int{"a": 1}, &out); err != nil || !out.OK {
		t.Fatalf("%v %+v", err, out)
	}
	if len(slept) != 1 || slept[0] != 2*time.Second {
		t.Fatalf("slept %v, want the 2s Retry-After", slept)
	}
}

func TestServerErrorsExhaustRetries(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); w.WriteHeader(503) }))
	defer srv.Close()
	p := Poster{Retry: retry.Policy{MaxAttempts: 3, Base: time.Millisecond, Max: time.Millisecond}}
	err := p.PostJSON(context.Background(), srv.URL, nil, struct{}{}, &struct{}{})
	if !IsAPIError(err, 503) || calls.Load() != 3 {
		t.Fatalf("%v after %d calls", err, calls.Load())
	}
}

func TestAnAnswerThatBreaksOffIsTriedAgain(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Length", "11") // the connection closes after 5
			_, _ = w.Write([]byte(`{"ok"`))
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	p := Poster{Retry: retry.Policy{MaxAttempts: 3, Base: time.Millisecond, Max: time.Millisecond}}
	var out struct{ OK bool }
	if err := p.PostJSON(context.Background(), srv.URL, nil, struct{}{}, &out); err != nil || !out.OK {
		t.Fatalf("%v after %d calls", err, calls.Load())
	}
}
