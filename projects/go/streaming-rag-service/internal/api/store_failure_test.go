// Tests that store failures reach the client as clean errors: a broken store
// answers 500 with no detail, and an empty or malformed search body is a 400.
//
// Author: Animesh Kumar Dubey

package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store"
)

// brokenStore fails every read the list, stats and search endpoints make.
type brokenStore struct{ store.Store }

var errDisk = errors.New("disk on fire")

func (brokenStore) ListDocuments(context.Context, string) ([]domain.Document, error) {
	return nil, errDisk
}

func (brokenStore) Stats(context.Context, string) (store.Stats, error) { return store.Stats{}, errDisk }

func (brokenStore) KeywordSearch(context.Context, string, string, int, domain.Filter) ([]domain.Hit, error) {
	return nil, errDisk
}

func (brokenStore) Revision(context.Context, string) (int64, error) { return 0, errDisk }

func TestStoreFailuresAreInternalErrorsWithoutDetail(t *testing.T) {
	s := newServer(t)
	broken := brokenStore{Store: s.Svc.Store}
	s.Svc.Store = broken
	s.Svc.Retriever.Store = broken
	h := s.Handler()

	for _, c := range []struct{ method, path, body string }{
		{http.MethodGet, "/v1/documents", ""},
		{http.MethodGet, "/v1/stats", ""},
		{http.MethodPost, "/v1/search", `{"query":"hotel limit"}`},
	} {
		rec := do(t, h, c.method, c.path, keyAcme, c.body)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("%s %s: %d %s", c.method, c.path, rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "disk on fire") {
			t.Fatalf("%s %s leaks the cause: %s", c.method, c.path, rec.Body.String())
		}
		if got := decodeBody[map[string]any](t, rec)["error"]; got != "internal error" {
			t.Fatalf("%s %s: error %v", c.method, c.path, got)
		}
	}
}

func TestSearchRejectsBadBodies(t *testing.T) {
	h := newServer(t).Handler()
	for _, body := range []string{`{"query":`, `{"query":"x","nope":1}`, `{"query":""}`} {
		if rec := do(t, h, http.MethodPost, "/v1/search", keyAcme, body); rec.Code != http.StatusBadRequest {
			t.Fatalf("search %s: %d %s", body, rec.Code, rec.Body.String())
		}
	}
}

func TestAskWithoutTimeoutStillAnswers(t *testing.T) {
	s := newServer(t)
	s.AskTimeout = 0
	h := s.Handler()
	if rec := do(t, h, http.MethodPost, "/v1/documents", keyAcme, doc); rec.Code != http.StatusCreated {
		t.Fatalf("post: %d %s", rec.Code, rec.Body.String())
	}
	rec := do(t, h, http.MethodPost, "/v1/ask", keyAcme, `{"question":"What is the nightly hotel limit?"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("ask: %d %s", rec.Code, rec.Body.String())
	}
}
