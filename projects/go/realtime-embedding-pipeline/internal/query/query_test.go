// Tests for queries: search ranking and validation, similar tickets,
// suggestions and answer citations.
//
// Author: Animesh Kumar Dubey

package query

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/chunk"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embcache"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/llm"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/schema"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/memstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/storetest"
)

var t0 = time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC)

func service(t *testing.T) *Service {
	t.Helper()
	s := memstore.New()
	for _, r := range []struct{ id, kind, title, body, cat string }{
		{"TCK-000001", domain.KindTicket, "Card charged twice", "Our card was charged twice for the renewal. Refund the duplicate.", "billing"},
		{"TCK-000002", domain.KindTicket, "Duplicate renewal charge", "Two charges for one renewal on the card. Please refund.", "billing"},
		{"TCK-000003", domain.KindTicket, "SSO login error", "SAML single sign-on fails with invalid audience.", "authentication"},
		{"KB-0101", domain.KindArticle, "Why was my card charged twice?", "Symptoms: two charges on the card.\n\nResolution: Wait five days for the pending charge to drop, or request a refund of the duplicate charge.", "billing"},
		{"KB-0201", domain.KindArticle, "Fixing SAML SSO errors", "Symptoms: invalid audience at single sign-on.\n\nResolution: Set the entity id to the workspace URL.", "authentication"},
	} {
		if _, err := s.Apply(context.Background(), storetest.Rec(t, "demo", r.id, r.kind, 1, r.title, r.body, r.cat, "neutral", t0)); err != nil {
			t.Fatal(err)
		}
	}
	return &Service{Store: s, Embedder: embed.Hashing{D: 384}, Cache: embcache.NewMemory(100),
		Chunker: chunk.Chunker{MaxTokens: 40, Overlap: 5}, Candidates: 50, MinArticleScore: 0.1}
}

func TestSearchRanksAndValidates(t *testing.T) {
	s := service(t)
	ctx := context.Background()
	res, err := s.Search(ctx, "demo", SearchRequest{Query: "charged twice refund", K: 2})
	if err != nil || len(res.Hits) != 2 || res.Hits[0].Category != "billing" || res.Embedder != "hashing-stand-in-384" {
		t.Fatalf("%+v %v", res, err)
	}
	res, _ = s.Search(ctx, "demo", SearchRequest{Query: "charged twice", Filter: domain.Filter{Kinds: []string{domain.KindArticle}}})
	for _, h := range res.Hits {
		if h.Kind != domain.KindArticle {
			t.Fatal("kind filter ignored")
		}
	}
	res, _ = s.Search(ctx, "demo", SearchRequest{Query: "mail me at jo@example.com"})
	if strings.Contains(res.Query, "jo@example.com") {
		t.Fatal("the query was not redacted")
	}
	for _, bad := range []SearchRequest{{Query: " "}, {Query: "x", Filter: domain.Filter{Category: "weather"}},
		{Query: "x", Filter: domain.Filter{Kinds: []string{"faq"}}}, {Query: "x", Filter: domain.Filter{From: t0, To: t0}}} {
		if _, err := s.Search(ctx, "demo", bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("%+v: %v", bad, err)
		}
	}
}

func TestSimilarAndSuggestions(t *testing.T) {
	s := service(t)
	ctx := context.Background()
	sim, err := s.Similar(ctx, "demo", "TCK-000001", 1)
	if err != nil || len(sim.Hits) != 1 || sim.Hits[0].EntityID != "TCK-000002" {
		t.Fatalf("%+v %v", sim, err)
	}
	if _, err := s.Similar(ctx, "demo", "KB-0101", 1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("article as ticket: %v", err)
	}
	if _, err := s.Similar(ctx, "demo", "TCK-404", 1); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
	sug, err := s.SuggestForTicket(ctx, "demo", "TCK-000003", 2)
	if err != nil || sug.Articles[0].EntityID != "KB-0201" {
		t.Fatalf("%+v %v", sug, err)
	}
	a := sug.Answer
	if !a.StandIn || a.Answerer != ExtractiveName || !strings.Contains(a.Text, "entity id") || a.Citations[0].EntityID != "KB-0201" || !strings.Contains(a.Text, "[1]") {
		t.Fatalf("answer %+v", a)
	}
	sug, err = s.Suggest(ctx, "demo", SuggestRequest{Title: "Charged two times", Body: "We see two charges on our card for the renewal."})
	if err != nil || sug.Articles[0].EntityID != "KB-0101" {
		t.Fatalf("%+v %v", sug, err)
	}
	if _, err := s.Suggest(ctx, "demo", SuggestRequest{}); !errors.Is(err, ErrInvalid) {
		t.Fatal("empty suggest accepted")
	}
	h, err := s.History(ctx, "demo", "TCK-000001", 0)
	if err != nil || len(h) != 1 {
		t.Fatalf("history %v %v", h, err)
	}
}

type chat struct{ reply string }

func (c chat) Name() string { return "fake:chat" }
func (c chat) Complete(context.Context, llm.Request) (llm.Response, error) {
	return llm.Response{Text: c.reply}, nil
}

func TestLLMAnswerCitationsAreChecked(t *testing.T) {
	src := []Source{{N: 1, EntityID: "KB-0101", Title: "Charged twice", Body: "Resolution: wait."}, {N: 2, EntityID: "KB-0102", Title: "Invoices", Body: "x"}}
	mk := func(reply string) Answer {
		l := &LLMAnswerer{Chat: chat{reply}, Validator: schema.MustNew(), Retry: retry.Policy{MaxAttempts: 1}}
		return l.Answer(context.Background(), Question{Title: "t", Body: "b"}, src)
	}
	a := mk(`{"answer":"Wait for the pending charge to drop [1].","citations":[1]}`)
	if a.StandIn || a.Fallback || len(a.Citations) != 1 || a.Citations[0].EntityID != "KB-0101" || a.Answerer != "fake:chat" {
		t.Fatalf("%+v", a)
	}
	for _, bad := range []string{
		`{"answer":"See [3].","citations":[3]}`, // out of range
		`{"answer":"See [5].","citations":[1]}`, // text cites an unknown article
		`not json`,
	} {
		if a := mk(bad); !a.Fallback || !a.StandIn || a.Citations[0].EntityID != "KB-0101" {
			t.Errorf("%s: %+v", bad, a)
		}
	}
	// the articles do not answer the ticket: the prompt asks for no citation, so none is needed
	if a := mk(`{"answer":"The articles do not cover this.","citations":[]}`); a.Fallback || a.StandIn ||
		a.Text != "The articles do not cover this." || len(a.Citations) != 0 {
		t.Errorf("honest answer: %+v", a)
	}
	if a := (Extractive{}).Answer(context.Background(), Question{}, nil); len(a.Citations) != 0 || a.Text == "" {
		t.Fatal("no-source answer")
	}
}
