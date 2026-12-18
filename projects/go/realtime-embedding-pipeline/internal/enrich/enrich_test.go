// Tests for enrichment: stand-in classification, PII redaction first, fallbacks
// and retries of model errors.
//
// Author: Animesh Kumar Dubey

package enrich

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/llm"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/schema"
)

type fakeChat struct {
	replies []string
	errs    []error
	calls   int
	seen    []string
}

func (f *fakeChat) Name() string { return "fake:model" }

func (f *fakeChat) Complete(_ context.Context, r llm.Request) (llm.Response, error) {
	i := f.calls
	f.calls++
	f.seen = append(f.seen, r.User)
	if i < len(f.errs) && f.errs[i] != nil {
		return llm.Response{}, f.errs[i]
	}
	return llm.Response{Text: f.replies[min(i, len(f.replies)-1)]}, nil
}

var pol = retry.Policy{MaxAttempts: 3, Base: time.Millisecond, Max: time.Millisecond}

func TestStandInClassifiesAndSummarises(t *testing.T) {
	g := Guarded{}
	r := g.Process(context.Background(), domain.KindTicket, "Charged twice",
		"This is unacceptable and frustrating, our card was charged twice for the renewal. Please refund.")
	e := r.Enrichment
	if e.Category != "billing" || e.Sentiment != "negative" || e.Source != domain.EnrichStandIn || e.Model != StandInName || e.Summary == "" {
		t.Fatalf("%+v", e)
	}
	if Classify("SAML SSO login fails with an invalid certificate") != "authentication" || Classify("hello there") != "other" {
		t.Fatal("classify")
	}
	if Sentiment(domain.KindArticle, "terrible broken") != "neutral" {
		t.Fatal("articles are neutral")
	}
}

func TestRedactionHappensBeforeTheModel(t *testing.T) {
	f := &fakeChat{replies: []string{`{"summary":"Customer jo@example.com was charged twice.","category":"billing","sentiment":"negative","contains_pii":false}`}}
	g := Guarded{Primary: &LLM{Chat: f, Validator: schema.MustNew()}, Retry: pol}
	r := g.Process(context.Background(), domain.KindTicket, "Refund", "Mail jo@example.com, card 4111 1111 1111 1111.")
	if strings.Contains(f.seen[0], "jo@example.com") || strings.Contains(f.seen[0], "4111") {
		t.Fatalf("PII reached the model: %s", f.seen[0])
	}
	if strings.Contains(r.Enrichment.Summary, "jo@example.com") || r.Enrichment.Source != domain.EnrichLLM || r.Enrichment.PII["email"] != 1 {
		t.Fatalf("%+v", r.Enrichment)
	}
}

func TestInvalidModelOutputFallsBackWithoutRetrying(t *testing.T) {
	var outcomes []string
	f := &fakeChat{replies: []string{`{"summary":"x","category":"weather","sentiment":"neutral","contains_pii":false}`}}
	g := Guarded{Primary: &LLM{Chat: f, Validator: schema.MustNew()}, Retry: pol, OnAttempt: func(o string) { outcomes = append(outcomes, o) }}
	r := g.Process(context.Background(), domain.KindTicket, "Export fails", "The CSV export times out.")
	if f.calls != 1 || r.Enrichment.Source != domain.EnrichFallback || r.Enrichment.Category != "data" || r.Enrichment.Error == "" {
		t.Fatalf("calls %d %+v", f.calls, r.Enrichment)
	}
	if len(outcomes) != 1 || outcomes[0] != "invalid" {
		t.Fatalf("outcomes %v", outcomes)
	}
}

func TestTransientModelErrorsAreRetried(t *testing.T) {
	f := &fakeChat{errs: []error{errors.New("timeout"), nil},
		replies: []string{"", "```json\n{\"summary\":\"Slack alerts stopped.\",\"category\":\"integrations\",\"sentiment\":\"neutral\",\"contains_pii\":false}\n```"}}
	g := Guarded{Primary: &LLM{Chat: f, Validator: schema.MustNew()}, Retry: pol}
	r := g.Process(context.Background(), domain.KindTicket, "Slack", "Alerts stopped.")
	if r.Attempts != 2 || r.Enrichment.Source != domain.EnrichLLM || r.Enrichment.Model != "fake:model" {
		t.Fatalf("%d %+v", r.Attempts, r.Enrichment)
	}
}

func TestStandInName(t *testing.T) {
	if (StandIn{}).Name() != StandInName {
		t.Fatal(StandIn{}.Name())
	}
}
