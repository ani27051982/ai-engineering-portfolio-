// Tests for the retrieval evaluation: metric accumulation and scoring a small
// labelled index.
//
// Author: Animesh Kumar Dubey

package eval

import (
	"context"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/query"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/memstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store/storetest"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/synth"
)

func TestAccumulatorScores(t *testing.T) {
	a := newAcc()
	rel := func(id string) bool { return id == "x" }
	a.add([]string{"x", "a"}, rel)      // first
	a.add([]string{"a", "b", "x"}, rel) // third
	a.add([]string{"a"}, rel)           // miss
	s := a.scores()
	if s.Queries != 3 || s.Hit1 != 0.3333 || s.Hit3 != 0.6667 || s.MRR10 != round4((1+1.0/3)/3) {
		t.Fatalf("%+v", s)
	}
}

func TestRunScoresASmallLabelledIndex(t *testing.T) {
	ctx := context.Background()
	labels := synth.Labels{Seed: 1, Issue: map[string]string{}, Kind: map[string]string{}, Deleted: map[string]bool{}}
	st := memstore.New()
	t0 := time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC)
	add := func(id, kind, issue, title, body string) {
		key := domain.Key("demo", id)
		labels.Issue[key], labels.Kind[key] = issue, kind
		if _, err := st.Apply(ctx, storetest.Rec(t, "demo", id, kind, 1, title, body, "other", "neutral", t0)); err != nil {
			t.Fatal(err)
		}
	}
	bill, sso := synth.Issues[0], synth.Issues[3]
	add("TCK-000001", domain.KindTicket, bill.Key, "Charged twice", "Our card was charged twice for the renewal.")
	add("TCK-000002", domain.KindTicket, bill.Key, "Duplicate charge", "Two identical charges for one renewal on the card.")
	add("TCK-000003", domain.KindTicket, sso.Key, "SSO broken", "SAML single sign-on fails with an invalid audience.")
	add("TCK-000004", domain.KindTicket, sso.Key, "Cannot log in with SAML", "Single sign-on login shows invalid audience error.")
	add(bill.Article.ID, domain.KindArticle, bill.Key, bill.Article.Title, bill.Article.Symptoms+" "+bill.Article.Resolution)
	add(sso.Article.ID, domain.KindArticle, sso.Key, sso.Article.Title, sso.Article.Symptoms+" "+sso.Article.Resolution)
	svc := &query.Service{Store: st, Embedder: embed.Hashing{D: 384}}
	rep, err := Run(ctx, svc, labels, "demo")
	if err != nil {
		t.Fatal(err)
	}
	if rep.Tickets != 4 || rep.Articles != 2 || rep.SimilarTickets.System.Queries != 4 || rep.ArticleSuggestions.System.Queries != 4 {
		t.Fatalf("%+v", rep)
	}
	if rep.SimilarTickets.System.Hit1 != 1 || rep.ArticleSuggestions.System.Hit1 != 1 {
		t.Fatalf("system %+v %+v", rep.SimilarTickets.System, rep.ArticleSuggestions.System)
	}
}
