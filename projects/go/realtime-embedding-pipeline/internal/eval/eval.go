// Author: Animesh Kumar Dubey

// Package eval measures retrieval quality on the labelled synthetic stream:
// every ticket is about one known issue, and every issue has one knowledge
// article. Two tasks are scored with hit rate at k (the share of queries with
// at least one relevant result in the top k) and MRR@10:
//
//   - similar tickets: for each live ticket, are the nearest tickets about the same issue?
//   - article suggestions: for each live ticket, is its issue's article ranked first?
//
// A random ranking of the same candidates is scored alongside as the baseline.
package eval

import (
	"context"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/query"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/synth"
)

// Ks are the cut-offs reported.
var Ks = []int{1, 3, 5, 10}

// Scores are the metrics of one task.
type Scores struct {
	Queries int     `json:"queries"`
	Hit1    float64 `json:"hit_at_1"`
	Hit3    float64 `json:"hit_at_3"`
	Hit5    float64 `json:"hit_at_5"`
	Hit10   float64 `json:"hit_at_10"`
	MRR10   float64 `json:"mrr_at_10"`
	// Precision5 is the mean share of relevant results in the top 5.
	Precision5 float64 `json:"precision_at_5"`
}

// Task is a task's scores and its random baseline.
type Task struct {
	System Scores `json:"system"`
	Random Scores `json:"random_baseline"`
}

// Report is the evaluation result.
type Report struct {
	Tenant             string `json:"tenant"`
	Seed               uint64 `json:"seed"`
	Embedder           string `json:"embedder"`
	Tickets            int    `json:"live_tickets"`
	Articles           int    `json:"live_articles"`
	SimilarTickets     Task   `json:"similar_tickets"`
	ArticleSuggestions Task   `json:"article_suggestions"`
}

type acc struct {
	n    int
	hits map[int]int
	rr   float64
	p5   float64
}

func newAcc() *acc { return &acc{hits: map[int]int{}} }

// add scores one ranked list; rel says which ids are relevant.
func (a *acc) add(ranked []string, rel func(string) bool) {
	a.n++
	rel5 := 0
	for _, id := range ranked[:min(5, len(ranked))] {
		if rel(id) {
			rel5++
		}
	}
	a.p5 += float64(rel5) / 5
	first := 0
	for i, id := range ranked {
		if i >= 10 {
			break
		}
		if rel(id) {
			first = i + 1
			break
		}
	}
	if first > 0 {
		a.rr += 1 / float64(first)
		for _, k := range Ks {
			if first <= k {
				a.hits[k]++
			}
		}
	}
}

func (a *acc) scores() Scores {
	return Scores{Queries: a.n, Hit1: round4(ratio(a.hits[1], a.n)), Hit3: round4(ratio(a.hits[3], a.n)),
		Hit5: round4(ratio(a.hits[5], a.n)), Hit10: round4(ratio(a.hits[10], a.n)),
		MRR10: round4(a.rr / float64(max(a.n, 1))), Precision5: round4(a.p5 / float64(max(a.n, 1)))}
}

func ratio(a, b int) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}

func round4(x float64) float64 { return float64(int64(x*10000+0.5)) / 10000 }

// Run scores the index of tenant against the labels.
func Run(ctx context.Context, svc *query.Service, labels synth.Labels, tenant string) (Report, error) {
	articleOf := map[string]string{}
	for _, is := range synth.Issues {
		articleOf[is.Key] = is.Article.ID
	}
	var tickets, articles []string
	for key, kind := range labels.Kind {
		t, id, _ := strings.Cut(key, "/")
		if t != tenant || labels.Deleted[key] {
			continue
		}
		if kind == domain.KindTicket {
			tickets = append(tickets, id)
		} else {
			articles = append(articles, id)
		}
	}
	sort.Strings(tickets)
	sort.Strings(articles)
	issue := func(id string) string { return labels.Issue[domain.Key(tenant, id)] }
	rep := Report{Tenant: tenant, Seed: labels.Seed, Embedder: svc.Embedder.Name(), Tickets: len(tickets), Articles: len(articles)}
	rng := rand.New(rand.NewPCG(labels.Seed, 99))

	sim, simRand := newAcc(), newAcc()
	sug, sugRand := newAcc(), newAcc()
	for _, id := range tickets {
		is := issue(id)
		peers := 0
		for _, o := range tickets {
			if o != id && issue(o) == is {
				peers++
			}
		}
		rel := func(x string) bool { return issue(x) == is }
		if peers > 0 {
			res, err := svc.Similar(ctx, tenant, id, 10)
			if err != nil {
				return rep, err
			}
			sim.add(ids(res.Hits), rel)
			others := slices.DeleteFunc(slices.Clone(tickets), func(x string) bool { return x == id })
			rng.Shuffle(len(others), func(i, j int) { others[i], others[j] = others[j], others[i] })
			simRand.add(others, rel)
		}
		want := articleOf[is]
		if want == "" || !slices.Contains(articles, want) {
			continue
		}
		vec, err := svc.Store.EntityVector(ctx, tenant, id)
		if err != nil {
			return rep, err
		}
		hits, err := svc.Store.SearchEntities(ctx, tenant, vec, domain.Filter{Kinds: []string{domain.KindArticle}}, 10)
		if err != nil {
			return rep, err
		}
		isWant := func(x string) bool { return x == want }
		sug.add(ids(hits), isWant)
		shuffled := slices.Clone(articles)
		rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		sugRand.add(shuffled, isWant)
	}
	rep.SimilarTickets = Task{System: sim.scores(), Random: simRand.scores()}
	rep.ArticleSuggestions = Task{System: sug.scores(), Random: sugRand.scores()}
	return rep, nil
}

func ids(hits []domain.Hit) []string {
	out := make([]string, len(hits))
	for i, h := range hits {
		out[i] = h.EntityID
	}
	return out
}
