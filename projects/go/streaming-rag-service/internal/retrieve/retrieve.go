// Author: Animesh Kumar Dubey

// Package retrieve combines the store's keyword and vector search into hybrid
// retrieval: both rankings are fused with weighted Reciprocal Rank Fusion, and an
// optional Maximal Marginal Relevance pass trades a little relevance for
// diversity so the answer is not built from five near-identical chunks.
package retrieve

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store"
)

// Mode selects the retrievers.
type Mode string

// Retrieval modes.
const (
	Keyword Mode = "keyword"
	Vector  Mode = "vector"
	Hybrid  Mode = "hybrid"
)

// ParseMode validates a mode name, case-insensitively ("bm25" and "fts" mean keyword).
func ParseMode(s string) (Mode, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "hybrid":
		return Hybrid, nil
	case "keyword", "bm25", "fts":
		return Keyword, nil
	case "vector":
		return Vector, nil
	}
	return "", fmt.Errorf("unknown retrieval mode %q (keyword, vector or hybrid)", s)
}

// Params tune fusion and reranking.
type Params struct {
	// Candidates is how many results each retriever contributes before fusion.
	Candidates int
	// RRFK is the Reciprocal Rank Fusion constant (60 in the original paper).
	RRFK float64
	// KeywordWeight and VectorWeight scale each retriever's 1/(k+rank) term.
	KeywordWeight, VectorWeight float64
	// MMRLambda weighs relevance against novelty (1 = relevance only).
	MMRLambda float64
}

// DefaultParams are the defaults used by the service and the evaluation.
func DefaultParams() Params {
	return Params{Candidates: 40, RRFK: 60, KeywordWeight: 1, VectorWeight: 1, MMRLambda: 0.7}
}

// Query is one retrieval request.
type Query struct {
	Tenant string
	Text   string
	// Vector is the query embedding; it is computed when nil and the mode needs it.
	Vector []float32
	K      int
	Mode   Mode
	MMR    bool
	Filter domain.Filter
}

// Result holds the ranked hits and per stage timings.
type Result struct {
	Hits     []domain.Hit
	Vector   []float32
	Timings  map[string]time.Duration
	Keywords int // keyword candidates found
	Vectors  int // vector candidates found
}

// Retriever runs queries against a store.
type Retriever struct {
	Store    store.Store
	Embedder embed.Embedder
	Params   Params
}

// Search retrieves the top q.K chunks.
func (r *Retriever) Search(ctx context.Context, q Query) (Result, error) {
	res := Result{Timings: map[string]time.Duration{}}
	if q.K <= 0 {
		return res, fmt.Errorf("retrieve: k must be positive")
	}
	p := r.Params
	cand := max(p.Candidates, q.K)
	if q.Mode == "" {
		q.Mode = Hybrid
	}
	needVec := q.Mode != Keyword
	if needVec && q.Vector == nil {
		t := time.Now()
		vecs, err := r.Embedder.Embed(ctx, []string{q.Text})
		if err != nil {
			return res, fmt.Errorf("retrieve: embed query: %w", err)
		}
		q.Vector = vecs[0]
		res.Timings["embed"] = time.Since(t)
	}
	res.Vector = q.Vector

	// Each branch records its own duration; the map is written after Wait.
	var kw, vec []domain.Hit
	var kwDur, vecDur time.Duration
	g, gctx := errgroup.WithContext(ctx)
	if q.Mode != Vector {
		g.Go(func() error {
			t := time.Now()
			var err error
			kw, err = r.Store.KeywordSearch(gctx, q.Tenant, q.Text, cand, q.Filter)
			kwDur = time.Since(t)
			return err
		})
	}
	if q.Mode != Keyword {
		g.Go(func() error {
			t := time.Now()
			var err error
			vec, err = r.Store.VectorSearch(gctx, q.Tenant, q.Vector, cand, q.Filter)
			vecDur = time.Since(t)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return res, fmt.Errorf("retrieve: %w", err)
	}
	if q.Mode != Vector {
		res.Timings["keyword"] = kwDur
	}
	if q.Mode != Keyword {
		res.Timings["vector"] = vecDur
	}
	res.Keywords, res.Vectors = len(kw), len(vec)

	var ranked []domain.Hit
	switch q.Mode {
	case Keyword:
		ranked = kw
	case Vector:
		ranked = vec
	default:
		ranked = RRF(p.RRFK, []float64{p.KeywordWeight, p.VectorWeight}, kw, vec)
	}
	if q.MMR {
		// keyword hits carry their embeddings too (both stores return them)
		ranked = MMR(ranked, q.K, p.MMRLambda)
	} else if len(ranked) > q.K {
		ranked = ranked[:q.K]
	}
	res.Hits = ranked
	return res, nil
}

// RRF fuses rankings with weighted Reciprocal Rank Fusion: each hit scores
// sum(w_i / (k + rank_i)) over the rankings it appears in. The per-retriever
// signals are kept so a fused rank can be explained. Ties break by chunk id.
func RRF(k float64, weights []float64, rankings ...[]domain.Hit) []domain.Hit {
	type acc struct {
		hit   domain.Hit
		score float64
	}
	byID := map[string]*acc{}
	var order []string
	for i, ranking := range rankings {
		w := 1.0
		if i < len(weights) {
			w = weights[i]
		}
		for rank, h := range ranking {
			id := h.Chunk.ID()
			a := byID[id]
			if a == nil {
				a = &acc{hit: domain.Hit{Chunk: h.Chunk}}
				byID[id] = a
				order = append(order, id)
			}
			a.score += w / (k + float64(rank+1))
			if h.Keyword != nil {
				a.hit.Keyword = h.Keyword
			}
			if h.Vector != nil {
				a.hit.Vector = h.Vector
			}
		}
	}
	out := make([]domain.Hit, 0, len(order))
	for _, id := range order {
		a := byID[id]
		a.hit.Score = a.score
		out = append(out, a.hit)
	}
	slices.SortStableFunc(out, func(a, b domain.Hit) int {
		if c := cmp.Compare(b.Score, a.Score); c != 0 {
			return c
		}
		return cmp.Compare(a.Chunk.ID(), b.Chunk.ID())
	})
	return out
}

// MMR greedily selects k hits maximising
// lambda * relevance - (1 - lambda) * max similarity to already selected hits,
// where relevance is the hit's rank-normalised score (1 for the top hit, falling
// linearly) and similarity is the cosine of the chunk embeddings. Hits without
// embeddings are treated as dissimilar to everything.
func MMR(hits []domain.Hit, k int, lambda float64) []domain.Hit {
	if k >= len(hits) || len(hits) == 0 {
		return hits
	}
	n := len(hits)
	rel := make([]float64, n)
	for i := range hits {
		rel[i] = 1 - float64(i)/float64(n)
	}
	selected := make([]int, 0, k)
	used := make([]bool, n)
	maxSim := make([]float64, n)
	for len(selected) < k {
		best, bestScore := -1, 0.0
		for i := range hits {
			if used[i] {
				continue
			}
			s := lambda*rel[i] - (1-lambda)*maxSim[i]
			if best < 0 || s > bestScore {
				best, bestScore = i, s
			}
		}
		used[best] = true
		selected = append(selected, best)
		for i := range hits {
			if !used[i] {
				if sim := embed.Cosine(hits[i].Chunk.Embedding, hits[best].Chunk.Embedding); sim > maxSim[i] {
					maxSim[i] = sim
				}
			}
		}
	}
	out := make([]domain.Hit, len(selected))
	for i, idx := range selected {
		out[i] = hits[idx]
	}
	return out
}
