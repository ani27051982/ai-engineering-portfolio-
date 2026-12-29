// Author: Animesh Kumar Dubey

// Package index has the two in-memory indexes the memory store searches with:
// Okapi BM25 over the shared tokenizer, and an exact (brute force) cosine index.
// Both are immutable once built; the memory store rebuilds them when a tenant's
// corpus revision changes.
package index

import (
	"cmp"
	"container/heap"
	"math"
	"slices"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/embed"
)

// Scored is a position in the indexed slice with its score.
type Scored struct {
	Pos   int
	Score float64
}

// BM25 is an Okapi BM25 index with the Lucene idf
// ln(1 + (N - df + 0.5) / (df + 0.5)).
type BM25 struct {
	K1, B    float64
	postings map[string][]posting
	lengths  []int
	avgLen   float64
}

type posting struct {
	pos int
	tf  int
}

// NewBM25 indexes docs, each given as its token list.
func NewBM25(docs [][]string, k1, b float64) *BM25 {
	idx := &BM25{K1: k1, B: b, postings: map[string][]posting{}, lengths: make([]int, len(docs))}
	total := 0
	for pos, toks := range docs {
		idx.lengths[pos] = len(toks)
		total += len(toks)
		tf := map[string]int{}
		for _, t := range toks {
			tf[t]++
		}
		for t, n := range tf {
			idx.postings[t] = append(idx.postings[t], posting{pos, n})
		}
	}
	if len(docs) > 0 {
		idx.avgLen = float64(total) / float64(len(docs))
	}
	return idx
}

// N is the number of indexed documents.
func (x *BM25) N() int { return len(x.lengths) }

// DF is the number of documents containing term.
func (x *BM25) DF(term string) int { return len(x.postings[term]) }

// IDF is the Lucene style idf of term.
func (x *BM25) IDF(term string) float64 { return IDF(x.N(), x.DF(term)) }

// IDF computes ln(1 + (n - df + 0.5) / (df + 0.5)).
func IDF(n, df int) float64 {
	return math.Log(1 + (float64(n)-float64(df)+0.5)/(float64(df)+0.5))
}

// Search returns the top k positions for the query tokens among those that keep
// allows (nil allows all), best first; ties break by position for determinism.
func (x *BM25) Search(query []string, k int, keep func(pos int) bool) []Scored {
	scores := map[int]float64{}
	seen := map[string]bool{}
	for _, t := range query {
		if seen[t] {
			continue // a repeated query word does not count twice
		}
		seen[t] = true
		plist := x.postings[t]
		if len(plist) == 0 {
			continue
		}
		idf := x.IDF(t)
		for _, p := range plist {
			if keep != nil && !keep(p.pos) {
				continue
			}
			tf := float64(p.tf)
			norm := x.K1 * (1 - x.B + x.B*float64(x.lengths[p.pos])/x.avgLen)
			scores[p.pos] += idf * tf * (x.K1 + 1) / (tf + norm)
		}
	}
	out := make([]Scored, 0, len(scores))
	for pos, s := range scores {
		out = append(out, Scored{pos, s})
	}
	return topK(out, k)
}

// Flat is an exact cosine similarity index over unit vectors.
type Flat struct {
	vecs [][]float32
}

// NewFlat wraps vectors (assumed unit length, as every Embedder returns).
func NewFlat(vecs [][]float32) *Flat { return &Flat{vecs: vecs} }

// Search returns the k most similar positions to q among those keep allows. A zero
// vector (text of stopwords only) has no direction, so it matches nothing.
func (f *Flat) Search(q []float32, k int, keep func(pos int) bool) []Scored {
	if k <= 0 || embed.IsZero(q) {
		return nil
	}
	h := &minHeap{}
	for pos, v := range f.vecs {
		if keep != nil && !keep(pos) || embed.IsZero(v) {
			continue
		}
		s := embed.Cosine(q, v)
		if h.Len() < k {
			heap.Push(h, Scored{pos, s})
		} else if better(Scored{pos, s}, (*h)[0]) {
			(*h)[0] = Scored{pos, s}
			heap.Fix(h, 0)
		}
	}
	out := []Scored(*h)
	sortScored(out)
	return out
}

func topK(s []Scored, k int) []Scored {
	sortScored(s)
	if k >= 0 && len(s) > k {
		s = s[:k]
	}
	return s
}

func sortScored(s []Scored) {
	slices.SortFunc(s, func(a, b Scored) int {
		if c := cmp.Compare(b.Score, a.Score); c != 0 {
			return c
		}
		return cmp.Compare(a.Pos, b.Pos)
	})
}

func better(a, b Scored) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	return a.Pos < b.Pos
}

// minHeap keeps the worst of the current top k at the root.
type minHeap []Scored

func (h minHeap) Len() int           { return len(h) }
func (h minHeap) Less(i, j int) bool { return better(h[j], h[i]) }
func (h minHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *minHeap) Push(x any)        { *h = append(*h, x.(Scored)) }
func (h *minHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}
