// Tests for the in-memory BM25 keyword index and the flat vector index.
//
// Author: Animesh Kumar Dubey

package index

import (
	"container/heap"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/textproc"
)

func TestBM25RanksTheMostSpecificDocumentFirst(t *testing.T) {
	docs := [][]string{
		textproc.Tokens("on-call engineers receive a stipend per week"),
		textproc.Tokens("hotel costs are capped per night"),
		textproc.Tokens("the week starts on monday and the week ends on friday week"),
	}
	x := NewBM25(docs, 1.2, 0.75)
	if x.N() != 3 || x.DF("week") != 2 || x.DF("zebra") != 0 {
		t.Fatalf("N=%d df(week)=%d", x.N(), x.DF("week"))
	}
	res := x.Search(textproc.Tokens("stipend per week"), 3, nil)
	if len(res) != 2 || res[0].Pos != 0 { // "per" is a stopword, so the hotel document does not match
		t.Fatalf("results %v", res)
	}
	// "stipend" is rare, so doc 0 beats doc 2's repeated "week"
	if res[0].Score <= res[1].Score {
		t.Fatalf("scores not ordered: %v", res)
	}
	if x.IDF("stipend") <= x.IDF("week") {
		t.Fatal("rare terms must weigh more")
	}
	filtered := x.Search(textproc.Tokens("stipend per week"), 3, func(p int) bool { return p != 0 })
	if slices.ContainsFunc(filtered, func(s Scored) bool { return s.Pos == 0 }) {
		t.Fatal("keep filter ignored")
	}
	if len(x.Search([]string{"zebra"}, 3, nil)) != 0 {
		t.Fatal("unknown term matched")
	}
}

func TestBM25DuplicateQueryTermsCountOnce(t *testing.T) {
	x := NewBM25([][]string{{"alpha", "beta"}, {"beta"}}, 1.2, 0.75)
	once := x.Search([]string{"alpha"}, 1, nil)
	twice := x.Search([]string{"alpha", "alpha"}, 1, nil)
	if math.Abs(once[0].Score-twice[0].Score) > 1e-12 {
		t.Fatalf("%v vs %v", once, twice)
	}
}

func TestIDFIsNonNegative(t *testing.T) {
	if IDF(10, 10) <= 0 || IDF(10, 1) <= IDF(10, 5) {
		t.Fatal("IDF must be positive and decreasing in df")
	}
}

func TestFlatMatchesBruteForce(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	vecs := make([][]float32, 500)
	for i := range vecs {
		v := make([]float32, 16)
		for j := range v {
			v[j] = float32(r.NormFloat64())
		}
		vecs[i] = embed.Normalize(v)
	}
	q := vecs[42]
	f := NewFlat(vecs)
	got := f.Search(q, 10, nil)
	all := make([]Scored, len(vecs))
	for i, v := range vecs {
		all[i] = Scored{Pos: i, Score: embed.Cosine(q, v)}
	}
	slices.SortFunc(all, func(a, b Scored) int {
		if a.Score > b.Score {
			return -1
		}
		if a.Score < b.Score {
			return 1
		}
		return a.Pos - b.Pos
	})
	for i := range got {
		if got[i].Pos != all[i].Pos {
			t.Fatalf("rank %d: got %d want %d", i, got[i].Pos, all[i].Pos)
		}
	}
	if got[0].Pos != 42 {
		t.Fatal("query vector should be its own nearest neighbour")
	}
	odd := f.Search(q, 5, func(p int) bool { return p%2 == 1 })
	for _, s := range odd {
		if s.Pos%2 != 1 {
			t.Fatal("keep filter ignored")
		}
	}
}

func TestMinHeapKeepsTheWorstAtTheRoot(t *testing.T) {
	h := &minHeap{}
	for i, s := range []float64{0.5, 0.9, 0.1, 0.7} {
		heap.Push(h, Scored{Pos: i, Score: s})
	}
	var order []float64
	for h.Len() > 0 {
		order = append(order, heap.Pop(h).(Scored).Score)
	}
	if len(order) != 4 || order[0] != 0.1 || order[3] != 0.9 {
		t.Fatalf("pop order %v", order)
	}
}
