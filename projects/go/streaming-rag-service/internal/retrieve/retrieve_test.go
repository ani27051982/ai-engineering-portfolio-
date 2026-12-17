// Tests and benchmarks for retrieval: rank fusion, MMR diversity, mode parsing
// and search modes.
//
// Author: Animesh Kumar Dubey

package retrieve

import (
	"context"
	"math"
	"os"
	"testing"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/corpus"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store/memstore"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store/storetest"
)

func h(doc string, emb ...float32) domain.Hit {
	return domain.Hit{Chunk: domain.Chunk{DocID: doc, Embedding: emb}}
}

func ids(hs []domain.Hit) []string {
	out := make([]string, len(hs))
	for i, x := range hs {
		out[i] = x.Chunk.DocID
	}
	return out
}

func TestRRFFusesRanksAndKeepsSignals(t *testing.T) {
	kw := []domain.Hit{h("a"), h("b"), h("c")}
	kw[0].Keyword = &domain.Signal{Rank: 1, Score: 3}
	vec := []domain.Hit{h("c"), h("a"), h("d")}
	vec[0].Vector = &domain.Signal{Rank: 1, Score: 0.9}
	out := RRF(60, []float64{1, 1}, kw, vec)
	if got := ids(out); got[0] != "a" || got[1] != "c" || len(got) != 4 {
		t.Fatalf("order %v", got)
	}
	if want := 1.0/61 + 1.0/62; math.Abs(out[0].Score-want) > 1e-12 {
		t.Fatalf("score %v want %v", out[0].Score, want)
	}
	if out[1].Vector == nil || out[0].Keyword == nil {
		t.Fatal("per-retriever signals lost")
	}
	// weights tilt the fusion: with the vector list weighted 3x, c wins
	if got := ids(RRF(60, []float64{1, 3}, kw, vec)); got[0] != "c" {
		t.Fatalf("weighted order %v", got)
	}
	// ties break by chunk id, deterministically
	if got := ids(RRF(60, nil, []domain.Hit{h("z")}, []domain.Hit{h("y")})); got[0] != "y" {
		t.Fatalf("tie order %v", got)
	}
}

func TestMMRPrefersDiverseHits(t *testing.T) {
	hits := []domain.Hit{h("a", 1, 0), h("a-copy", 1, 0), h("b", 0, 1)}
	if got := ids(MMR(hits, 2, 0.5)); got[0] != "a" || got[1] != "b" {
		t.Fatalf("MMR picked %v", got)
	}
	if got := ids(MMR(hits, 2, 1)); got[1] != "a-copy" {
		t.Fatalf("lambda 1 must be pure relevance: %v", got)
	}
	if len(MMR(hits, 5, 0.5)) != 3 {
		t.Fatal("k beyond len")
	}
}

func TestParseMode(t *testing.T) {
	for in, want := range map[string]Mode{"": Hybrid, "hybrid": Hybrid, "bm25": Keyword, "FTS": Keyword, "keyword": Keyword, "vector": Vector} {
		if got, err := ParseMode(in); err != nil || got != want {
			t.Errorf("%q: %v %v", in, got, err)
		}
	}
	if _, err := ParseMode("magic"); err == nil {
		t.Fatal("unknown mode accepted")
	}
}

func loadCorpus(tb testing.TB) *Retriever {
	tb.Helper()
	docs, err := corpus.Load(os.DirFS("../../data/corpus"), ".")
	if err != nil {
		tb.Fatal(err)
	}
	s := memstore.New()
	for _, d := range docs {
		storetest.Index(tb, s, storetest.Doc("bench", d.ID, d.Title, d.Text, d.Metadata))
	}
	return &Retriever{Store: s, Embedder: storetest.Embedder, Params: DefaultParams()}
}

func TestSearchModesOnTheSampleCorpus(t *testing.T) {
	r := loadCorpus(t)
	ctx := context.Background()
	for _, mode := range []Mode{Keyword, Vector, Hybrid} {
		res, err := r.Search(ctx, Query{Tenant: "bench", Text: "How many times is a failed webhook delivery retried?", K: 5, Mode: mode})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Hits) != 5 || res.Hits[0].Chunk.DocID != "prod-webhooks" {
			t.Errorf("%s: top %v", mode, ids(res.Hits))
		}
		if _, ok := res.Timings["keyword"]; ok == (mode == Vector) {
			t.Errorf("%s: keyword timing presence wrong: %v", mode, res.Timings)
		}
	}
	res, _ := r.Search(ctx, Query{Tenant: "bench", Text: "leave", K: 5, Mode: Hybrid,
		Filter: domain.Filter{Metadata: map[string]string{"category": "engineering"}}})
	for _, x := range res.Hits {
		if x.Chunk.Metadata["category"] != "engineering" {
			t.Fatalf("filter let through %s", x.Chunk.DocID)
		}
	}
	mmr, _ := r.Search(ctx, Query{Tenant: "bench", Text: "on-call paging escalation", K: 5, Mode: Hybrid, MMR: true})
	if len(mmr.Hits) != 5 {
		t.Fatalf("mmr returned %d", len(mmr.Hits))
	}
	if _, err := r.Search(ctx, Query{Tenant: "bench", Text: "x", K: 0}); err == nil {
		t.Fatal("k=0 accepted")
	}
}

func benchSearch(b *testing.B, mode Mode, mmr bool) {
	r := loadCorpus(b)
	ctx := context.Background()
	qs := []string{"How long are application logs kept?", "What is the hotel cap per night in London?",
		"How are outgoing webhook requests signed?", "How many weeks of parental leave are paid?"}
	vecs, _ := r.Embedder.Embed(ctx, qs)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		q := Query{Tenant: "bench", Text: qs[i%len(qs)], Vector: vecs[i%len(qs)], K: 10, Mode: mode, MMR: mmr}
		if _, err := r.Search(ctx, q); err != nil {
			b.Fatal(err)
		}
		i++
	}
}

// The query vector is precomputed, so these measure retrieval and fusion only.
func BenchmarkSearchKeyword(b *testing.B)   { benchSearch(b, Keyword, false) }
func BenchmarkSearchVector(b *testing.B)    { benchSearch(b, Vector, false) }
func BenchmarkSearchHybrid(b *testing.B)    { benchSearch(b, Hybrid, false) }
func BenchmarkSearchHybridMMR(b *testing.B) { benchSearch(b, Hybrid, true) }
