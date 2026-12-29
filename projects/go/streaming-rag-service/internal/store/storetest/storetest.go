// Author: Animesh Kumar Dubey

// Package storetest is the conformance suite every store.Store implementation
// must pass. The memory store runs it in its unit tests and the Postgres store
// in its integration tests, so both behave the same behind the interface.
package storetest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/chunk"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/store"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/textproc"
)

// Dim is the embedding dimension the suite uses (the migration's default).
const Dim = 384

// Embedder is the suite's embedder.
var Embedder = embed.NewHashing(Dim)

// Factory returns a fresh, empty store; the suite closes it.
type Factory func(t *testing.T) store.Store

// Doc builds a document with its content hash.
func Doc(tenant, id, title, body string, meta map[string]string) domain.Document {
	return domain.Document{
		TenantID: tenant, ID: id, Title: title, Body: body, Metadata: meta,
		ContentHash: domain.ContentHash(title, body, meta),
	}
}

// Index puts and indexes a document with the real splitter and embedder.
func Index(t testing.TB, s store.Store, d domain.Document) store.IndexResult {
	t.Helper()
	ctx := context.Background()
	if _, _, err := s.PutDocument(ctx, d); err != nil {
		t.Fatalf("put %s: %v", d.ID, err)
	}
	chunks := Chunks(t, d)
	res, err := s.ReplaceChunks(ctx, d.TenantID, d.ID, d.ContentHash, Embedder.Name(), chunks)
	if err != nil {
		t.Fatalf("replace chunks %s: %v", d.ID, err)
	}
	return res
}

// Chunks splits and embeds a document.
func Chunks(t testing.TB, d domain.Document) []domain.Chunk {
	t.Helper()
	sp := chunk.Splitter{MaxTokens: 60, OverlapTokens: 8}
	pieces := sp.Split(d.Body)
	out := make([]domain.Chunk, len(pieces))
	texts := make([]string, len(pieces))
	for i, p := range pieces {
		out[i] = domain.Chunk{TenantID: d.TenantID, DocID: d.ID, Ord: i, Title: d.Title, HeadingPath: p.HeadingPath,
			Text: d.Body[p.Start:p.End], Start: p.Start, End: p.End, Tokens: p.Tokens, Metadata: d.Metadata}
		texts[i] = out[i].IndexText()
	}
	vecs, err := Embedder.Embed(context.Background(), texts)
	if err != nil {
		t.Fatal(err)
	}
	for i := range out {
		out[i].Embedding = vecs[i]
	}
	return out
}

const (
	oncall = `Rotation shifts last one week and hand over on Monday.

## Paging

Pages must be acknowledged within five minutes or they escalate to the secondary.

## Compensation

The on-call stipend is 300 EUR per week on primary.`
	travel = `Book flights through the travel portal.

## Hotels

Hotel costs are capped at 180 EUR per night in most cities.`
	webhooks = `## Retries

Failed webhook deliveries are retried eight times over twenty four hours with exponential backoff.`
)

func seed(t *testing.T, s store.Store, tenant string) {
	Index(t, s, Doc(tenant, "oncall", "On-call rotation", oncall, map[string]string{"category": "engineering"}))
	Index(t, s, Doc(tenant, "travel", "Business travel", travel, map[string]string{"category": "policy"}))
	Index(t, s, Doc(tenant, "webhooks", "Webhooks", webhooks, map[string]string{"category": "product"}))
}

// Run runs the suite.
func Run(t *testing.T, newStore Factory) {
	ctx := context.Background()
	open := func(t *testing.T) store.Store {
		s := newStore(t)
		t.Cleanup(s.Close)
		if err := s.EnsureEmbedder(ctx, Embedder.Name(), Dim); err != nil {
			t.Fatal(err)
		}
		return s
	}

	t.Run("PutIsIdempotentByContentHash", func(t *testing.T) {
		s := open(t)
		d := Doc("acme", "oncall", "On-call", oncall, nil)
		out, got, err := s.PutDocument(ctx, d)
		if err != nil || out != store.Created || got.Status != domain.StatusQueued {
			t.Fatalf("first put: %v %v %v", out, got.Status, err)
		}
		// Same content, not yet indexed: a retry, which still needs indexing.
		if out, _, _ := s.PutDocument(ctx, d); out != store.Updated {
			t.Fatalf("put before indexing = %v, want updated", out)
		}
		Index(t, s, d)
		if out, _, _ := s.PutDocument(ctx, d); out != store.Unchanged {
			t.Fatalf("put after indexing = %v, want unchanged", out)
		}
		d2 := Doc("acme", "oncall", "On-call", oncall+"\nNew line.", nil)
		out, got, _ = s.PutDocument(ctx, d2)
		if out != store.Updated || got.Status != domain.StatusQueued {
			t.Fatalf("changed put = %v %v", out, got.Status)
		}
		// The old chunks stay searchable until the new version is indexed.
		if hits, _ := s.KeywordSearch(ctx, "acme", "stipend", 5, domain.Filter{}); len(hits) == 0 {
			t.Fatal("previous chunks disappeared before re-indexing")
		}
	})

	t.Run("GetListDelete", func(t *testing.T) {
		s := open(t)
		seed(t, s, "acme")
		d, err := s.GetDocument(ctx, "acme", "travel")
		if err != nil || d.Body != travel || d.Status != domain.StatusIndexed || d.ChunkCount == 0 || d.IndexedAt == nil {
			t.Fatalf("get: %+v %v", d, err)
		}
		if d.Embedder != Embedder.Name() {
			t.Fatalf("embedder = %q", d.Embedder)
		}
		list, err := s.ListDocuments(ctx, "acme")
		if err != nil || len(list) != 3 || list[0].ID != "oncall" || list[1].ID != "travel" {
			t.Fatalf("list: %v %v", list, err)
		}
		before, _ := s.Revision(ctx, "acme")
		rev, err := s.DeleteDocument(ctx, "acme", "travel")
		if err != nil || rev != before+1 {
			t.Fatalf("delete rev %d (before %d): %v", rev, before, err)
		}
		if _, err := s.GetDocument(ctx, "acme", "travel"); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("get deleted: %v", err)
		}
		if hits, _ := s.KeywordSearch(ctx, "acme", "hotel", 5, domain.Filter{}); len(hits) != 0 {
			t.Fatalf("deleted chunks still searchable: %v", hits)
		}
		if _, err := s.DeleteDocument(ctx, "acme", "travel"); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("second delete: %v", err)
		}
	})

	t.Run("ReplaceChunksBumpsRevisionAndChecksHash", func(t *testing.T) {
		s := open(t)
		if rev, _ := s.Revision(ctx, "acme"); rev != 0 {
			t.Fatalf("fresh revision = %d", rev)
		}
		d := Doc("acme", "oncall", "On-call", oncall, nil)
		r1 := Index(t, s, d)
		if r1.Revision != 1 || r1.Chunks != len(Chunks(t, d)) {
			t.Fatalf("index result %+v", r1)
		}
		if _, err := s.ReplaceChunks(ctx, "acme", "oncall", "stale-hash", Embedder.Name(), Chunks(t, d)); !errors.Is(err, domain.ErrStale) {
			t.Fatalf("stale hash: %v", err)
		}
		if _, err := s.ReplaceChunks(ctx, "acme", "missing", "h", Embedder.Name(), Chunks(t, d)); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("missing doc: %v", err)
		}
		r2 := Index(t, s, Doc("acme", "travel", "Travel", travel, nil))
		if r2.Revision != 2 {
			t.Fatalf("second revision = %d", r2.Revision)
		}
		st, err := s.Stats(ctx, "acme")
		if err != nil || st.Documents != 2 || st.Revision != 2 || st.ByStatus["indexed"] != 2 || st.Chunks != r1.Chunks+r2.Chunks {
			t.Fatalf("stats %+v %v", st, err)
		}
	})

	t.Run("DimensionMismatchIsRejected", func(t *testing.T) {
		s := open(t)
		d := Doc("acme", "oncall", "On-call", oncall, nil)
		Index(t, s, d)
		bad := Chunks(t, d)
		for i := range bad {
			bad[i].Embedding = bad[i].Embedding[:8]
		}
		if _, err := s.ReplaceChunks(ctx, "acme", "oncall", d.ContentHash, Embedder.Name(), bad); !errors.Is(err, domain.ErrDimension) {
			t.Fatalf("short vectors: %v", err)
		}
		if err := s.EnsureEmbedder(ctx, "other-embedder", 16); !errors.Is(err, domain.ErrDimension) {
			t.Fatalf("EnsureEmbedder with chunks present: %v", err)
		}
		if err := s.EnsureEmbedder(ctx, Embedder.Name(), Dim); err != nil {
			t.Fatalf("EnsureEmbedder same: %v", err)
		}
	})

	t.Run("MarkFailed", func(t *testing.T) {
		s := open(t)
		d := Doc("acme", "oncall", "On-call", oncall, nil)
		if _, _, err := s.PutDocument(ctx, d); err != nil {
			t.Fatal(err)
		}
		if err := s.MarkFailed(ctx, "acme", "oncall", "other-hash", "boom"); !errors.Is(err, domain.ErrStale) {
			t.Fatalf("stale mark: %v", err)
		}
		if err := s.MarkFailed(ctx, "acme", "nope", d.ContentHash, "boom"); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("missing mark: %v", err)
		}
		if err := s.MarkFailed(ctx, "acme", "oncall", d.ContentHash, "embedding service down"); err != nil {
			t.Fatal(err)
		}
		got, _ := s.GetDocument(ctx, "acme", "oncall")
		if got.Status != domain.StatusFailed || got.Error != "embedding service down" {
			t.Fatalf("after mark: %+v", got)
		}
		// Resubmitting failed content is an update that needs indexing again.
		if out, _, _ := s.PutDocument(ctx, d); out != store.Updated {
			t.Fatalf("resubmit failed = %v", out)
		}
	})

	t.Run("IndexedContentStaysIndexed", func(t *testing.T) {
		s := open(t)
		d := Doc("acme", "oncall", "On-call", oncall, nil)
		d.Source = "old"
		Index(t, s, d)
		// A publish that timed out although the broker took the event, or the slower
		// of two equal submissions, reports a failure after the content is indexed.
		if err := s.MarkFailed(ctx, "acme", "oncall", d.ContentHash, "event bus unavailable"); err != nil {
			t.Fatal(err)
		}
		if got, _ := s.GetDocument(ctx, "acme", "oncall"); got.Status != domain.StatusIndexed || got.Error != "" {
			t.Fatalf("an indexed document was marked %q (%s)", got.Status, got.Error)
		}
		if err := s.MarkFailed(ctx, "acme", "oncall", "other-hash", "boom"); !errors.Is(err, domain.ErrStale) {
			t.Fatalf("stale mark: %v", err)
		}
		// The source is not part of the content, but it must not be ignored either.
		d.Source = "new"
		out, got, err := s.PutDocument(ctx, d)
		if err != nil || out != store.Unchanged || got.Source != "new" || got.Status != domain.StatusIndexed {
			t.Fatalf("put with another source: %v %+v %v", out, got, err)
		}
		if got, _ := s.GetDocument(ctx, "acme", "oncall"); got.Source != "new" || got.ChunkCount == 0 {
			t.Fatalf("stored source %q", got.Source)
		}
	})

	t.Run("ClaimQueued", func(t *testing.T) {
		s := open(t)
		Index(t, s, Doc("acme", "indexed", "Indexed", oncall, nil))
		for _, d := range []domain.Document{Doc("acme", "q1", "One", oncall, nil), Doc("globex", "q2", "Two", travel, nil), Doc("acme", "q3", "Three", webhooks, nil)} {
			if _, _, err := s.PutDocument(ctx, d); err != nil {
				t.Fatal(err)
			}
		}
		if got, err := s.ClaimQueued(ctx, time.Hour, 10); err != nil || len(got) != 0 {
			t.Fatalf("fresh documents claimed: %v %v", got, err)
		}
		time.Sleep(20 * time.Millisecond)
		first, err := s.ClaimQueued(ctx, 10*time.Millisecond, 2)
		if err != nil || len(first) != 2 || first[0].Body != "" || first[0].ContentHash == "" {
			t.Fatalf("first claim: %+v %v", first, err)
		}
		// The claimed ones start a new age, so only the third is still due.
		rest, err := s.ClaimQueued(ctx, 10*time.Millisecond, 10)
		if err != nil || len(rest) > 3 {
			t.Fatalf("second claim: %+v %v", rest, err)
		}
		seen := map[string]bool{}
		for _, d := range append(first, rest...) {
			seen[d.TenantID+"/"+d.ID] = true
		}
		if len(seen) != 3 || seen["acme/indexed"] {
			t.Fatalf("claimed %v", seen)
		}
		if again, _ := s.ClaimQueued(ctx, time.Minute, 10); len(again) != 0 {
			t.Fatalf("claimed twice within one age: %v", again)
		}
	})

	t.Run("IDsTellStoresApart", func(t *testing.T) {
		a, b := open(t), open(t)
		ida, err := a.ID(ctx)
		if err != nil || ida == "" {
			t.Fatalf("id %q %v", ida, err)
		}
		if again, _ := a.ID(ctx); again != ida {
			t.Fatalf("id changed from %s to %s", ida, again)
		}
		if idb, _ := b.ID(ctx); idb == ida {
			t.Fatal("two stores share an id")
		}
	})

	t.Run("ZeroVectorMatchesNothing", func(t *testing.T) {
		s := open(t)
		seed(t, s, "acme")
		Index(t, s, Doc("acme", "empty", "What is it", "Who are they and why?", nil)) // stopwords only
		zero, _ := Embedder.Embed(ctx, []string{"what is it"})
		if hits, err := s.VectorSearch(ctx, "acme", zero[0], 5, domain.Filter{}); err != nil || len(hits) != 0 {
			t.Fatalf("a query without a direction matched %d chunks (%v)", len(hits), err)
		}
		vec, _ := Embedder.Embed(ctx, []string{"hotel costs"})
		hits, err := s.VectorSearch(ctx, "acme", vec[0], 50, domain.Filter{})
		if err != nil || len(hits) == 0 {
			t.Fatal(err)
		}
		for _, h := range hits {
			if h.Chunk.DocID == "empty" || h.Score != h.Score {
				t.Fatalf("a chunk without a direction was returned: %s %v", h.Chunk.ID(), h.Score)
			}
		}
	})

	t.Run("TenantsAreIsolated", func(t *testing.T) {
		s := open(t)
		seed(t, s, "acme")
		Index(t, s, Doc("globex", "other", "Other", "Hotel rules for globex only.", nil))
		hits, err := s.KeywordSearch(ctx, "globex", "hotel", 10, domain.Filter{})
		if err != nil || len(hits) != 1 || hits[0].Chunk.DocID != "other" || hits[0].Chunk.TenantID != "globex" {
			t.Fatalf("globex keyword hits %v %v", hits, err)
		}
		vec, _ := Embedder.Embed(ctx, []string{"hotel costs per night"})
		vhits, _ := s.VectorSearch(ctx, "globex", vec[0], 10, domain.Filter{})
		for _, h := range vhits {
			if h.Chunk.TenantID != "globex" {
				t.Fatalf("vector search leaked %s/%s", h.Chunk.TenantID, h.Chunk.DocID)
			}
		}
		ra, _ := s.Revision(ctx, "acme")
		rg, _ := s.Revision(ctx, "globex")
		if ra != 3 || rg != 1 {
			t.Fatalf("revisions acme=%d globex=%d", ra, rg)
		}
		if _, err := s.GetDocument(ctx, "globex", "oncall"); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("cross-tenant get: %v", err)
		}
		if st, _ := s.Stats(ctx, "nobody"); st.Documents != 0 || st.Chunks != 0 || st.Revision != 0 {
			t.Fatalf("empty tenant stats %+v", st)
		}
	})

	t.Run("KeywordSearchRanksAndFilters", func(t *testing.T) {
		s := open(t)
		seed(t, s, "acme")
		hits, err := s.KeywordSearch(ctx, "acme", "how much is the on-call stipend?", 5, domain.Filter{})
		if err != nil || len(hits) == 0 {
			t.Fatalf("hits %v %v", hits, err)
		}
		top := hits[0]
		if top.Chunk.DocID != "oncall" || top.Keyword == nil || top.Keyword.Rank != 1 || top.Score <= 0 {
			t.Fatalf("top hit %+v", top)
		}
		if len(top.Chunk.HeadingPath) == 0 || top.Chunk.HeadingPath[0] != "Compensation" {
			t.Fatalf("heading path %v", top.Chunk.HeadingPath)
		}
		if top.Chunk.Title != "On-call rotation" || top.Chunk.Metadata["category"] != "engineering" {
			t.Fatalf("chunk carries title/metadata: %+v", top.Chunk)
		}
		for i := 1; i < len(hits); i++ {
			if hits[i].Score > hits[i-1].Score {
				t.Fatalf("not sorted: %v", hits)
			}
		}
		f := domain.Filter{Metadata: map[string]string{"category": "policy"}}
		fh, _ := s.KeywordSearch(ctx, "acme", "per week per night", 5, f)
		for _, h := range fh {
			if h.Chunk.DocID != "travel" {
				t.Fatalf("metadata filter let through %s", h.Chunk.DocID)
			}
		}
		dh, _ := s.KeywordSearch(ctx, "acme", "retried escalate", 5, domain.Filter{DocIDs: []string{"webhooks"}})
		if len(dh) == 0 {
			t.Fatal("doc filter found nothing")
		}
		for _, h := range dh {
			if h.Chunk.DocID != "webhooks" {
				t.Fatalf("doc filter let through %s", h.Chunk.DocID)
			}
		}
		Index(t, s, Doc("acme", "offices", "Offices", "Das Büro in München öffnet um neun.", nil))
		if got, err := s.KeywordSearch(ctx, "acme", "Öffnet München?", 5, domain.Filter{}); err != nil || len(got) != 1 || got[0].Chunk.DocID != "offices" {
			t.Fatalf("words with letters beyond a to z: %v %v", got, err)
		}
		if none, _ := s.KeywordSearch(ctx, "acme", "the and of", 5, domain.Filter{}); len(none) != 0 {
			t.Fatalf("stopword-only query matched %v", none)
		}
	})

	t.Run("VectorSearchFindsExactChunk", func(t *testing.T) {
		s := open(t)
		seed(t, s, "acme")
		want, err := s.Chunk(ctx, "acme", "travel", 1)
		if err != nil || len(want.Embedding) != Dim {
			t.Fatalf("chunk: %v (dim %d)", err, len(want.Embedding))
		}
		hits, err := s.VectorSearch(ctx, "acme", want.Embedding, 3, domain.Filter{})
		if err != nil || len(hits) == 0 {
			t.Fatalf("hits %v %v", hits, err)
		}
		if hits[0].Chunk.ID() != want.ID() || hits[0].Score < 0.999 || hits[0].Vector == nil || hits[0].Vector.Rank != 1 {
			t.Fatalf("top %s score %.4f, want %s", hits[0].Chunk.ID(), hits[0].Score, want.ID())
		}
		if len(hits[0].Chunk.Embedding) != Dim {
			t.Fatal("vector hits must carry embeddings for MMR")
		}
		fh, _ := s.VectorSearch(ctx, "acme", want.Embedding, 10, domain.Filter{Metadata: map[string]string{"category": "product"}})
		for _, h := range fh {
			if h.Chunk.DocID != "webhooks" {
				t.Fatalf("vector filter let through %s", h.Chunk.DocID)
			}
		}
		if _, err := s.Chunk(ctx, "acme", "travel", 99); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("missing chunk: %v", err)
		}
	})

	t.Run("TermStats", func(t *testing.T) {
		s := open(t)
		seed(t, s, "acme")
		st, err := s.Stats(ctx, "acme")
		if err != nil {
			t.Fatal(err)
		}
		terms := textproc.UniqueTokens("stipend hotel zebra")
		ts, err := s.TermStats(ctx, "acme", terms)
		if err != nil {
			t.Fatal(err)
		}
		if ts.N != st.Chunks {
			t.Fatalf("N = %d, chunks = %d", ts.N, st.Chunks)
		}
		if ts.DF[textproc.Stem("stipend")] != 1 || ts.DF[textproc.Stem("hotel")] != 1 || ts.DF["zebra"] != 0 {
			t.Fatalf("df = %v", ts.DF)
		}
	})

	t.Run("ManyDocuments", func(t *testing.T) {
		s := open(t)
		for i := range 25 {
			Index(t, s, Doc("acme", fmt.Sprintf("doc-%02d", i), fmt.Sprintf("Doc %d", i),
				fmt.Sprintf("## Section\n\nUnique marker token%d appears here with shared words.", i), nil))
		}
		hits, err := s.KeywordSearch(ctx, "acme", "token17", 3, domain.Filter{})
		if err != nil || len(hits) == 0 || hits[0].Chunk.DocID != "doc-17" {
			t.Fatalf("hits %v %v", hits, err)
		}
		if all, _ := s.KeywordSearch(ctx, "acme", "shared words", 100, domain.Filter{}); len(all) != 25 {
			t.Fatalf("expected 25 hits, got %d", len(all))
		}
	})
}
