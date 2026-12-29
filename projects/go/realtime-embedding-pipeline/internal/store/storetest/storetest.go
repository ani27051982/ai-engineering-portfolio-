// Author: Animesh Kumar Dubey

// Package storetest is the conformance suite every store.Store must pass.
package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/chunk"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/embed"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/retry"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/store"
)

var emb = embed.Hashing{D: 384}

var base = time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC)

// Rec builds an index record the way the pipeline does.
func Rec(t testing.TB, tenant, id, kind string, version int64, title, body, category, sentiment string, updated time.Time) domain.IndexRecord {
	t.Helper()
	ch := chunk.Chunker{MaxTokens: 40, Overlap: 5}.Split(body)
	texts := make([]string, len(ch))
	for i, c := range ch {
		texts[i] = chunk.EmbedText(title, c)
	}
	vecs, err := emb.Embed(context.Background(), texts)
	if err != nil {
		t.Fatal(err)
	}
	op := domain.OpCreate
	if version > 1 {
		op = domain.OpUpdate
	}
	return domain.IndexRecord{TenantID: tenant, EntityID: id, Kind: kind, Version: version, Op: op,
		State: domain.State{ID: id, Title: title, Body: body, Status: "open", Tags: []string{"x"}, CreatedAt: base, UpdatedAt: updated},
		Enrichment: domain.Enrichment{Summary: title, Category: category, Sentiment: sentiment, Source: domain.EnrichStandIn,
			Model: "rules-stand-in", PII: map[string]int{"email": 1}},
		ContentHash: chunk.ContentHash(kind, title, body), Chunks: ch, Vectors: vecs, EntityVector: embed.Mean(vecs),
		Embedder: emb.Name(), EventID: id + "-" + time.Duration(version).String(), SourceTime: updated}
}

// Del builds a delete record.
func Del(tenant, id, kind string, version int64) domain.IndexRecord {
	return domain.IndexRecord{TenantID: tenant, EntityID: id, Kind: kind, Version: version, Op: domain.OpDelete,
		EventID: id + "-del", SourceTime: base.Add(time.Hour)}
}

func vec(t testing.TB, text string) []float32 {
	v, err := emb.Embed(context.Background(), []string{text})
	if err != nil {
		t.Fatal(err)
	}
	return v[0]
}

func apply(t testing.TB, s store.Store, recs ...domain.IndexRecord) {
	t.Helper()
	for _, r := range recs {
		if _, err := s.Apply(context.Background(), r); err != nil {
			t.Fatalf("apply %s v%d: %v", r.EntityID, r.Version, err)
		}
	}
}

// seed loads a small corpus for tenant demo and one entity for tenant other.
func seed(t testing.TB, s store.Store) {
	apply(t, s,
		Rec(t, "demo", "TCK-000001", domain.KindTicket, 1, "Card charged twice",
			"Our card was charged twice for the annual renewal. Please refund the duplicate payment.", "billing", "negative", base.Add(1*time.Hour)),
		Rec(t, "demo", "TCK-000002", domain.KindTicket, 1, "Duplicate charge on renewal",
			"The bank shows two charges for one renewal. Refund the duplicate charge please.", "billing", "neutral", base.Add(2*time.Hour)),
		Rec(t, "demo", "TCK-000003", domain.KindTicket, 1, "SSO login fails",
			"SAML single sign-on shows an invalid audience error when users log in.", "authentication", "negative", base.Add(3*time.Hour)),
		Rec(t, "demo", "KB-0101", domain.KindArticle, 1, "Why was my card charged twice?",
			"Symptoms: two identical charges. Resolution: wait for the pending authorisation or request a refund of the duplicate.", "billing", "neutral", base),
		Rec(t, "demo", "KB-0201", domain.KindArticle, 1, "Fixing SAML SSO errors",
			"Symptoms: invalid audience error at single sign-on. Resolution: set the entity id to the workspace URL.", "authentication", "neutral", base),
		Rec(t, "other", "TCK-000001", domain.KindTicket, 1, "Card charged twice",
			"Another tenant: our card was charged twice for the renewal.", "billing", "negative", base.Add(1*time.Hour)),
	)
}

// Run runs the suite; newStore returns an empty store.
func Run(t *testing.T, newStore func(t *testing.T) store.Store) {
	ctx := context.Background()
	t.Run("ApplyIsIdempotentByVersion", func(t *testing.T) {
		s := newStore(t)
		r1 := Rec(t, "demo", "TCK-000010", domain.KindTicket, 1, "Export fails", "The CSV export times out.", "data", "negative", base)
		r2 := Rec(t, "demo", "TCK-000010", domain.KindTicket, 2, "Export fails", "The CSV export times out. Update: still failing after retry.", "data", "negative", base.Add(time.Hour))
		res, err := s.Apply(ctx, r1)
		if err != nil || !res.Applied || res.Previous != 0 {
			t.Fatalf("first apply %+v %v", res, err)
		}
		if res, _ := s.Apply(ctx, r2); !res.Applied || res.Previous != 1 {
			t.Fatalf("v2 %+v", res)
		}
		for _, r := range []domain.IndexRecord{r1, r2} {
			if res, err := s.Apply(ctx, r); err != nil || res.Applied || res.Previous != 2 {
				t.Fatalf("replay of v%d: %+v %v", r.Version, res, err)
			}
		}
		e, err := s.Get(ctx, "demo", "TCK-000010")
		if err != nil || e.Version != 2 || e.ChunkCount != len(r2.Chunks) || e.Category != "data" || e.PII["email"] != 1 {
			t.Fatalf("entity %+v %v", e, err)
		}
		if v, _ := s.Version(ctx, "demo", "TCK-000010"); v != 2 {
			t.Fatalf("version %d", v)
		}
		if v, _ := s.Version(ctx, "demo", "TCK-404"); v != 0 {
			t.Fatalf("unknown version %d", v)
		}
		h, err := s.History(ctx, "demo", "TCK-000010", 10)
		if err != nil || len(h) != 2 || h[0].Version != 2 || h[1].Version != 1 {
			t.Fatalf("history %+v %v", h, err)
		}
	})
	t.Run("DeleteLeavesTombstone", func(t *testing.T) {
		s := newStore(t)
		seed(t, s)
		apply(t, s, Del("demo", "TCK-000001", domain.KindTicket, 2))
		e, err := s.Get(ctx, "demo", "TCK-000001")
		if err != nil || !e.Deleted || e.Version != 2 || e.ChunkCount != 0 {
			t.Fatalf("tombstone %+v %v", e, err)
		}
		hits, _ := s.SearchChunks(ctx, "demo", vec(t, "card charged twice refund"), domain.Filter{}, 10, 100)
		for _, h := range hits {
			if h.EntityID == "TCK-000001" {
				t.Fatal("deleted ticket still searchable")
			}
		}
		// nothing of the text is left, in the entity or in its history
		if e.Title+e.Body+e.Product+e.Summary+e.ContentHash != "" || len(e.Tags) != 0 || len(e.PII) != 0 {
			t.Fatalf("the tombstone still holds text: %+v", e)
		}
		h, err := s.History(ctx, "demo", "TCK-000001", 10)
		if err != nil || len(h) != 2 || h[0].Op != domain.OpDelete || h[0].Status+h[0].Category+h[0].Title != "" {
			t.Fatalf("history after a delete %+v %v", h, err)
		}
		if h[1].Title+h[1].Summary != "" || h[1].Category != "billing" {
			t.Fatalf("the history still holds text: %+v", h[1])
		}
		// an older create arriving after the delete changes nothing
		if res, _ := s.Apply(ctx, Rec(t, "demo", "TCK-000001", domain.KindTicket, 1, "x", "y z", "billing", "neutral", base)); res.Applied {
			t.Fatal("stale create resurrected a deleted entity")
		}
		// a delete of an entity never seen keeps the version
		apply(t, s, Del("demo", "TCK-000099", domain.KindTicket, 3))
		if v, _ := s.Version(ctx, "demo", "TCK-000099"); v != 3 {
			t.Fatalf("tombstone version %d", v)
		}
		if list, total, _ := s.List(ctx, "demo", domain.ListQuery{Kind: domain.KindTicket, Limit: 10}); total != 2 || len(list) != 2 {
			t.Fatalf("list without deleted: %d", total)
		}
		if _, total, _ := s.List(ctx, "demo", domain.ListQuery{Kind: domain.KindTicket, Limit: 10, IncludeDeleted: true}); total != 4 {
			t.Fatalf("list with deleted: %d", total)
		}
	})
	t.Run("SearchChunksRanksFiltersAndIsolatesTenants", func(t *testing.T) {
		s := newStore(t)
		seed(t, s)
		hits, err := s.SearchChunks(ctx, "demo", vec(t, "card charged twice duplicate refund"), domain.Filter{}, 3, 100)
		if err != nil || len(hits) != 3 {
			t.Fatalf("hits %v %v", hits, err)
		}
		if hits[0].Category != "billing" || hits[0].Snippet == "" || hits[0].Score < hits[1].Score {
			t.Fatalf("ranking %+v", hits)
		}
		seen := map[string]bool{}
		for _, h := range hits {
			if seen[h.EntityID] {
				t.Fatal("an entity appears twice")
			}
			seen[h.EntityID] = true
		}
		f := domain.Filter{Kinds: []string{domain.KindArticle}}
		if hits, _ := s.SearchChunks(ctx, "demo", vec(t, "card charged twice"), f, 5, 100); len(hits) != 2 || hits[0].EntityID != "KB-0101" {
			t.Fatalf("article filter %+v", hits)
		}
		f = domain.Filter{Category: "authentication"}
		if hits, _ := s.SearchChunks(ctx, "demo", vec(t, "card charged twice"), f, 5, 100); len(hits) != 2 {
			t.Fatalf("category filter %+v", hits)
		}
		f = domain.Filter{Sentiment: "negative", Kinds: []string{domain.KindTicket}}
		if hits, _ := s.SearchChunks(ctx, "demo", vec(t, "card"), f, 5, 100); len(hits) != 2 {
			t.Fatalf("sentiment filter %+v", hits)
		}
		f = domain.Filter{From: base.Add(90 * time.Minute), To: base.Add(150 * time.Minute)}
		if hits, _ := s.SearchChunks(ctx, "demo", vec(t, "card"), f, 5, 100); len(hits) != 1 || hits[0].EntityID != "TCK-000002" {
			t.Fatalf("date filter %+v", hits)
		}
		if hits, _ := s.SearchChunks(ctx, "other", vec(t, "SSO"), domain.Filter{}, 5, 100); len(hits) != 1 {
			t.Fatalf("tenant isolation %+v", hits)
		}
	})
	t.Run("SearchEntitiesExcludes", func(t *testing.T) {
		s := newStore(t)
		seed(t, s)
		v, err := s.EntityVector(ctx, "demo", "TCK-000001")
		if err != nil || len(v) != 384 {
			t.Fatalf("vector %d %v", len(v), err)
		}
		hits, err := s.SearchEntities(ctx, "demo", v, domain.Filter{Kinds: []string{domain.KindTicket}, ExcludeID: "TCK-000001"}, 2)
		if err != nil || len(hits) != 2 || hits[0].EntityID != "TCK-000002" {
			t.Fatalf("similar %+v %v", hits, err)
		}
		art, _ := s.SearchEntities(ctx, "demo", v, domain.Filter{Kinds: []string{domain.KindArticle}}, 1)
		if len(art) != 1 || art[0].EntityID != "KB-0101" {
			t.Fatalf("article %+v", art)
		}
	})
	t.Run("NotFound", func(t *testing.T) {
		s := newStore(t)
		seed(t, s)
		if _, err := s.Get(ctx, "demo", "TCK-404"); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("get: %v", err)
		}
		if _, err := s.Get(ctx, "other", "TCK-000003"); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("other tenant's entity: %v", err)
		}
		if _, err := s.History(ctx, "demo", "TCK-404", 5); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("history: %v", err)
		}
		if _, err := s.EntityVector(ctx, "demo", "TCK-404"); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("vector: %v", err)
		}
	})
	t.Run("ListPagesNewestFirst", func(t *testing.T) {
		s := newStore(t)
		seed(t, s)
		list, total, err := s.List(ctx, "demo", domain.ListQuery{Limit: 2})
		if err != nil || total != 5 || len(list) != 2 || list[0].EntityID != "TCK-000003" {
			t.Fatalf("page 1 %v total %d %v", ids(list), total, err)
		}
		list, _, _ = s.List(ctx, "demo", domain.ListQuery{Limit: 2, Offset: 4})
		if len(list) != 1 {
			t.Fatalf("last page %v", ids(list))
		}
	})
	t.Run("DeadLetters", func(t *testing.T) {
		s := newStore(t)
		dl := func(tenant string, off int64) domain.DeadLetter {
			return domain.DeadLetter{TenantID: tenant, Topic: "emb.cdc.events", Partition: 1, Offset: off, Key: tenant + "/TCK-1",
				Reason: "poison", Stage: "decode", ErrorType: "poison", ErrorMessage: "not JSON", Attempts: 1, Payload: "{",
				Headers: map[string]string{"dlt-reason": "poison"}, FailedAt: base.Add(time.Duration(off) * time.Minute)}
		}
		for _, d := range []domain.DeadLetter{dl("demo", 1), dl("", 2), dl("other", 3), dl("demo", 4), dl("demo", 4)} {
			if err := s.AddDeadLetter(ctx, d); err != nil {
				t.Fatal(err)
			}
		}
		got, err := s.DeadLetters(ctx, "demo", false, 10)
		if err != nil || len(got) != 2 || got[0].Offset != 4 || got[0].Headers["dlt-reason"] != "poison" {
			t.Fatalf("demo dead letters %+v %v", got, err)
		}
		if got, _ := s.DeadLetters(ctx, "demo", true, 10); len(got) != 3 {
			t.Fatalf("operator view %d", len(got))
		}
		if st, _ := s.Stats(ctx, "demo"); st.DeadLetters != 2 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("DeadLettersOfAnyBytes", func(t *testing.T) {
		s := newStore(t)
		avro := "\x00\x00\x00\x00\x07\xffé"
		if err := s.AddDeadLetter(ctx, domain.DeadLetter{TenantID: "demo", EntityID: avro, Topic: "emb.cdc.events", Offset: 9, Key: avro,
			Reason: "poison", Stage: "decode", ErrorType: "poison", ErrorMessage: "bad " + avro, Payload: avro,
			Headers: map[string]string{"x-" + avro: avro}}); err != nil {
			t.Fatal(err)
		}
		got, err := s.DeadLetters(ctx, "demo", false, 10)
		if err != nil || len(got) != 1 || !strings.HasSuffix(got[0].Payload, "\x07\uFFFDé") || !strings.HasPrefix(got[0].Key, "\uFFFD") {
			t.Fatalf("%+v %v", got, err)
		}
	})
	t.Run("WritesStayUnannouncedUntilConfirmed", func(t *testing.T) {
		s := newStore(t)
		r1 := Rec(t, "demo", "TCK-000020", domain.KindTicket, 1, "Export fails", "The CSV export times out.", "data", "negative", base)
		d2 := Del("demo", "TCK-000020", domain.KindTicket, 2)
		apply(t, s, r1, d2, r1) // the last one is stale and announces nothing
		got, err := s.Unannounced(ctx, "demo", "TCK-000020")
		if err != nil || len(got) != 2 || got[0].Version != 1 || got[1].Version != 2 || got[1].Op != domain.OpDelete {
			t.Fatalf("unannounced %+v %v", got, err)
		}
		want := r1.Announcement(got[0].IndexedAt)
		if got[0] != want || got[0].IndexedAt.IsZero() {
			t.Fatalf("announcement\n got  %+v\n want %+v", got[0], want)
		}
		if err := s.Announced(ctx, got[0], domain.Announcement{TenantID: "other", EntityID: "TCK-000020", Version: 9}); err != nil {
			t.Fatal(err)
		}
		if got, _ := s.Unannounced(ctx, "demo", "TCK-000020"); len(got) != 1 || got[0].Version != 2 {
			t.Fatalf("after confirming version 1: %+v", got)
		}
		if err := s.Announced(ctx, got[1]); err != nil {
			t.Fatal(err)
		}
		if got, _ := s.Unannounced(ctx, "demo", "TCK-000020"); len(got) != 0 {
			t.Fatalf("after confirming version 2: %+v", got)
		}
	})
	t.Run("ImpossibleRecordsArePermanentErrors", func(t *testing.T) {
		s := newStore(t)
		r := Rec(t, "demo", "TCK-000030", domain.KindTicket, 1, "a", "b c.", "data", "neutral", base)
		r.Vectors = nil
		if _, err := s.Apply(ctx, r); !retry.IsPermanent(err) {
			t.Fatalf("chunks without vectors: %v", err)
		}
		if _, err := s.Apply(ctx, domain.IndexRecord{}); !retry.IsPermanent(err) {
			t.Fatalf("no ids: %v", err)
		}
	})
	t.Run("AVectorWithoutDirectionHasSimilarityZero", func(t *testing.T) {
		s := newStore(t)
		// only stopwords: the hashing embedder gives the zero vector
		apply(t, s, Rec(t, "demo", "TCK-000040", domain.KindTicket, 1, "Hello", "Hello thanks.", "other", "neutral", base),
			Rec(t, "demo", "TCK-000041", domain.KindTicket, 1, "Card charged", "Card charged twice.", "billing", "neutral", base))
		for _, q := range []string{"card charged", "hello"} {
			chunks, err := s.SearchChunks(ctx, "demo", vec(t, q), domain.Filter{}, 5, 10)
			if err != nil {
				t.Fatal(err)
			}
			entities, err := s.SearchEntities(ctx, "demo", vec(t, q), domain.Filter{}, 5)
			if err != nil {
				t.Fatal(err)
			}
			for _, hits := range [][]domain.Hit{chunks, entities} {
				if len(hits) != 2 {
					t.Fatalf("%q: %d hits, want 2", q, len(hits))
				}
				if _, err := json.Marshal(hits); err != nil {
					t.Fatalf("%q: the answer cannot be sent: %v", q, err)
				}
			}
			if q != "hello" && (chunks[0].EntityID != "TCK-000041" || chunks[1].Score != 0) {
				t.Fatalf("%q: %+v", q, chunks)
			}
		}
	})
	t.Run("Stats", func(t *testing.T) {
		s := newStore(t)
		seed(t, s)
		apply(t, s, Del("demo", "TCK-000003", domain.KindTicket, 2))
		st, err := s.Stats(ctx, "demo")
		if err != nil || st.Tickets != 2 || st.Articles != 2 || st.Deleted != 1 || st.Versions != 6 || st.Chunks == 0 {
			t.Fatalf("stats %+v %v", st, err)
		}
	})
	t.Run("CheckEmbedder", func(t *testing.T) {
		s := newStore(t)
		if err := s.CheckEmbedder(ctx, emb.Name(), 384); err != nil {
			t.Fatal(err)
		}
		seed(t, s)
		if err := s.CheckEmbedder(ctx, emb.Name(), 384); err != nil {
			t.Fatal(err)
		}
		if err := s.CheckEmbedder(ctx, "openai:text-embedding-3-small", 1536); err == nil {
			t.Fatal("a different embedder was accepted over existing vectors")
		}
		if err := s.Ping(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func ids(es []domain.Entity) []string {
	out := make([]string, len(es))
	for i, e := range es {
		out[i] = e.EntityID
	}
	return out
}
