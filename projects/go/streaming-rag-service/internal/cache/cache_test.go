// Tests for the semantic answer cache: shared suite, expiry, revision handling
// and vector encoding.
//
// Author: Animesh Kumar Dubey

package cache

import (
	"context"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/embed"
)

func vec(xs ...float32) []float32 { return embed.Normalize(xs) }

func entry(q string, rev int64, fp string, v []float32) Entry {
	return Entry{Question: q, Vector: v, Fingerprint: fp, Revision: rev, Payload: json.RawMessage(`{"answer":"` + q + `"}`)}
}

func anyQuestion(string) bool { return true }

// Suite runs the behaviour every Cache must have; the Redis integration test
// runs it too.
func Suite(t *testing.T, c Cache) {
	ctx := context.Background()
	q := vec(1, 0, 0)
	near := vec(1, 0.1, 0) // cosine ~0.995
	far := vec(0, 1, 0)
	if _, _, ok, err := c.Lookup(ctx, "acme", 1, "fp", q, 0.95, anyQuestion); ok || err != nil {
		t.Fatalf("empty cache hit (err %v)", err)
	}
	if err := c.Store(ctx, "acme", entry("leave", 1, "fp", q)); err != nil {
		t.Fatal(err)
	}
	e, sim, ok, err := c.Lookup(ctx, "acme", 1, "fp", near, 0.95, anyQuestion)
	if err != nil || !ok || e.Question != "leave" || sim < 0.99 || string(e.Payload) != `{"answer":"leave"}` {
		t.Fatalf("near lookup: %+v %.3f %v %v", e, sim, ok, err)
	}
	if math.Abs(float64(e.Vector[0]-q[0])) > 1e-6 {
		t.Fatal("vector not preserved")
	}
	if _, _, ok, _ := c.Lookup(ctx, "acme", 1, "fp", far, 0.95, anyQuestion); ok {
		t.Fatal("dissimilar question hit")
	}
	if _, _, ok, _ := c.Lookup(ctx, "acme", 1, "other-fp", q, 0.95, anyQuestion); ok {
		t.Fatal("different request settings hit")
	}
	if _, _, ok, _ := c.Lookup(ctx, "acme", 2, "fp", q, 0.95, anyQuestion); ok {
		t.Fatal("a newer revision must miss")
	}
	if _, _, ok, _ := c.Lookup(ctx, "globex", 1, "fp", q, 0.95, anyQuestion); ok {
		t.Fatal("another tenant hit")
	}
	// the best of several entries wins
	if err := c.Store(ctx, "acme", entry("exact", 1, "fp", near)); err != nil {
		t.Fatal(err)
	}
	if e, _, _, _ := c.Lookup(ctx, "acme", 1, "fp", near, 0.95, anyQuestion); e.Question != "exact" {
		t.Fatalf("best match = %q", e.Question)
	}
	// a closer entry whose question the caller rejects gives way to the next one
	notExact := func(q string) bool { return q != "exact" }
	if e, _, ok, _ := c.Lookup(ctx, "acme", 1, "fp", near, 0.95, notExact); !ok || e.Question != "leave" {
		t.Fatalf("with a rejected question: hit %v %q", ok, e.Question)
	}
}

func TestMemorySuite(t *testing.T) { Suite(t, NewMemory(10, time.Minute)) }

func TestMemoryExpiresAndBoundsEntries(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1000, 0)
	m := NewMemory(2, time.Minute)
	m.Now = func() time.Time { return now }
	for i, q := range []string{"a", "b", "c"} {
		_ = m.Store(ctx, "acme", entry(q, 1, "fp", vec(float32(i+1), 1)))
	}
	if n := len(m.entries["acme"][1]); n != 2 {
		t.Fatalf("kept %d entries, want 2", n)
	}
	if _, _, ok, _ := m.Lookup(ctx, "acme", 1, "fp", vec(1, 1), 0.999, anyQuestion); ok {
		t.Fatal("evicted oldest entry still hit")
	}
	now = now.Add(2 * time.Minute)
	if _, _, ok, _ := m.Lookup(ctx, "acme", 1, "fp", vec(3, 1), 0.99, anyQuestion); ok {
		t.Fatal("expired entry hit")
	}
}

func TestMemoryDropsOlderRevisions(t *testing.T) {
	ctx := context.Background()
	m := NewMemory(10, time.Minute)
	_ = m.Store(ctx, "acme", entry("old", 1, "fp", vec(1, 0)))
	_ = m.Store(ctx, "acme", entry("new", 2, "fp", vec(1, 0)))
	if _, ok := m.entries["acme"][1]; ok {
		t.Fatal("revision 1 entries kept after revision 2 was stored")
	}
	// Many index operations can lie between two answers.
	_ = m.Store(ctx, "globex", entry("other tenant", 1, "fp", vec(1, 0)))
	_ = m.Store(ctx, "acme", entry("newer", 100, "fp", vec(1, 0)))
	if n := len(m.entries["acme"]); n != 1 {
		t.Fatalf("%d revisions kept, want only the newest", n)
	}
	if len(m.entries["globex"]) != 1 {
		t.Fatal("another tenant's entries were dropped")
	}
	// An answer that was being written while the corpus changed is not kept.
	_ = m.Store(ctx, "acme", entry("late", 99, "fp", vec(1, 0)))
	if n := len(m.entries["acme"]); n != 1 {
		t.Fatalf("a late answer of an older revision was kept (%d revisions)", n)
	}
}

func TestVectorEncoding(t *testing.T) {
	v := []float32{0.25, -1.5, 3e-8, 0}
	got, err := DecodeVector(EncodeVector(v))
	if err != nil || len(got) != 4 || got[0] != 0.25 || got[1] != -1.5 || got[2] != 3e-8 {
		t.Fatalf("%v %v", got, err)
	}
	if _, err := DecodeVector("AAA"); err == nil {
		t.Fatal("bad length accepted")
	}
}
