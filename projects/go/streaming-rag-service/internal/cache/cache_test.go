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

// Suite runs the behaviour every Cache must have; the Redis integration test
// runs it too.
func Suite(t *testing.T, c Cache) {
	ctx := context.Background()
	q := vec(1, 0, 0)
	near := vec(1, 0.1, 0) // cosine ~0.995
	far := vec(0, 1, 0)
	if _, _, ok, err := c.Lookup(ctx, "acme", 1, "fp", q, 0.95); ok || err != nil {
		t.Fatalf("empty cache hit (err %v)", err)
	}
	if err := c.Store(ctx, "acme", entry("leave", 1, "fp", q)); err != nil {
		t.Fatal(err)
	}
	e, sim, ok, err := c.Lookup(ctx, "acme", 1, "fp", near, 0.95)
	if err != nil || !ok || e.Question != "leave" || sim < 0.99 || string(e.Payload) != `{"answer":"leave"}` {
		t.Fatalf("near lookup: %+v %.3f %v %v", e, sim, ok, err)
	}
	if math.Abs(float64(e.Vector[0]-q[0])) > 1e-6 {
		t.Fatal("vector not preserved")
	}
	if _, _, ok, _ := c.Lookup(ctx, "acme", 1, "fp", far, 0.95); ok {
		t.Fatal("dissimilar question hit")
	}
	if _, _, ok, _ := c.Lookup(ctx, "acme", 1, "other-fp", q, 0.95); ok {
		t.Fatal("different request settings hit")
	}
	if _, _, ok, _ := c.Lookup(ctx, "acme", 2, "fp", q, 0.95); ok {
		t.Fatal("a newer revision must miss")
	}
	if _, _, ok, _ := c.Lookup(ctx, "globex", 1, "fp", q, 0.95); ok {
		t.Fatal("another tenant hit")
	}
	// the best of several entries wins
	if err := c.Store(ctx, "acme", entry("exact", 1, "fp", near)); err != nil {
		t.Fatal(err)
	}
	if e, _, _, _ := c.Lookup(ctx, "acme", 1, "fp", near, 0.95); e.Question != "exact" {
		t.Fatalf("best match = %q", e.Question)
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
	if n := len(m.entries[memKey("acme", 1)]); n != 2 {
		t.Fatalf("kept %d entries, want 2", n)
	}
	if _, _, ok, _ := m.Lookup(ctx, "acme", 1, "fp", vec(1, 1), 0.999); ok {
		t.Fatal("evicted oldest entry still hit")
	}
	now = now.Add(2 * time.Minute)
	if _, _, ok, _ := m.Lookup(ctx, "acme", 1, "fp", vec(3, 1), 0.99); ok {
		t.Fatal("expired entry hit")
	}
}

func TestMemoryDropsOlderRevisions(t *testing.T) {
	ctx := context.Background()
	m := NewMemory(10, time.Minute)
	_ = m.Store(ctx, "acme", entry("old", 1, "fp", vec(1, 0)))
	_ = m.Store(ctx, "acme", entry("new", 2, "fp", vec(1, 0)))
	if _, ok := m.entries[memKey("acme", 1)]; ok {
		t.Fatal("revision 1 entries kept after revision 2 was stored")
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
