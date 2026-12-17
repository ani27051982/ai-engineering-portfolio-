// Tests for the embedding cache: LRU eviction, embedder-specific keys and
// vector encoding round trips.
//
// Author: Animesh Kumar Dubey

package embcache

import (
	"context"
	"testing"
)

func TestMemoryLRUEvictsLeastRecentlyUsed(t *testing.T) {
	m := NewMemory(2)
	ctx := context.Background()
	_ = m.SetMany(ctx, map[string][]float32{"a": {1}})
	_ = m.SetMany(ctx, map[string][]float32{"b": {2}})
	_, _ = m.GetMany(ctx, []string{"a"}) // a is now newest
	_ = m.SetMany(ctx, map[string][]float32{"c": {3}})
	got, _ := m.GetMany(ctx, []string{"a", "b", "c"})
	if len(got) != 2 || got["b"] != nil || got["a"][0] != 1 || m.Len() != 2 {
		t.Fatalf("got %v", got)
	}
	off := NewMemory(0)
	_ = off.SetMany(ctx, map[string][]float32{"a": {1}})
	if got, _ := off.GetMany(ctx, []string{"a"}); len(got) != 0 {
		t.Fatal("size 0 must disable the cache")
	}
}

func TestKeyDependsOnEmbedderAndEncodingRoundTrips(t *testing.T) {
	if Key("a", "text") == Key("b", "text") || Key("a", "x") == Key("a", "y") {
		t.Fatal("keys collide")
	}
	v := []float32{0.5, -2.25, 1e-7}
	got, err := Decode(Encode(v))
	if err != nil || len(got) != 3 || got[1] != -2.25 {
		t.Fatalf("%v %v", got, err)
	}
	if _, err := Decode([]byte{1, 2, 3}); err == nil {
		t.Fatal("odd length accepted")
	}
}
