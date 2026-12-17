//go:build integration

// Integration test of the Redis embedding cache round trip and its TTL.
//
// Author: Animesh Kumar Dubey

package embcache

import (
	"context"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/testenv"
)

func TestRedisCacheRoundTripAndTTL(t *testing.T) {
	c, prefix := testenv.Redis(t)
	r := &Redis{Client: c, Prefix: prefix, TTL: time.Minute}
	ctx := context.Background()
	k1, k2 := Key("hashing-stand-in-384", "a"), Key("hashing-stand-in-384", "b")
	if err := r.SetMany(ctx, map[string][]float32{k1: {0.25, -1, 3.5}}); err != nil {
		t.Fatal(err)
	}
	got, err := r.GetMany(ctx, []string{k1, k2})
	if err != nil || len(got) != 1 || got[k1][2] != 3.5 {
		t.Fatalf("got %v (%v)", got, err)
	}
	ttl := c.TTL(ctx, prefix+"ec:"+k1).Val()
	if ttl <= 0 || ttl > time.Minute {
		t.Fatalf("ttl %v", ttl)
	}
}
