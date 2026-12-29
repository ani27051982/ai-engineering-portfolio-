//go:build integration

// Integration tests for the Redis answer cache: the shared cache suite,
// trimming and expiry.
//
// Author: Animesh Kumar Dubey

package cache

import (
	"context"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/testenv"
)

func TestRedisSuite(t *testing.T) {
	c, prefix := testenv.Redis(t)
	Suite(t, &Redis{Client: c, Prefix: prefix, MaxEntries: 10, TTL: time.Minute})
}

func TestRedisTrimsAndExpires(t *testing.T) {
	ctx := context.Background()
	c, prefix := testenv.Redis(t)
	r := &Redis{Client: c, Prefix: prefix, MaxEntries: 3, TTL: 30 * time.Second}
	for i := range 5 {
		if err := r.Store(ctx, "acme", entry("q", 4, "fp", vec(float32(i+1), 1))); err != nil {
			t.Fatal(err)
		}
	}
	key := prefix + "cache:acme:r4"
	if n := c.LLen(ctx, key).Val(); n != 3 {
		t.Fatalf("list length %d, want 3", n)
	}
	if ttl := c.TTL(ctx, key).Val(); ttl <= 0 || ttl > 30*time.Second {
		t.Fatalf("ttl %v", ttl)
	}
	// a corrupt entry is skipped, not fatal
	c.LPush(ctx, key, "{not json")
	if _, _, ok, err := r.Lookup(ctx, "acme", 4, "fp", vec(5, 1), 0.99, anyQuestion); err != nil || !ok {
		t.Fatalf("lookup with a corrupt entry: %v %v", ok, err)
	}
}
