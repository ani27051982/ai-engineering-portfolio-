//go:build integration

// Integration test that the Redis rate limiter bucket is shared across clients
// and kept per tenant.
//
// Author: Animesh Kumar Dubey

package ratelimit

import (
	"context"
	"testing"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/testenv"
)

func TestRedisBucketIsSharedAndPerTenant(t *testing.T) {
	c, prefix := testenv.Redis(t)
	a := &Redis{Client: c, Prefix: prefix, Rate: 0.01, Burst: 3}
	b := &Redis{Client: c, Prefix: prefix, Rate: 0.01, Burst: 3} // a second replica
	ctx := context.Background()
	allowed := 0
	for i := range 6 {
		l := a
		if i%2 == 1 {
			l = b
		}
		d, err := l.Allow(ctx, "demo")
		if err != nil {
			t.Fatal(err)
		}
		if d.Allowed {
			allowed++
		} else if d.RetryAfter <= 0 {
			t.Fatalf("refusal without retry-after: %+v", d)
		}
	}
	if allowed != 3 {
		t.Fatalf("allowed %d across replicas, want the burst of 3", allowed)
	}
	if d, _ := a.Allow(ctx, "other"); !d.Allowed {
		t.Fatal("other tenant limited by demo's bucket")
	}
}
