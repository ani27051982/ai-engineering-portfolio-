// Tests for the in-memory per-tenant rate limiter's token bucket refill.
//
// Author: Animesh Kumar Dubey

package ratelimit

import (
	"context"
	"testing"
	"time"
)

func TestMemoryBucketRefillsAtTheRate(t *testing.T) {
	now := time.Unix(1000, 0)
	m := NewMemory(2, 3)
	m.Now = func() time.Time { return now }
	ctx := context.Background()
	for i := range 3 {
		if d, _ := m.Allow(ctx, "demo"); !d.Allowed || d.Remaining != 2-i {
			t.Fatalf("request %d: %+v", i, d)
		}
	}
	d, _ := m.Allow(ctx, "demo")
	if d.Allowed || d.RetryAfter != 500*time.Millisecond {
		t.Fatalf("fourth request %+v", d)
	}
	now = now.Add(500 * time.Millisecond)
	if d, _ := m.Allow(ctx, "demo"); !d.Allowed {
		t.Fatalf("after refill %+v", d)
	}
}

func TestMemoryBucketsArePerTenant(t *testing.T) {
	m := NewMemory(0.001, 1)
	ctx := context.Background()
	if d, _ := m.Allow(ctx, "demo"); !d.Allowed {
		t.Fatal("demo refused")
	}
	if d, _ := m.Allow(ctx, "demo"); d.Allowed {
		t.Fatal("demo allowed twice")
	}
	if d, _ := m.Allow(ctx, "other"); !d.Allowed {
		t.Fatal("other tenant refused because of demo")
	}
}
