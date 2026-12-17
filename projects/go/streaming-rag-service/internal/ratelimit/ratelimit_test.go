// Tests for the in-memory token bucket: bursts, refill and the Retry-After
// value.
//
// Author: Animesh Kumar Dubey

package ratelimit

import (
	"context"
	"testing"
	"time"
)

func TestMemoryBucketBurstsRefillsAndReportsRetryAfter(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(0, 0)
	m := NewMemory(Params{Rate: 2, Burst: 3})
	m.Now = func() time.Time { return now }
	for i := range 3 {
		d, _ := m.Allow(ctx, "acme", 1)
		if !d.Allowed || d.Remaining != 2-i || d.Limit != 3 {
			t.Fatalf("request %d: %+v", i, d)
		}
	}
	d, _ := m.Allow(ctx, "acme", 1)
	if d.Allowed || d.RetryAfter != 500*time.Millisecond {
		t.Fatalf("over limit: %+v", d)
	}
	// another tenant has its own bucket
	if d, _ := m.Allow(ctx, "globex", 1); !d.Allowed {
		t.Fatal("tenants share a bucket")
	}
	now = now.Add(time.Second) // two tokens back
	for range 2 {
		if d, _ := m.Allow(ctx, "acme", 1); !d.Allowed {
			t.Fatal("bucket did not refill")
		}
	}
	if d, _ := m.Allow(ctx, "acme", 1); d.Allowed {
		t.Fatal("refilled more than the elapsed time allows")
	}
	now = now.Add(time.Hour)
	if d, _ := m.Allow(ctx, "acme", 1); d.Remaining != 2 {
		t.Fatalf("bucket exceeded its capacity: %+v", d)
	}
}
