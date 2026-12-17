//go:build integration

// Integration tests for the Redis token bucket: sharing between clients,
// atomicity and refill.
//
// Author: Animesh Kumar Dubey

package ratelimit

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/testenv"
)

func TestRedisBucketIsSharedAndAtomic(t *testing.T) {
	ctx := context.Background()
	c, prefix := testenv.Redis(t)
	// two limiters (two API replicas) share one bucket
	a := &Redis{Client: c, Prefix: prefix, P: Params{Rate: 0.5, Burst: 10}}
	b := &Redis{Client: c, Prefix: prefix, P: Params{Rate: 0.5, Burst: 10}}
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for i := range 30 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l := a
			if i%2 == 1 {
				l = b
			}
			d, err := l.Allow(ctx, "acme", 1)
			if err != nil {
				t.Error(err)
				return
			}
			if d.Allowed {
				allowed.Add(1)
			} else if d.RetryAfter <= 0 || d.RetryAfter > 2*time.Second+time.Millisecond {
				t.Errorf("retry after %v", d.RetryAfter)
			}
		}()
	}
	wg.Wait()
	if n := allowed.Load(); n != 10 {
		t.Fatalf("%d of 30 concurrent requests allowed, want exactly the burst of 10", n)
	}
	if d, _ := a.Allow(ctx, "globex", 1); !d.Allowed || d.Remaining != 9 || d.Limit != 10 {
		t.Fatalf("other tenant: %+v", d)
	}
	if ttl := c.PTTL(ctx, prefix+"rl:acme").Val(); ttl <= 0 {
		t.Fatalf("bucket key has no expiry: %v", ttl)
	}
}

func TestRedisBucketRefills(t *testing.T) {
	ctx := context.Background()
	c, prefix := testenv.Redis(t)
	l := &Redis{Client: c, Prefix: prefix, P: Params{Rate: 20, Burst: 2}}
	for range 2 {
		if d, _ := l.Allow(ctx, "acme", 1); !d.Allowed {
			t.Fatal("burst denied")
		}
	}
	if d, _ := l.Allow(ctx, "acme", 1); d.Allowed {
		t.Fatal("over burst allowed")
	}
	time.Sleep(120 * time.Millisecond) // 20/s refills two tokens in 100ms
	if d, _ := l.Allow(ctx, "acme", 1); !d.Allowed {
		t.Fatal("bucket did not refill")
	}
}
