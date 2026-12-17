//go:build integration

// Integration test of the Redis-backed dedup window for applied event ids.
//
// Author: Animesh Kumar Dubey

package dedup

import (
	"context"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/testenv"
)

func TestRedisWindow(t *testing.T) {
	c, prefix := testenv.Redis(t)
	w := &Redis{Client: c, Prefix: prefix, TTL: time.Hour}
	ctx := context.Background()
	if seen, err := w.Seen(ctx, "ev-1"); err != nil || seen {
		t.Fatalf("seen before mark: %v %v", seen, err)
	}
	if err := w.Mark(ctx, "ev-1", "ev-2"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"ev-1", "ev-2"} {
		if seen, _ := w.Seen(ctx, id); !seen {
			t.Fatalf("%s not seen after mark", id)
		}
	}
	if ttl := c.TTL(ctx, prefix+"dedup:ev-1").Val(); ttl <= 0 || ttl > time.Hour {
		t.Fatalf("ttl %v", ttl)
	}
}
