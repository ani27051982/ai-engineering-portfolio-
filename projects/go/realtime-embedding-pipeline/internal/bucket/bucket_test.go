// Tests for the in-process token bucket: ordered waits, refills, burst caps and
// cancelled waits.
//
// Author: Animesh Kumar Dubey

package bucket

import (
	"context"
	"testing"
	"time"
)

func fake(b *Bucket) (*time.Time, *[]time.Duration) {
	now := time.Unix(0, 0)
	var slept []time.Duration
	b.Now = func() time.Time { return now }
	b.Sleep = func(_ context.Context, d time.Duration) error { slept = append(slept, d); now = now.Add(d); return nil }
	return &now, &slept
}

func TestWaitQueuesInOrderAndRefills(t *testing.T) {
	b := New(100, 100) // 100 tokens per second
	_, slept := fake(b)
	ctx := context.Background()
	if d, _ := b.Wait(ctx, 100); d != 0 {
		t.Fatalf("full bucket waited %v", d)
	}
	if d, _ := b.Wait(ctx, 50); d != 500*time.Millisecond {
		t.Fatalf("waited %v, want 500ms", d)
	}
	if len(*slept) != 1 {
		t.Fatalf("sleeps %v", *slept)
	}
}

func TestOversizedRequestIsCappedAtBurst(t *testing.T) {
	b := New(10, 10)
	fake(b)
	if d := b.Reserve(1000); d != 0 {
		t.Fatalf("a request larger than the burst waited %v on a full bucket", d)
	}
}

func TestCancelledWaitReturnsTokens(t *testing.T) {
	b := New(1, 10)
	fake(b)
	b.Reserve(10)
	b.Sleep = func(ctx context.Context, d time.Duration) error { return context.Canceled }
	if _, err := b.Wait(context.Background(), 5); err == nil {
		t.Fatal("no error")
	}
	if got := b.Available(); got != 0 {
		t.Fatalf("available %v, want 0 after the cancelled reservation is returned", got)
	}
	if PerMinute(600).Available() != 10 {
		t.Fatal("per minute burst")
	}
}

func TestALargeBatchIsPaidInFull(t *testing.T) {
	b := PerMinute(60_000) // 1,000 tokens per second, one second of burst
	fake(b)
	if d := b.Reserve(4000); d != 0 {
		t.Fatalf("waited %v on a full bucket", d)
	}
	if d := b.Reserve(1); d < 3*time.Second || d > 3100*time.Millisecond {
		t.Fatalf("the call after a batch of 4,000 tokens waits %v, want about 3 s", d)
	}
	b.cancel(1)
	b.cancel(4000)
	if got := b.Available(); got != 1000 {
		t.Fatalf("available %v after both were cancelled", got)
	}
}
