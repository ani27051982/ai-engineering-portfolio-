// Author: Animesh Kumar Dubey

// Package bucket is an in-process token bucket used to stay under a model
// provider's tokens-per-minute limit. Waiters reserve tokens in arrival order
// (the balance may go negative), so a large batch is not starved by small ones.
package bucket

import (
	"context"
	"sync"
	"time"
)

// Bucket refills at Rate tokens per second up to Burst.
type Bucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time

	// Now and Sleep are replaceable in tests.
	Now   func() time.Time
	Sleep func(ctx context.Context, d time.Duration) error
}

// New returns a full bucket.
func New(ratePerSecond float64, burst int) *Bucket {
	return &Bucket{rate: ratePerSecond, burst: float64(burst), tokens: float64(burst), Now: time.Now,
		Sleep: func(ctx context.Context, d time.Duration) error {
			t := time.NewTimer(d)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
				return nil
			}
		}}
}

// PerMinute returns a bucket for a tokens-per-minute limit with one second of burst.
func PerMinute(tokensPerMinute int) *Bucket {
	rate := float64(tokensPerMinute) / 60
	return New(rate, max(int(rate), 1))
}

// Reserve takes n tokens and returns how long the caller must wait before using
// them. A request larger than the burst waits for a full bucket only, but all
// its tokens are charged: the balance goes negative and the callers after it
// wait until the debt is paid, so the average rate holds.
func (b *Bucket) Reserve(n int) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.Now()
	if !b.last.IsZero() {
		b.tokens = min(b.burst, b.tokens+now.Sub(b.last).Seconds()*b.rate)
	}
	b.last = now
	missing := min(float64(n), b.burst) - b.tokens
	b.tokens -= float64(n)
	if missing <= 0 {
		return 0
	}
	return time.Duration(missing / b.rate * float64(time.Second))
}

// cancel returns n reserved tokens (the wait was abandoned).
func (b *Bucket) cancel(n int) {
	b.mu.Lock()
	b.tokens = min(b.burst, b.tokens+float64(n))
	b.mu.Unlock()
}

// Wait blocks until n tokens are available and takes them. It returns how long
// it waited. If ctx ends first the reservation is returned.
func (b *Bucket) Wait(ctx context.Context, n int) (time.Duration, error) {
	d := b.Reserve(n)
	if d <= 0 {
		return 0, nil
	}
	if err := b.Sleep(ctx, d); err != nil {
		b.cancel(n)
		return 0, err
	}
	return d, nil
}

// Available returns the current balance (negative while waiters queue).
func (b *Bucket) Available() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.Now()
	t := b.tokens
	if !b.last.IsZero() {
		t = min(b.burst, t+now.Sub(b.last).Seconds()*b.rate)
	}
	return t
}
