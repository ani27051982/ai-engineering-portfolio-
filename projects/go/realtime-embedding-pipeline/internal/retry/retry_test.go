// Tests for retry with backoff: success after retries, permanent errors, capped
// jitter and cancellation.
//
// Author: Animesh Kumar Dubey

package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func noSleep(context.Context, time.Duration) error { return nil }

func TestDoRetriesUntilSuccess(t *testing.T) {
	var waits []time.Duration
	p := Policy{MaxAttempts: 5, Base: 100 * time.Millisecond, Max: time.Second, Sleep: noSleep,
		Rand: func() float64 { return 1 }, OnRetry: func(_ int, _ error, d time.Duration) { waits = append(waits, d) }}
	n, err := p.Do(context.Background(), func(_ context.Context, a int) error {
		if a < 4 {
			return errors.New("flaky")
		}
		return nil
	})
	if err != nil || n != 4 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond}
	for i, w := range want {
		if waits[i] != w {
			t.Fatalf("waits %v, want %v", waits, want)
		}
	}
}

func TestPermanentAndExhaustedErrorsStop(t *testing.T) {
	p := Policy{MaxAttempts: 3, Sleep: noSleep}
	n, err := p.Do(context.Background(), func(context.Context, int) error { return Permanent(errors.New("bad request")) })
	if n != 1 || !IsPermanent(err) || err.Error() != "bad request" {
		t.Fatalf("permanent: n=%d %v", n, err)
	}
	n, err = p.Do(context.Background(), func(context.Context, int) error { return errors.New("down") })
	if n != 3 || err == nil || IsPermanent(err) {
		t.Fatalf("exhausted: n=%d %v", n, err)
	}
	if Permanent(nil) != nil {
		t.Fatal("Permanent(nil) must be nil")
	}
}

func TestBackoffIsCappedAndJittered(t *testing.T) {
	p := Policy{Base: 100 * time.Millisecond, Max: 500 * time.Millisecond}
	for attempt := 1; attempt < 40; attempt++ {
		d := p.Backoff(attempt)
		if d < 50*time.Millisecond || d > 500*time.Millisecond {
			t.Fatalf("attempt %d: %v", attempt, d)
		}
	}
}

func TestCancelledContextStopsWaiting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Sleep(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
