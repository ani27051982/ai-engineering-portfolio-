// Author: Animesh Kumar Dubey

// Package retry runs an operation with exponential backoff and jitter. Errors
// wrapped with Permanent are not retried.
package retry

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// Policy is a retry policy: up to MaxAttempts calls, waiting between them a
// backoff that doubles from Base up to Max, with equal jitter (half fixed,
// half random) so that many workers failing together do not retry together.
type Policy struct {
	MaxAttempts int
	Base        time.Duration
	Max         time.Duration
	// Rand returns a number in [0, 1); nil uses math/rand/v2.
	Rand func() float64
	// Sleep waits for d or until ctx is done; nil uses a timer.
	Sleep func(ctx context.Context, d time.Duration) error
	// OnRetry is called before each wait (logging, metrics); may be nil.
	OnRetry func(attempt int, err error, delay time.Duration)
}

type permanent struct{ err error }

func (p permanent) Error() string { return p.err.Error() }
func (p permanent) Unwrap() error { return p.err }

// Permanent marks err as not worth retrying.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanent{err}
}

// IsPermanent reports whether err was marked with Permanent.
func IsPermanent(err error) bool {
	var p permanent
	return errors.As(err, &p)
}

// Backoff returns the wait after the given failed attempt (1-based).
func (p Policy) Backoff(attempt int) time.Duration {
	base, maxD := p.Base, p.Max
	if base <= 0 {
		base = 100 * time.Millisecond
	}
	if maxD < base {
		maxD = base
	}
	ceil := maxD
	if shift := attempt - 1; shift < 30 && base<<shift < maxD {
		ceil = base << shift
	}
	r := p.Rand
	if r == nil {
		r = rand.Float64
	}
	return ceil/2 + time.Duration(r()*float64(ceil/2))
}

// Do calls fn until it succeeds, returns a permanent error, the attempts run
// out, or ctx is done. It returns the number of calls made and the last error.
func (p Policy) Do(ctx context.Context, fn func(ctx context.Context, attempt int) error) (int, error) {
	maxAttempts := max(p.MaxAttempts, 1)
	sleep := p.Sleep
	if sleep == nil {
		sleep = Sleep
	}
	for attempt := 1; ; attempt++ {
		err := fn(ctx, attempt)
		if err == nil {
			return attempt, nil
		}
		if IsPermanent(err) || attempt >= maxAttempts || ctx.Err() != nil {
			return attempt, err
		}
		d := p.Backoff(attempt)
		if p.OnRetry != nil {
			p.OnRetry(attempt, err, d)
		}
		if serr := sleep(ctx, d); serr != nil {
			return attempt, errors.Join(err, serr)
		}
	}
}

// Sleep waits for d or until ctx is done.
func Sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
