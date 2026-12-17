// Author: Animesh Kumar Dubey

//! A circuit breaker per upstream: after `failure_threshold` consecutive failures it
//! opens and calls are skipped (the policy's next upstream answers) for `open_for`;
//! then one probe call is let through (half-open). A successful probe closes it, a
//! failed one opens it again. The clock is injected so tests do not sleep.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

/// A source of the current time.
pub trait Clock: Send + Sync + std::fmt::Debug {
    /// Now.
    fn now(&self) -> Instant;
}

/// The system clock.
#[derive(Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Closed { failures: u32 },
    Open { until: Instant },
    HalfOpen { probing: bool },
}

/// The breaker.
#[derive(Debug)]
pub struct CircuitBreaker {
    state: Mutex<State>,
    threshold: u32,
    open_for: Duration,
    clock: Arc<dyn Clock>,
}

impl CircuitBreaker {
    /// A closed breaker.
    pub fn new(threshold: u32, open_for: Duration, clock: Arc<dyn Clock>) -> Self {
        Self { state: Mutex::new(State::Closed { failures: 0 }), threshold: threshold.max(1), open_for, clock }
    }

    /// Whether a call may go ahead now. In half-open state only one probe is allowed
    /// until its result is reported.
    pub fn allow(&self) -> bool {
        let mut s = self.state.lock();
        match *s {
            State::Closed { .. } => true,
            State::Open { until } if self.clock.now() >= until => {
                *s = State::HalfOpen { probing: true };
                true
            }
            State::Open { .. } => false,
            State::HalfOpen { probing: false } => {
                *s = State::HalfOpen { probing: true };
                true
            }
            State::HalfOpen { probing: true } => false,
        }
    }

    /// Reports a success.
    pub fn on_success(&self) {
        *self.state.lock() = State::Closed { failures: 0 };
    }

    /// Reports a failure (connect error, timeout, 429, 5xx).
    pub fn on_failure(&self) {
        let mut s = self.state.lock();
        *s = match *s {
            State::Closed { failures } if failures + 1 < self.threshold => State::Closed { failures: failures + 1 },
            _ => State::Open { until: self.clock.now() + self.open_for },
        };
    }

    /// `closed`, `open` or `half_open`.
    pub fn state(&self) -> &'static str {
        match *self.state.lock() {
            State::Closed { .. } => "closed",
            State::Open { until } if self.clock.now() >= until => "half_open",
            State::Open { .. } => "open",
            State::HalfOpen { .. } => "half_open",
        }
    }

    /// Consecutive failures while closed.
    pub fn failures(&self) -> u32 {
        match *self.state.lock() {
            State::Closed { failures } => failures,
            _ => self.threshold,
        }
    }
}

/// Delay before retry `attempt` (1-based): `base * 2^(attempt-1)`, capped, with up to
/// 25 percent jitter derived from `seed` (so concurrent retries spread out).
pub fn backoff(attempt: u32, base: Duration, cap: Duration, seed: u64) -> Duration {
    let exp = base.saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1).min(16))).min(cap);
    let mut x = seed.wrapping_add(u64::from(attempt)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^= x >> 31;
    let jitter = (x % 1000) as f64 / 1000.0 * 0.25;
    exp.mul_f64(1.0 - jitter)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct FakeClock(Mutex<Instant>);
    impl Clock for FakeClock {
        fn now(&self) -> Instant {
            *self.0.lock()
        }
    }
    impl FakeClock {
        fn advance(&self, d: Duration) {
            *self.0.lock() += d;
        }
    }

    #[test]
    fn opens_after_threshold_then_lets_one_probe_through() {
        let clock = Arc::new(FakeClock(Mutex::new(Instant::now())));
        let b = CircuitBreaker::new(3, Duration::from_secs(10), clock.clone());
        for _ in 0..2 {
            assert!(b.allow());
            b.on_failure();
        }
        assert_eq!((b.state(), b.failures()), ("closed", 2));
        b.on_failure();
        assert_eq!(b.state(), "open");
        assert!(!b.allow());
        clock.advance(Duration::from_secs(11));
        assert_eq!(b.state(), "half_open");
        assert!(b.allow(), "one probe");
        assert!(!b.allow(), "only one probe at a time");
        b.on_failure();
        assert_eq!(b.state(), "open");
        clock.advance(Duration::from_secs(11));
        assert!(b.allow());
        b.on_success();
        assert_eq!(b.state(), "closed");
        assert!(b.allow() && b.allow());
    }

    #[test]
    fn a_success_resets_the_failure_count() {
        let b = CircuitBreaker::new(2, Duration::from_secs(1), Arc::new(SystemClock));
        b.on_failure();
        b.on_success();
        b.on_failure();
        assert_eq!(b.state(), "closed");
    }

    #[test]
    fn backoff_doubles_with_bounded_jitter() {
        let base = Duration::from_millis(100);
        let cap = Duration::from_secs(2);
        for seed in 0..50 {
            let d1 = backoff(1, base, cap, seed);
            let d3 = backoff(3, base, cap, seed);
            assert!(d1 <= base && d1 >= base.mul_f64(0.75));
            assert!(d3 <= base * 4 && d3 >= (base * 4).mul_f64(0.75));
            assert!(backoff(30, base, cap, seed) <= cap);
        }
    }
}
