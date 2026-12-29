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
    ///
    /// A permit that is dropped without a result (the call was cancelled, or failed for a
    /// reason that says nothing about the provider) gives the probe back, so that the next
    /// call can try.
    pub fn permit(&self) -> Option<Permit<'_>> {
        let mut s = self.state.lock();
        let probe = match *s {
            State::Closed { .. } => false,
            State::Open { until } if self.clock.now() < until => return None,
            State::HalfOpen { probing: true } => return None,
            State::Open { .. } | State::HalfOpen { probing: false } => {
                *s = State::HalfOpen { probing: true };
                true
            }
        };
        Some(Permit { breaker: self, probe, reported: false })
    }

    /// Reports a success.
    pub fn on_success(&self) {
        *self.state.lock() = State::Closed { failures: 0 };
    }

    /// Reports a failure of the provider (connect error, timeout, 5xx, a broken reply).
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

/// Permission for one call, see [`CircuitBreaker::permit`].
#[derive(Debug)]
pub struct Permit<'a> {
    breaker: &'a CircuitBreaker,
    probe: bool,
    reported: bool,
}

impl Permit<'_> {
    /// The call answered.
    pub fn success(mut self) {
        self.reported = true;
        self.breaker.on_success();
    }

    /// A streamed call answered with its headers. That ends a probe; whether the stream is
    /// good is reported when it ends, so earlier failures still count.
    pub fn opened(mut self) {
        self.reported = true;
        let mut s = self.breaker.state.lock();
        if !matches!(*s, State::Closed { .. }) {
            *s = State::Closed { failures: 0 };
        }
    }

    /// The call failed.
    pub fn failure(mut self) {
        self.reported = true;
        self.breaker.on_failure();
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        if self.probe && !self.reported {
            let mut s = self.breaker.state.lock();
            if *s == (State::HalfOpen { probing: true }) {
                *s = State::HalfOpen { probing: false };
            }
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
            b.permit().unwrap().failure();
        }
        assert_eq!((b.state(), b.failures()), ("closed", 2));
        b.on_failure();
        assert_eq!(b.state(), "open");
        assert!(b.permit().is_none());
        clock.advance(Duration::from_secs(11));
        assert_eq!(b.state(), "half_open");
        let probe = b.permit().expect("one probe");
        assert!(b.permit().is_none(), "only one probe at a time");
        probe.failure();
        assert_eq!(b.state(), "open");
        clock.advance(Duration::from_secs(11));
        b.permit().unwrap().success();
        assert_eq!(b.state(), "closed");
        assert!(b.permit().is_some() && b.permit().is_some());
    }

    #[test]
    fn a_cancelled_probe_is_given_back() {
        let clock = Arc::new(FakeClock(Mutex::new(Instant::now())));
        let b = CircuitBreaker::new(1, Duration::from_secs(10), clock.clone());
        b.permit().unwrap().failure();
        clock.advance(Duration::from_secs(11));
        let probe = b.permit().expect("one probe");
        assert!(b.permit().is_none());
        drop(probe);
        b.permit().expect("the next call may probe").success();
        assert_eq!(b.state(), "closed");
        drop(b.permit());
        assert_eq!(b.state(), "closed");
    }

    #[test]
    fn a_stream_that_opens_does_not_forget_earlier_failures() {
        let b = CircuitBreaker::new(2, Duration::from_secs(10), Arc::new(SystemClock));
        for _ in 0..2 {
            b.permit().unwrap().opened();
            b.on_failure(); // the stream broke off
        }
        assert_eq!(b.state(), "open");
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
