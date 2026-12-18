//! Reconnect backoff for the persistent source: exponential, capped, with
//! `U[0.5, 1.0]` jitter from std's randomly-keyed `RandomState` (no `rand`).

#![cfg_attr(not(feature = "pubsub"), allow(dead_code))]

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::time::Duration;

/// Consecutive-failure counter plus a jitter source.
#[derive(Debug)]
pub(crate) struct Backoff {
    attempt: u32,
    seed: RandomState,
    counter: u64,
}

impl Default for Backoff {
    fn default() -> Self {
        Self::new()
    }
}

impl Backoff {
    pub fn new() -> Self {
        Self {
            attempt: 0,
            seed: RandomState::new(),
            counter: 0,
        }
    }

    /// Failures since the last success.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Record one more failure and return the delay before the next attempt:
    /// `min(max, initial * 2^(attempt-1)) * jitter`.  `jitter` is clamped to
    /// `[0.5, 1.0]`.
    pub fn next_delay(&mut self, initial: Duration, max: Duration, jitter: f64) -> Duration {
        self.attempt = self.attempt.saturating_add(1);
        let exp = self.attempt.saturating_sub(1).min(62);
        let base = (initial.as_secs_f64() * (1u64 << exp) as f64).min(max.as_secs_f64());
        let j = if jitter.is_finite() {
            jitter.clamp(0.5, 1.0)
        } else {
            1.0
        };
        Duration::from_secs_f64((base * j).max(0.0))
    }

    /// A fresh jitter factor in `[0.5, 1.0]`.
    pub fn jitter(&mut self) -> f64 {
        self.counter = self.counter.wrapping_add(1);
        let mut h = self.seed.build_hasher();
        h.write_u64(self.counter);
        let unit = (h.finish() >> 11) as f64 / (1u64 << 53) as f64; // [0, 1)
        0.5 + unit * 0.5
    }

    /// Reset after a success.  Returns `true` when there had been failures
    /// (i.e. this success is a recovery).
    pub fn reset(&mut self) -> bool {
        std::mem::take(&mut self.attempt) > 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const I: Duration = Duration::from_millis(500);
    const M: Duration = Duration::from_secs(30);

    #[test]
    fn grows_monotonically_and_caps() {
        let mut b = Backoff::new();
        let delays: Vec<Duration> = (0..12).map(|_| b.next_delay(I, M, 1.0)).collect();
        assert_eq!(delays[0], Duration::from_millis(500));
        assert_eq!(delays[1], Duration::from_millis(1000));
        assert_eq!(delays[2], Duration::from_millis(2000));
        for w in delays.windows(2) {
            assert!(w[1] >= w[0], "{delays:?}");
        }
        assert_eq!(*delays.last().unwrap(), M);
        assert_eq!(b.attempt(), 12);
        // Huge attempt counts never overflow.
        for _ in 0..200 {
            assert!(b.next_delay(I, M, 1.0) <= M);
        }
    }

    #[test]
    fn jitter_is_bounded_and_varies() {
        let mut b = Backoff::new();
        let js: Vec<f64> = (0..1000).map(|_| b.jitter()).collect();
        assert!(js.iter().all(|j| (0.5..=1.0).contains(j)), "{js:?}");
        let distinct: std::collections::BTreeSet<u64> = js.iter().map(|j| j.to_bits()).collect();
        assert!(distinct.len() > 900, "jitter does not vary");
        // Out-of-range jitter is clamped.
        let mut b = Backoff::new();
        assert_eq!(b.next_delay(I, M, 0.0), Duration::from_millis(250));
        let mut b = Backoff::new();
        assert_eq!(b.next_delay(I, M, 7.0), Duration::from_millis(500));
        let mut b = Backoff::new();
        assert_eq!(b.next_delay(I, M, f64::NAN), Duration::from_millis(500));
    }

    #[test]
    fn reset_reports_recovery() {
        let mut b = Backoff::new();
        assert!(!b.reset());
        b.next_delay(I, M, 1.0);
        b.next_delay(I, M, 1.0);
        assert!(b.reset());
        assert_eq!(b.attempt(), 0);
        assert_eq!(b.next_delay(I, M, 1.0), I);
    }
}
