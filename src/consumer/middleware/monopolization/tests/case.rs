//! A generated monopolization window: the intervals of a few keys, a
//! threshold, and a check instant, with a model of the check.

use std::sync::Arc;
use std::time::Duration;

use interval::IntervalSet;
use interval::interval_set::ToIntervalSet;
use interval::prelude::{Bounded, Intersection, Union};
use quanta::Instant;
use quick_cache::sync::Cache;
use quickcheck::{Arbitrary, Gen};

use super::super::MonopolizationHandler;
use crate::{Partition, TopicPartitionKey};

pub(super) const TEST_TOPIC: &str = "test-topic";
pub(super) const TEST_PARTITION: Partition = 0;
pub(super) const NANOS_PER_MS: u64 = 1_000_000;

/// One generated scenario: a window, an integer-percent threshold, a check
/// instant, and the execution intervals of 1 to 3 keys. Everything is
/// millisecond-granular so occupancies land below, on, and above the
/// threshold boundary. Key `i` is [`key`]`(i)`.
#[derive(Clone, Debug)]
pub(crate) struct WindowedCase {
    window_ms: u64,
    threshold_pct: u8,
    now_ms: u64,
    /// Per-key `(start_ms, len_ms)` execution intervals; a key with no
    /// intervals is never inserted, exercising the untracked-key fast path.
    /// Start+length (not start/end) keeps every shrunk pair a valid,
    /// non-inverted interval.
    keys: Vec<Vec<(u64, u64)>>,
}

impl Arbitrary for WindowedCase {
    fn arbitrary(g: &mut Gen) -> Self {
        let window_ms = u64::arbitrary(g) % 991_u64 + 10_u64;
        // The check instant lands before, inside, or well past the first full
        // window, so `window_start` both saturates to zero and does not.
        let now_ms = u64::arbitrary(g) % (3_u64 * window_ms);
        let key_count = usize::arbitrary(g) % 3_usize + 1_usize;
        let keys = (0..key_count)
            .map(|_| {
                let interval_count = usize::arbitrary(g) % 5_usize;
                (0..interval_count)
                    .map(|_| {
                        // Starts range past `now` and lengths up to a full
                        // window, so intervals fall before, across, and after
                        // both window edges.
                        let start = u64::arbitrary(g) % (now_ms + window_ms);
                        let len = u64::arbitrary(g) % (window_ms + 1_u64);
                        (start, len)
                    })
                    .collect()
            })
            .collect();
        Self {
            window_ms,
            threshold_pct: u8::arbitrary(g) % 99_u8 + 1_u8,
            now_ms,
            keys,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let base = self.clone();
        Box::new(self.keys.shrink().map(move |keys| Self {
            keys,
            ..base.clone()
        }))
    }
}

impl WindowedCase {
    /// A handler over `inner` with the case's threshold and window. Its cache
    /// holds the intervals of each key, in nanoseconds after `reference`.
    pub(crate) fn handler<T>(&self, inner: T, reference: Instant) -> MonopolizationHandler<T> {
        let threshold = f64::from(self.threshold_pct) / 100.0_f64;
        let window = Duration::from_millis(self.window_ms);
        let intervals = Arc::new(Cache::new(16_usize));
        for index in 0..self.keys.len() {
            if let Some(set) = self.intervals(index) {
                intervals.insert(key(index), Arc::new(set));
            }
        }
        MonopolizationHandler {
            key_intervals: Some(intervals),
            ..seeded(inner, threshold, window, reference)
        }
    }

    /// The count of keys.
    pub(crate) fn keys(&self) -> usize {
        self.keys.len()
    }

    /// The time from the handler's reference instant to the check instant.
    pub(crate) fn elapsed(&self) -> Duration {
        Duration::from_millis(self.now_ms)
    }

    /// The model: whether key `index` spent more than the threshold of the
    /// window in its handler at the check instant.
    ///
    /// The integer comparison is the exact form of the production float
    /// comparison: at millisecond granularity the smallest nonzero gap between
    /// `occupied / window` and `pct / 100` is ~1e-8, far above f64 rounding
    /// error, so the two decisions always agree.
    pub(crate) fn monopolized(&self, index: usize) -> bool {
        let window = self.window_ms * NANOS_PER_MS;
        let now = self.now_ms * NANOS_PER_MS;
        self.intervals(index).is_some_and(|set| {
            let occupied = model_windowed_nanos(&set, now.saturating_sub(window), now);
            u128::from(occupied) * 100_u128 > u128::from(self.threshold_pct) * u128::from(window)
        })
    }

    /// The intervals of key `index` in nanoseconds; `None` when it has none.
    fn intervals(&self, index: usize) -> Option<IntervalSet<u64>> {
        let nanos: Vec<(u64, u64)> = self
            .keys
            .get(index)?
            .iter()
            .map(|&(start, len)| (start * NANOS_PER_MS, (start + len) * NANOS_PER_MS))
            .collect();
        interval_set(&nanos)
    }
}

/// The key of index `index`. The run tests name the key of a run `k0`, so
/// key 0 of a case is the run's key.
pub(crate) fn key(index: usize) -> TopicPartitionKey {
    TopicPartitionKey::new(
        TEST_TOPIC.into(),
        TEST_PARTITION,
        format!("k{index}").into(),
    )
}

/// A handler over `inner` with an empty interval cache, which a test seeds
/// directly. No telemetry event loop runs.
pub(super) fn seeded<T>(
    inner: T,
    threshold: f64,
    window: Duration,
    reference: Instant,
) -> MonopolizationHandler<T> {
    MonopolizationHandler {
        handler: inner,
        topic: TEST_TOPIC.into(),
        partition: TEST_PARTITION,
        reference_instant: reference,
        key_intervals: Some(Arc::new(Cache::new(16_usize))),
        monopolization_threshold: threshold,
        window_duration: window,
    }
}

/// Folds `(lower, upper)` pairs into an `IntervalSet`; `None` when empty.
pub(super) fn interval_set(pairs: &[(u64, u64)]) -> Option<IntervalSet<u64>> {
    let (&first, rest) = pairs.split_first()?;
    Some(rest.iter().fold([first].to_interval_set(), |set, &pair| {
        set.union(&[pair].to_interval_set())
    }))
}

/// Windowed-occupancy oracle: measures a stored interval set inside the
/// window `[window_start, now]` with the interval library's own
/// `intersection` — the allocating form the production clamp-and-sum
/// replaced, kept here as the reference it must stay equivalent to.
fn model_windowed_nanos(intervals: &IntervalSet<u64>, window_start: u64, now: u64) -> u64 {
    intervals
        .intersection(&[(window_start, now)].to_interval_set())
        .iter()
        .map(|iv| iv.upper().saturating_sub(iv.lower()))
        .sum()
}
