//! The check of a destination topic against the recovery window, and the
//! bound of the cache of verified topics.

use super::{CAPACITY, DestinationError, Destinations, TopicSettings};
use crate::Topic;
use color_eyre::eyre::{Result, ensure};
use quickcheck::{Arbitrary, Gen, TestResult};
use quickcheck_macros::quickcheck;
use std::time::Duration;

/// The clock margin of the model: five minutes.
const MARGIN_MS: i64 = 300_000;

/// A window and topic settings near each edge of the check.
#[derive(Clone, Debug)]
struct Case {
    window_ms: i64,
    settings: TopicSettings,
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let window_ms = i64::from(u32::arbitrary(g) % 100_000) + 60_000;
        let required = window_ms + MARGIN_MS;
        let near = |g: &mut Gen| match u8::arbitrary(g) % 6 {
            0 => None,
            1 => Some(-1),
            2 => Some(required - 1),
            3 => Some(required),
            4 => Some(window_ms),
            _ => Some(i64::arbitrary(g)),
        };
        let cleanup_policy = g
            .choose(&["delete", "compact", "compact,delete", "delete, compact", ""])
            .copied()
            .unwrap_or_default()
            .to_owned();
        let settings = TopicSettings {
            retention_ms: near(g),
            retention_bytes: near(g),
            cleanup_policy,
            min_compaction_lag_ms: near(g),
            partitions: usize::from(u8::arbitrary(g) % 3),
        };
        Self {
            window_ms,
            settings,
        }
    }
}

/// The check accepts exactly the topics that keep each record for the
/// window plus the clock margin, and names the first setting that does not.
/// An absent value takes the broker default, which the check cannot see, so
/// only a compacted topic needs `min.compaction.lag.ms`.
///
/// Falsify: accept a positive `retention.bytes`, skip the compaction lag, or
/// drop the clock margin.
#[quickcheck]
fn prop_check_names_the_first_unsafe_setting(case: Case) -> TestResult {
    let Case {
        window_ms,
        settings,
    } = case;
    let topic = Topic::from("destination");
    let required = window_ms + MARGIN_MS;
    let short = |value: Option<i64>| value.is_some_and(|ms| ms != -1 && ms < required);
    let compacts = settings
        .cleanup_policy
        .split(',')
        .any(|policy| policy.trim() == "compact");
    let expected = if settings.partitions == 0 {
        Some("missing")
    } else if short(settings.retention_ms) {
        Some("retention.ms")
    } else if settings.retention_bytes.is_some_and(|bytes| bytes != -1) {
        Some("retention.bytes")
    } else if compacts
        && settings
            .min_compaction_lag_ms
            .is_none_or(|ms| ms < required)
    {
        Some("min.compaction.lag.ms")
    } else {
        None
    };

    let window = Duration::from_millis(window_ms.unsigned_abs());
    let actual = match settings.check(topic, window) {
        Ok(()) => None,
        Err(DestinationError::Missing(_)) => Some("missing"),
        Err(DestinationError::Bytes(_)) => Some("retention.bytes"),
        Err(DestinationError::Time { setting, .. }) => Some(setting),
        Err(DestinationError::Kafka(_)) => Some("kafka"),
    };
    if actual == expected {
        return TestResult::passed();
    }
    TestResult::error(format!(
        "the check of {settings:?} over {window_ms} ms named {actual:?}, expected {expected:?}"
    ))
}

/// The cache of verified topics never keeps more than [`CAPACITY`] names.
/// After four times as many distinct topics, it still keeps at least half of
/// its capacity.
///
/// Falsify: create the cache with four times its capacity.
#[test]
fn the_verified_topics_stay_within_the_capacity() -> Result<()> {
    let destinations = Destinations::new();
    let topic = |at: usize| Topic::from(format!("verified-{at}").as_str());
    let inserted = 4 * CAPACITY;
    for at in 0..inserted {
        destinations.insert(topic(at));
    }

    let kept = (0..inserted)
        .filter(|&at| destinations.verified(topic(at)))
        .count();
    ensure!(
        (CAPACITY / 2..=CAPACITY).contains(&kept),
        "the cache kept {kept} of {inserted} topics, with a capacity of {CAPACITY}"
    );
    Ok(())
}
