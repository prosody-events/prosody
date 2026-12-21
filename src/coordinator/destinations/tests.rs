//! The check of a destination topic against the recovery window.

use super::{DestinationError, TopicSettings};
use crate::Topic;
use quickcheck::{Arbitrary, Gen, TestResult};
use quickcheck_macros::quickcheck;
use std::time::Duration;

/// A window and topic settings near each edge of the check.
#[derive(Clone, Debug)]
struct Case {
    window_ms: i64,
    settings: TopicSettings,
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let window_ms = i64::from(u32::arbitrary(g) % 100_000) + 60_000;
        let near = |g: &mut Gen| match u8::arbitrary(g) % 5 {
            0 => None,
            1 => Some(-1),
            2 => Some(window_ms - 1),
            3 => Some(window_ms),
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
/// window, and names the first setting that does not. An absent value takes
/// the broker default, which the check cannot see, so only a compacted topic
/// needs `min.compaction.lag.ms`.
///
/// Falsify: accept a positive `retention.bytes`, or skip the compaction lag.
#[quickcheck]
fn prop_check_names_the_first_unsafe_setting(case: Case) -> TestResult {
    let Case {
        window_ms,
        settings,
    } = case;
    let topic = Topic::from("destination");
    let short = |value: Option<i64>| value.is_some_and(|ms| ms != -1 && ms < window_ms);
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
            .is_none_or(|ms| ms < window_ms)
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
