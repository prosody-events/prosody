//! Unit tests for consumer-build configuration cross-checks.

use super::{ConsumerConfiguration, ConsumerConfigurationBuilder, MAX_UNCOMMITTED};
use crate::ByteSize;
use crate::test_util::kafka::near_bound;
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::num::NonZeroU64;
use std::time::Duration;
use validator::Validate;

/// A builder setter of a millisecond setting.
type Setter = fn(&mut ConsumerConfigurationBuilder, Duration) -> &mut ConsumerConfigurationBuilder;

/// A reader needs Kafka coordinates, but it does not need a topic subscription.
///
/// Falsify: require one subscribed topic in [`ConsumerConfiguration`].
#[test]
fn consumer_configuration_allows_no_topic_subscription() {
    let config = required().build();
    assert!(matches!(config, Ok(config) if config.subscribed_topics.is_empty()));
}

/// A byte count from one byte to about 2^63, so the boundaries of every
/// librdkafka byte range stay reachable from quickcheck's small integers.
fn byte_count(exponent: u8, offset: u32) -> ByteSize {
    let bytes = (1_u64 << (exponent % 63)).saturating_add(u64::from(offset));
    ByteSize::new(NonZeroU64::MIN.saturating_add(bytes - 1))
}

/// A consumer configuration with only its required fields set.
fn required() -> ConsumerConfigurationBuilder {
    let mut builder = ConsumerConfiguration::builder();
    builder
        .bootstrap_servers(vec!["kafka:9092".to_owned()])
        .group_id("configuration");
    builder
}

/// The fetch sizes are accepted exactly when librdkafka can carry them and
/// the partition prefetch is not above the fetch response limit. librdkafka
/// carries a prefetch as a queue limit in whole KiB and as a partition fetch
/// size. A response limit must hold its default record limit, and leave room
/// for 512 bytes of framing in a 32-bit size.
///
/// Falsify: widen the `partition_prefetch` or the `fetch_max_bytes` range in
/// [`ConsumerConfiguration`], or drop its `validate_prefetch` rule.
#[quickcheck]
fn prop_fetch_sizes_accept_only_what_librdkafka_carries(
    prefetch: (u8, u32),
    limit: (u8, u32),
    near: Option<bool>,
) -> Result<bool> {
    // An exponent below 31 keeps the prefetch near its own range. `near` puts
    // the limit at the prefetch, or one byte below it.
    let prefetch = byte_count(prefetch.0 % 31, prefetch.1);
    let limit = match near {
        None => byte_count(limit.0, limit.1),
        Some(below) => ByteSize::bytes(prefetch.get() - u64::from(below)),
    };
    let config = required()
        .partition_prefetch(prefetch)
        .fetch_max_bytes(limit)
        .build()?;
    let carried = (1 << 10_u32..=1_000_000_000).contains(&prefetch.get())
        && (1_000_000..=u64::from(i32::MAX.unsigned_abs()) - 512).contains(&limit.get())
        && prefetch.get() <= limit.get();
    Ok(config.validate().is_ok() == carried)
}

/// The validator accepts a millisecond setting exactly when it is at least one
/// whole millisecond and at most the setting's maximum. A shorter duration
/// truncates to zero milliseconds, which has a special meaning.
///
/// Falsify: move either bound in `validate_millis`, raise a maximum, or drop
/// the validator of any setting.
#[quickcheck]
fn prop_millisecond_settings_accept_only_their_range(
    anchor: u8,
    below: bool,
    exponent: u8,
) -> Result<bool> {
    let (day, wait_max) = (Duration::from_hours(24), Duration::from_secs(59));
    let settings: [(Setter, Duration); 4] = [
        (ConsumerConfigurationBuilder::commit_interval, day),
        (ConsumerConfigurationBuilder::statistics_interval, day),
        (ConsumerConfigurationBuilder::fetch_wait, wait_max),
        (ConsumerConfigurationBuilder::stall_threshold, day),
    ];
    for (set, max) in settings {
        let value = near_bound(Duration::from_millis(1), max, anchor, below, exponent);
        let config = set(&mut required(), value).build()?;
        let carried = value.as_millis() >= 1 && value <= max;
        if config.validate().is_ok() != carried {
            return Ok(false);
        }
    }
    Ok(true)
}

/// `max_uncommitted` is accepted exactly from 1 to [`MAX_UNCOMMITTED`].
///
/// Falsify: widen the `max_uncommitted` range in [`ConsumerConfiguration`].
#[quickcheck]
fn prop_max_uncommitted_accepts_only_its_range(upper: bool, delta: i8) -> Result<bool> {
    let bound = if upper { MAX_UNCOMMITTED } else { 1 };
    let value = bound.saturating_add_signed(isize::from(delta % 3));
    let config = required().max_uncommitted(value).build()?;
    Ok(config.validate().is_ok() == (1..=MAX_UNCOMMITTED).contains(&value))
}

/// The defaults survive their own validation, so a consumer that configures
/// nothing builds.
#[test]
fn the_defaults_validate() -> Result<()> {
    required().build()?.validate()?;
    Ok(())
}
