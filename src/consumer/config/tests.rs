//! Unit tests for consumer-build configuration cross-checks.

use super::{ConsumerConfigurationBuilder, MAX_UNCOMMITTED};
use crate::ByteSize;
use crate::test_util::kafka::{consumer, near_bound};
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
    let config = consumer().build();
    assert!(matches!(config, Ok(config) if config.subscribed_topics.is_empty()));
}

/// A byte count from one byte to about 2^63, so the boundaries of every
/// librdkafka byte range stay reachable from quickcheck's small integers.
fn byte_count(exponent: u8, offset: u32) -> ByteSize {
    let bytes = (1_u64 << (exponent % 63)).saturating_add(u64::from(offset));
    ByteSize::new(NonZeroU64::MIN.saturating_add(bytes - 1))
}

/// A partition prefetch is accepted exactly when librdkafka can carry it as a
/// queue limit in whole KiB and as a partition fetch size.
///
/// Falsify: widen the `partition_prefetch` range in [`ConsumerConfiguration`].
#[quickcheck]
fn prop_partition_prefetch_accepts_only_what_librdkafka_carries(
    exponent: u8,
    offset: u32,
) -> Result<bool> {
    let prefetch = byte_count(exponent, offset);
    let config = consumer().partition_prefetch(prefetch).build()?;
    let carried = (1 << 10_u32..=1_000_000_000).contains(&prefetch.get());
    Ok(config.validate().is_ok() == carried)
}

/// A fetch response limit is accepted exactly when librdkafka can carry it:
/// at least its default record limit, and room for 512 bytes of framing in a
/// 32-bit size.
///
/// Falsify: widen the `fetch_max_bytes` range in [`ConsumerConfiguration`].
#[quickcheck]
fn prop_fetch_max_bytes_accepts_only_what_librdkafka_carries(
    exponent: u8,
    offset: u32,
) -> Result<bool> {
    let limit = byte_count(exponent, offset);
    let config = consumer().fetch_max_bytes(limit).build()?;
    let carried = (1_000_000..=u64::from(i32::MAX.unsigned_abs()) - 512).contains(&limit.get());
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
        let config = set(&mut consumer(), value).build()?;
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
    let config = consumer().max_uncommitted(value).build()?;
    Ok(config.validate().is_ok() == (1..=MAX_UNCOMMITTED).contains(&value))
}

/// The defaults survive their own validation, so a consumer that configures
/// nothing builds.
#[test]
fn the_defaults_validate() -> Result<()> {
    consumer().build()?.validate()?;
    Ok(())
}

/// The preflight check and the configuration agree at each limit.
#[quickcheck]
fn prop_transactional_limits(raw: u16) -> Result<bool> {
    let n = 1024 + usize::from(raw) % 8977;
    let mut config = consumer().max_transactional_sends_per_call(n).build()?;
    let limits = config.transactional_send_limits()?;
    let bytes = 8 << 20_u32;
    config.validate()?;
    config.max_transactional_bytes_per_call = ByteSize::bytes(8_388_609);
    Ok(limits.check_call(n, bytes, 32).is_ok()
        && limits.check_call(n + 1, bytes, 32).is_err()
        && limits.check_call(n, bytes + 1, 32).is_err()
        && limits.check_call(n, bytes, 33).is_err()
        && limits.metadata_bytes(n) == Some(128 * 1024 - 3 - 16 * 1024)
        && limits.metadata_bytes(n + 1).is_none()
        && config.validate().is_err()
        && config.transactional_send_limits().is_err())
}
