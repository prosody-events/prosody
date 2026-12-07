//! Each configuration rejects a degenerate value before startup, and accepts
//! every valid one.

use crate::cassandra::CassandraConfiguration;
use crate::consumer::middleware::defer::DeferConfiguration;
use crate::consumer::middleware::monopolization::MonopolizationConfiguration;
use crate::consumer::middleware::retry::RetryConfiguration;
use crate::consumer::middleware::scheduler::SchedulerConfiguration;
use crate::consumer::middleware::timeout::TimeoutConfiguration;
use crate::consumer::{ConsumerConfiguration, ConsumerConfigurationBuilder};
use crate::loader::KafkaLoaderConfiguration;
use crate::producer::ProducerConfiguration;
use crate::telemetry::TelemetryEmitterConfiguration;
use crate::test_util::kafka::near_bound;
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::time::Duration;
use validator::Validate;

/// Whether a configuration with one or two durations set passes validation.
type Check = fn(Duration, Duration) -> Result<bool>;

/// Whether a valid configuration holds the two durations.
type Rule = fn(Duration, Duration) -> bool;

/// A duration that is not zero.
fn non_zero(value: Duration, _: Duration) -> bool {
    !value.is_zero()
}

/// A consumer configuration with only its required fields set.
fn consumer() -> ConsumerConfigurationBuilder {
    let mut builder = ConsumerConfiguration::builder();
    builder
        .bootstrap_servers(vec!["kafka:9092".to_owned()])
        .group_id("configuration");
    builder
}

/// Each duration setting with a lower bound accepts exactly the values in
/// its range. A zero duration fails before startup, and so does a retry
/// delay limit below the retry base.
///
/// Falsify: drop the `validate_non_zero` rule of any field in the rows, or
/// the retry `validate_max_delay` rule.
#[quickcheck]
fn prop_durations_accept_only_their_range(
    anchor: u8,
    below: bool,
    exponent: u8,
    other: (u8, bool, u8),
) -> Result<bool> {
    let hour = Duration::from_hours(1);
    let value = near_bound(Duration::from_millis(1), hour, anchor, below, exponent);
    let other = near_bound(Duration::from_millis(1), hour, other.0, other.1, other.2);
    let rows: [(Check, Rule); 9] = [
        (
            |value, _| Ok(consumer().poll_interval(value).build()?.validate().is_ok()),
            non_zero,
        ),
        (
            |value, _| {
                Ok(consumer()
                    .shutdown_timeout(value)
                    .build()?
                    .validate()
                    .is_ok())
            },
            non_zero,
        ),
        (
            |value, _| {
                let builder = MonopolizationConfiguration::builder()
                    .window_duration(value)
                    .build();
                Ok(builder?.validate().is_ok())
            },
            non_zero,
        ),
        (
            |value, _| {
                let builder = SchedulerConfiguration::builder().max_wait(value).build();
                Ok(builder?.validate().is_ok())
            },
            non_zero,
        ),
        (
            |value, _| {
                Ok(DeferConfiguration::builder()
                    .failure_window(value)
                    .build()
                    .is_ok())
            },
            non_zero,
        ),
        (
            |value, _| {
                Ok(KafkaLoaderConfiguration::builder()
                    .seek_timeout(value)
                    .build()
                    .is_ok())
            },
            non_zero,
        ),
        (
            |value, _| {
                let builder = ProducerConfiguration::builder()
                    .bootstrap_servers(vec!["kafka:9092".to_owned()])
                    .source_system("configuration")
                    .send_timeout(value)
                    .build();
                Ok(builder?.validate().is_ok())
            },
            non_zero,
        ),
        (
            |value, _| {
                Ok(TimeoutConfiguration::builder()
                    .timeout(value)
                    .build()?
                    .validate()
                    .is_ok())
            },
            non_zero,
        ),
        (
            |base, limit| {
                let builder = RetryConfiguration::builder()
                    .base(base)
                    .max_delay(limit)
                    .build();
                Ok(builder?.validate().is_ok())
            },
            |base, limit| base.as_millis() >= 1 && limit >= base,
        ),
    ];

    for (check, rule) in rows {
        if check(value, other)? != rule(value, other) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A Cassandra rack is accepted only together with a datacenter.
///
/// Falsify: drop the `validate_rack` rule of [`CassandraConfiguration`].
#[quickcheck]
fn prop_cassandra_rack_needs_a_datacenter(datacenter: bool, rack: bool) -> Result<bool> {
    let config = CassandraConfiguration::builder()
        .nodes(vec!["cassandra:9042".to_owned()])
        .datacenter(datacenter.then(|| "dc1".to_owned()))
        .rack(rack.then(|| "rack1".to_owned()))
        .build()?;
    Ok(config.validate().is_ok() == (datacenter || !rack))
}

/// The telemetry topic is accepted exactly when it is not empty.
///
/// Falsify: drop the `length` rule of [`TelemetryEmitterConfiguration`].
#[quickcheck]
fn prop_telemetry_topic_is_not_empty(topic: String) -> Result<bool> {
    let empty = topic.is_empty();
    let config = TelemetryEmitterConfiguration::builder()
        .topic(topic)
        .build()?;
    Ok(config.validate().is_ok() != empty)
}
