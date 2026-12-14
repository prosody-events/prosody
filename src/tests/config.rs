//! Each configuration rejects a degenerate value before startup, and accepts
//! every valid one. Each rejection names the environment variable and the
//! value that it received.

use crate::cassandra::CassandraConfiguration;
use crate::consumer::middleware::defer::DeferConfiguration;
use crate::consumer::middleware::monopolization::MonopolizationConfiguration;
use crate::consumer::middleware::retry::RetryConfiguration;
use crate::consumer::middleware::scheduler::SchedulerConfiguration;
use crate::consumer::{ConsumerConfiguration, ConsumerConfigurationBuilder};
use crate::loader::KafkaLoaderConfiguration;
use crate::producer::ProducerConfiguration;
use crate::telemetry::TelemetryEmitterConfiguration;
use crate::test_util::kafka::near_bound;
use color_eyre::Result;
use humantime::format_duration;
use quickcheck_macros::quickcheck;
use std::fmt::Display;
use std::time::Duration;
use validator::Validate;

/// Builds a configuration with one duration set, and returns the text of its
/// validation error.
type Check = fn(Duration) -> Result<Option<String>>;

/// The text of the error of `result`, or `None` when it holds a value.
fn rejection<T, E: Display>(result: Result<T, E>) -> Option<String> {
    result.err().map(|error| error.to_string())
}

/// Whether `rejection` happens exactly when `rejected`, and names `names`.
fn rejects(rejection: Option<String>, rejected: bool, names: &[&str]) -> bool {
    match rejection {
        Some(text) => rejected && names.iter().all(|name| text.contains(name)),
        None => !rejected,
    }
}

/// A consumer configuration with only its required fields set.
fn consumer() -> ConsumerConfigurationBuilder {
    let mut builder = ConsumerConfiguration::builder();
    builder
        .bootstrap_servers(vec!["kafka:9092".to_owned()])
        .group_id("configuration");
    builder
}

/// Each duration setting with a lower bound rejects exactly the values below
/// that bound. A retry base equal to its limit isolates the base rule.
///
/// Falsify: drop the rule of any row, or the variable name from its message.
#[quickcheck]
fn prop_durations_accept_only_their_range(anchor: u8, below: bool, exponent: u8) -> Result<bool> {
    let above_zero = Duration::from_nanos(1);
    let rows: [(&str, Duration, Check); 10] = [
        ("PROSODY_POLL_INTERVAL", above_zero, |value| {
            Ok(rejection(
                consumer().poll_interval(value).build()?.validate(),
            ))
        }),
        ("PROSODY_SHUTDOWN_TIMEOUT", above_zero, |value| {
            Ok(rejection(
                consumer().shutdown_timeout(value).build()?.validate(),
            ))
        }),
        ("PROSODY_SLAB_SIZE", Duration::from_secs(1), |value| {
            Ok(rejection(consumer().slab_size(value).build()?.validate()))
        }),
        ("PROSODY_MONOPOLIZATION_WINDOW", above_zero, |value| {
            let config = MonopolizationConfiguration::builder()
                .window_duration(value)
                .build();
            Ok(rejection(config?.validate()))
        }),
        ("PROSODY_SCHEDULER_MAX_WAIT", above_zero, |value| {
            Ok(rejection(
                SchedulerConfiguration::builder()
                    .max_wait(value)
                    .build()?
                    .validate(),
            ))
        }),
        ("PROSODY_DEFER_FAILURE_WINDOW", above_zero, |value| {
            Ok(rejection(
                DeferConfiguration::builder().failure_window(value).build(),
            ))
        }),
        ("PROSODY_DEFER_BASE", Duration::from_secs(1), |value| {
            Ok(rejection(
                DeferConfiguration::builder()
                    .base(value)
                    .max_delay(value)
                    .build(),
            ))
        }),
        ("PROSODY_LOADER_SEEK_TIMEOUT", above_zero, |value| {
            Ok(rejection(
                KafkaLoaderConfiguration::builder()
                    .seek_timeout(value)
                    .build(),
            ))
        }),
        ("PROSODY_SEND_TIMEOUT", above_zero, |value| {
            let config = ProducerConfiguration::builder()
                .bootstrap_servers(vec!["kafka:9092".to_owned()])
                .source_system("configuration")
                .send_timeout(value)
                .build();
            Ok(rejection(config?.validate()))
        }),
        ("PROSODY_RETRY_BASE", Duration::from_millis(1), |value| {
            let config = RetryConfiguration::builder()
                .base(value)
                .max_delay(value)
                .build();
            Ok(rejection(config?.validate()))
        }),
    ];

    for (name, min, check) in rows {
        let value = near_bound(min, Duration::from_hours(1), anchor, below, exponent);
        let received = format_duration(value).to_string();
        if !rejects(check(value)?, value < min, &[name, &received]) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Each backoff rejects a delay limit below its base delay.
///
/// Falsify: drop the `validate_backoff` call of the retry or the defer
/// configuration.
#[quickcheck]
fn prop_backoff_limit_is_at_least_its_base(base: u8, limit: (u8, bool, u8)) -> Result<bool> {
    let hour = Duration::from_hours(1);
    let base = Duration::from_secs(u64::from(base) + 1);
    let limit = near_bound(base, hour, limit.0, limit.1, limit.2);
    let retry = RetryConfiguration::builder()
        .base(base)
        .max_delay(limit)
        .build()?;
    let defer = DeferConfiguration::builder()
        .base(base)
        .max_delay(limit)
        .build();
    let rejected = limit < base;
    Ok(rejects(
        rejection(retry.validate()),
        rejected,
        &["PROSODY_RETRY_MAX_DELAY"],
    ) && rejects(rejection(defer), rejected, &["PROSODY_DEFER_MAX_DELAY"]))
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
    let names = ["PROSODY_CASSANDRA_RACK", "rack1"];
    Ok(rejects(
        rejection(config.validate()),
        rack && !datacenter,
        &names,
    ))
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
    Ok(rejects(
        rejection(config.validate()),
        empty,
        &["PROSODY_TELEMETRY_TOPIC"],
    ))
}
