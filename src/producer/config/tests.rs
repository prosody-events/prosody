//! The producer's librdkafka configuration keeps the base settings, with its
//! idle limit, and never expires a record when it has no send timeout.

use super::{ProducerConfiguration, client_config};
use crate::test_util::kafka::extends_base;
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::time::Duration;

/// The producer keeps every base setting, with the configured idle limit.
///
/// Falsify: start `client_config` from `ClientConfig::new`, or pass no idle
/// limit to its `base_config`.
#[quickcheck]
fn producer_keeps_the_base(idle: Option<Duration>) -> Result<()> {
    let config = ProducerConfiguration::builder()
        .bootstrap_servers(vec!["kafka:9092".to_owned()])
        .source_system("idle")
        .connections_max_idle(idle)
        .build()?;

    let client = client_config(&config)?;
    assert!(extends_base(&client, idle));
    Ok(())
}

/// A producer with no send timeout never expires a queued record. A producer
/// with a send timeout keeps the librdkafka default.
///
/// Falsify: remove the `message.timeout.ms` setting from `client_config`, or
/// set it for every send timeout.
#[quickcheck]
fn no_send_timeout_never_expires(send_timeout: Option<Duration>) -> Result<()> {
    let config = ProducerConfiguration::builder()
        .bootstrap_servers(vec!["kafka:9092".to_owned()])
        .source_system("expiry")
        .send_timeout(send_timeout)
        .build()?;

    let client = client_config(&config)?;
    let expiry = client.get("message.timeout.ms");
    assert_eq!(expiry, send_timeout.is_none().then_some("0"));
    Ok(())
}
