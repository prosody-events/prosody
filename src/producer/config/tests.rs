//! The producer's librdkafka configuration keeps the base settings, with its
//! idle limit, and never expires a record when it has no send timeout. A
//! transactional producer always has a finite expiry.

use super::{ProducerConfiguration, client_config, transactional_config};
use crate::KafkaCluster;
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
    let kafka = KafkaCluster::new(vec!["kafka:9092".to_owned()])?;
    let config = ProducerConfiguration::builder()
        .source_system("idle")
        .connections_max_idle(idle)
        .build(&kafka)?;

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
    let kafka = KafkaCluster::new(vec!["kafka:9092".to_owned()])?;
    let config = ProducerConfiguration::builder()
        .source_system("expiry")
        .send_timeout(send_timeout)
        .build(&kafka)?;

    let client = client_config(&config)?;
    let expiry = client.get("message.timeout.ms");
    assert_eq!(expiry, send_timeout.is_none().then_some("0"));
    Ok(())
}

/// A transactional producer keeps every base setting, waits for every
/// replica, and has the given transaction timeout. It never takes the
/// unlimited expiry of a producer without a send timeout, so librdkafka
/// derives a finite expiry from the transaction timeout.
///
/// Falsify: build `transactional_config` from `client_config`, or drop its
/// `acks` or `transaction.timeout.ms` setting.
#[quickcheck]
fn transactions_expire(idle: Option<Duration>, seconds: u16) -> Result<()> {
    let kafka = KafkaCluster::new(vec!["kafka:9092".to_owned()])?;
    let config = ProducerConfiguration::builder()
        .source_system("transactions")
        .connections_max_idle(idle)
        .send_timeout(None)
        .build(&kafka)?;
    let timeout = Duration::from_secs(seconds.into());

    let client = transactional_config(&config, timeout)?;
    assert!(extends_base(&client, idle));
    assert_eq!(client.get("message.timeout.ms"), None);
    assert_eq!(client.get("acks"), Some("all"));
    let millis = timeout.as_millis().to_string();
    assert_eq!(client.get("transaction.timeout.ms"), Some(millis.as_str()));
    Ok(())
}
