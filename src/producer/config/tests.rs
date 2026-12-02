//! The producer's librdkafka configuration keeps the base settings, with its
//! idle limit.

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
