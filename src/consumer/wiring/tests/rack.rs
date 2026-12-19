//! The consumer's librdkafka configuration keeps the base settings, with its
//! idle limit, and sends the rack.

use crate::consumer::ConsumerConfiguration;
use crate::consumer::wiring::runtime::client_config;
use crate::test_util::kafka::extends_base;
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::time::Duration;

/// The main consumer keeps every base setting, with the configured idle limit.
/// It sends `client.rack` exactly when a rack is configured, and with the
/// configured value.
///
/// Falsify: start `client_config` from `ClientConfig::new`, pass no idle limit
/// to its `base_config`, or drop its `client.rack` setting.
#[quickcheck]
fn consumer_keeps_the_base_and_sends_the_rack(
    rack: Option<String>,
    idle: Option<Duration>,
) -> Result<()> {
    let expected = rack.clone();
    let config = ConsumerConfiguration::builder()
        .bootstrap_servers(vec!["kafka:9092".to_owned()])
        .group_id("rack")
        .rack(rack)
        .connections_max_idle(idle)
        .build()?;

    let client = client_config(&config)?;
    assert!(extends_base(&client, idle));
    assert_eq!(client.get("client.rack"), expected.as_deref());
    Ok(())
}
