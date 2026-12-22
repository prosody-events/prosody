//! The loader's librdkafka configuration keeps the base settings, with the
//! consumer's idle limit, reads committed records, and fetches with the
//! consumer's rack.

use crate::consumer::ConsumerConfiguration;
use crate::consumer::startup::MaxUncommitted;
use crate::loader::kafka::{LoaderConfiguration, client_config};
use crate::test_util::kafka::extends_base;
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::time::Duration;

/// The loader keeps every base setting, with the consumer's idle limit. It
/// sets `isolation.level` to `read_committed` explicitly. It takes the
/// consumer's rack and sends it as `client.rack` exactly when the consumer has
/// one.
///
/// Falsify: start the loader's `client_config` from `ClientConfig::new`, drop
/// `rack` or `connections_max_idle` in `LoaderConfiguration::for_consumer`, or
/// drop the `isolation.level` or `client.rack` setting in the loader's
/// `client_config`.
#[quickcheck]
fn loader_keeps_the_base_reads_committed_and_sends_the_rack(
    rack: Option<String>,
    idle: Option<Duration>,
) -> Result<()> {
    let expected = rack.clone();
    let consumer = ConsumerConfiguration::builder()
        .bootstrap_servers(vec!["kafka:9092".to_owned()])
        .group_id("rack")
        .rack(rack)
        .connections_max_idle(idle)
        .build()?;

    let loader = LoaderConfiguration::for_consumer(
        &consumer,
        MaxUncommitted::without_scheduler(&consumer),
        None,
    );
    let client = client_config(&loader, "loader");
    assert!(extends_base(&client, idle));
    assert_eq!(client.get("isolation.level"), Some("read_committed"));
    assert_eq!(client.get("client.rack"), expected.as_deref());
    Ok(())
}
