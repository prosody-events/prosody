//! The loader's librdkafka configuration keeps the base settings, with the
//! consumer's cluster and idle limit, and fetches with the consumer's rack.

use crate::KafkaCluster;
use crate::consumer::ConsumerConfiguration;
use crate::consumer::startup::MaxUncommitted;
use crate::loader::kafka::{LoaderConfiguration, client_config};
use crate::mock_cluster_bootstrap;
use crate::test_util::kafka::extends_base;
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::time::Duration;

/// The loader keeps every base setting, with the consumer's idle limit. It
/// reads the cluster of the consumer: the mock cluster when the consumer is a
/// mock. It takes the consumer's rack and sends it as `client.rack` exactly
/// when the consumer has one.
///
/// Falsify: omit the consumer's servers, rack or idle limit from the loader's
/// client configuration.
#[quickcheck]
fn loader_keeps_the_base_and_sends_the_rack(
    rack: Option<String>,
    idle: Option<Duration>,
    mock: bool,
) -> Result<()> {
    let expected = rack.clone();
    let bootstrap = if mock {
        mock_cluster_bootstrap()
    } else {
        "kafka:9092".to_owned()
    };
    let kafka = if mock {
        KafkaCluster::mock()
    } else {
        KafkaCluster::new(vec![bootstrap.clone()])?
    };
    let consumer = ConsumerConfiguration::builder()
        .group_id("rack")
        .rack(rack)
        .connections_max_idle(idle)
        .build(&kafka)?;

    let loader = LoaderConfiguration::for_consumer(
        &consumer,
        MaxUncommitted::without_scheduler(&consumer),
        None,
    );
    let client = client_config(&loader, "loader");
    assert!(extends_base(&client, idle));
    assert_eq!(client.get("bootstrap.servers"), Some(bootstrap.as_str()));
    assert_eq!(client.get("client.rack"), expected.as_deref());
    Ok(())
}
