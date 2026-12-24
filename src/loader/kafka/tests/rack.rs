//! The loader reads uncommitted records from the consumer's cluster.

use crate::KafkaCluster;
use crate::consumer::ConsumerConfiguration;
use crate::consumer::startup::MaxUncommitted;
use crate::loader::kafka::{LoaderConfiguration, client_config};
use crate::mock_cluster_bootstrap;
use crate::test_util::kafka::extends_base;
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::time::Duration;

/// Both real and mock clients keep the consumer's cluster, idle limit and rack.
/// Omit one setting from the loader to check that the property detects it.
#[quickcheck]
fn loader_keeps_the_base_reads_uncommitted_and_sends_the_rack(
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
    assert_eq!(client.get("isolation.level"), Some("read_uncommitted"));
    assert_eq!(client.get("client.rack"), expected.as_deref());
    Ok(())
}
