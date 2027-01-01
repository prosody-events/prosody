//! A pipeline client over the shared test backends.

use super::kafka::BOOTSTRAP;
use super::{test_cassandra_config, test_peer_config};
use color_eyre::eyre::Result;
use prosody::consumer::ConsumerConfiguration;
use prosody::high_level::mode::Mode;
use prosody::high_level::{CassandraHighLevelClient, ClientHandler, ConsumerBuilders};
use prosody::producer::ProducerConfiguration;
use prosody::subsystem::SubsystemName;
use prosody::{EventIdentity, KafkaCluster, Topic};

/// A pipeline client that subscribes to `sources` in `group`.
/// Leave the default selection in place unless the test selects an input.
pub(crate) async fn pipeline_client<T>(
    sources: &[Topic],
    selected: Option<Topic>,
    group: &str,
) -> Result<CassandraHighLevelClient<T>>
where
    T: ClientHandler,
    T::Payload: EventIdentity + Clone,
{
    pipeline_client_for(sources, selected, group, None).await
}

/// A pipeline client with an optional subsystem for peer requests.
pub(crate) async fn pipeline_client_for<T>(
    sources: &[Topic],
    selected: Option<Topic>,
    group: &str,
    subsystem: Option<SubsystemName>,
) -> Result<CassandraHighLevelClient<T>>
where
    T: ClientHandler,
    T::Payload: EventIdentity + Clone,
{
    let kafka = KafkaCluster::new(vec![BOOTSTRAP.to_owned()])?;
    let mut producer = ProducerConfiguration::builder();
    producer.source_system("pipeline-test");
    let mut consumer = ConsumerConfiguration::builder();
    consumer
        .group_id(group)
        .probe_port(None)
        .subscribed_topics(sources.iter().map(Topic::to_string).collect::<Vec<_>>());
    if let Some(input) = selected {
        consumer.transactional_sends_from_topics(vec![input.to_string()]);
    }
    let mut consumers = ConsumerBuilders {
        consumer,
        peer: test_peer_config()?,
        ..ConsumerBuilders::new()?
    };
    if subsystem.is_some() {
        consumers.keyed_state.subsystem = subsystem;
    }
    Ok(Box::pin(CassandraHighLevelClient::new(
        test_cassandra_config(),
        &kafka,
        Mode::Pipeline,
        &mut producer,
        &consumers,
    ))
    .await?)
}
