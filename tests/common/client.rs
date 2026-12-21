//! A pipeline client over the shared test backends.

use super::kafka::BOOTSTRAP;
use super::{test_cassandra_config, test_peer_config};
use color_eyre::eyre::Result;
use prosody::consumer::ConsumerConfiguration;
use prosody::high_level::mode::Mode;
use prosody::high_level::{CassandraHighLevelClient, ClientHandler, ConsumerBuilders};
use prosody::producer::ProducerConfiguration;
use prosody::{EventIdentity, Topic};
use uuid::Uuid;

/// A pipeline client that subscribes to `sources` in a fresh consumer group.
/// Leave the default selection in place unless the test selects an input.
pub(crate) async fn pipeline_client<T>(
    sources: &[Topic],
    selected: Option<Topic>,
) -> Result<CassandraHighLevelClient<T>>
where
    T: ClientHandler,
    T::Payload: EventIdentity + Clone,
{
    let mut producer = ProducerConfiguration::builder();
    producer
        .bootstrap_servers(vec![BOOTSTRAP.to_owned()])
        .source_system("pipeline-test");
    let mut consumer = ConsumerConfiguration::builder();
    consumer
        .bootstrap_servers(vec![BOOTSTRAP.to_owned()])
        .group_id(Uuid::new_v4().to_string())
        .probe_port(None)
        .subscribed_topics(sources.iter().map(Topic::to_string).collect::<Vec<_>>());
    if let Some(input) = selected {
        consumer.transactional_sends_from_topics(vec![input.to_string()]);
    }
    let consumers = ConsumerBuilders {
        consumer,
        peer: test_peer_config()?,
        ..ConsumerBuilders::new()?
    };
    Ok(Box::pin(CassandraHighLevelClient::new(
        test_cassandra_config(),
        Mode::Pipeline,
        &mut producer,
        &consumers,
    ))
    .await?)
}
