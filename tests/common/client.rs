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
pub(crate) async fn pipeline_client<T>(sources: &[Topic]) -> Result<CassandraHighLevelClient<T>>
where
    T: ClientHandler,
    T::Payload: EventIdentity + Clone,
{
    pipeline_with_transactions::<T>(sources, &[]).await
}

/// Select the input topics that require transactional context sends.
pub(crate) async fn pipeline_with_transactions<T>(
    sources: &[Topic],
    selected: &[Topic],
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
        .transactional_sends_from_topics(selected.iter().map(Topic::to_string).collect())
        .subscribed_topics(sources.iter().map(Topic::to_string).collect::<Vec<_>>());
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
