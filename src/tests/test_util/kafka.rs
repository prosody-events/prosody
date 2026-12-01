//! Kafka fixtures and checks for unit tests.

use crate::admin::{AdminConfiguration, ProsodyAdminClient, TopicConfiguration};
use crate::kafka::base_config;
use crate::loader::LoaderConfiguration;
use crate::otel::SpanRelation;
use color_eyre::Result;
use rdkafka::ClientConfig;
use std::time::Duration;

/// The local broker that `docker-compose.yaml` starts.
pub(crate) const BOOTSTRAP: &str = "localhost:9094";

/// A Kafka loader configuration for [`BOOTSTRAP`].
///
/// A loader starts and stops without a broker. Only its loads need one.
pub(crate) fn loader_config() -> LoaderConfiguration {
    LoaderConfiguration {
        bootstrap_servers: vec![BOOTSTRAP.to_owned()],
        group_id: "prosody-test".to_owned(),
        rack: None,
        max_permits: 10,
        cache_size: 1, // Minimal size to stress test deadlock prevention and eviction
        poll_interval: Duration::from_millis(1),
        seek_timeout: Duration::from_secs(5),
        discard_threshold: 10,
        message_spans: SpanRelation::default(),
        responder: None,
    }
}

/// Whether `config` keeps every setting of [`base_config`] for its own
/// bootstrap servers.
pub(crate) fn extends_base(config: &ClientConfig) -> bool {
    let base = base_config(config.get("bootstrap.servers").unwrap_or_default());
    base.config_map()
        .into_iter()
        .all(|(key, value)| config.get(key) == Some(value))
}

/// The admin client every test shares.
pub(crate) fn admin() -> Result<&'static ProsodyAdminClient> {
    let config = AdminConfiguration::new(vec![BOOTSTRAP.to_owned()])?;
    Ok(ProsodyAdminClient::cached(&config)?)
}

/// Creates the topic `name` with `partitions` partitions.
pub(crate) async fn create_topic(name: &str, partitions: u16) -> Result<()> {
    let config = TopicConfiguration::builder()
        .name(name)
        .partition_count(partitions)
        .build()?;
    admin()?.create_topic(&config).await?;
    Ok(())
}

/// Deletes the topic `name`.
pub(crate) async fn delete_topic(name: &str) -> Result<()> {
    admin()?.delete_topic(name).await?;
    Ok(())
}

/// Runs `body` against a new topic with `partitions` partitions, and deletes
/// the topic on every path before it returns the outcome of `body`.
pub(crate) async fn with_topic(
    name: &str,
    partitions: u16,
    body: impl AsyncFn(&str) -> Result<()>,
) -> Result<()> {
    create_topic(name, partitions).await?;
    let outcome = body(name).await;
    delete_topic(name).await?;
    outcome
}
