//! Kafka fixtures and checks for unit tests.

use crate::admin::{AdminConfiguration, ProsodyAdminClient, TopicConfiguration};
use crate::consumer::{ConsumerConfiguration, ConsumerConfigurationBuilder};
use crate::kafka::base_config;
use color_eyre::Result;
use rdkafka::ClientConfig;
use std::time::Duration;

/// The local broker that `docker-compose.yaml` starts.
pub(crate) const BOOTSTRAP: &str = "localhost:9094";

/// The librdkafka setting that holds the idle limit for broker connections.
const CONNECTIONS_MAX_IDLE: &str = "connections.max.idle.ms";

/// Whether `config` keeps every setting of [`base_config`] for its own
/// bootstrap servers and `connections_max_idle`. It must also set no idle
/// limit that the base does not set.
pub(crate) fn extends_base(config: &ClientConfig, connections_max_idle: Option<Duration>) -> bool {
    let bootstrap = config.get("bootstrap.servers").unwrap_or_default();
    let base = base_config(bootstrap, connections_max_idle);
    let keeps_base = base
        .config_map()
        .into_iter()
        .all(|(key, value)| config.get(key) == Some(value));
    keeps_base && config.get(CONNECTIONS_MAX_IDLE) == base.get(CONNECTIONS_MAX_IDLE)
}

/// A consumer configuration with only its required fields set.
pub(crate) fn consumer() -> ConsumerConfigurationBuilder {
    let mut builder = ConsumerConfiguration::builder();
    builder
        .bootstrap_servers(vec!["kafka:9092".to_owned()])
        .group_id("configuration");
    builder
}

/// A duration near one bound of a duration setting: zero, `min`, or `max`. It
/// lies zero to about one second below or above that bound, so the bound
/// itself and its nearest neighbors stay reachable.
pub(crate) fn near_bound(
    min: Duration,
    max: Duration,
    anchor: u8,
    below: bool,
    exponent: u8,
) -> Duration {
    let bound = match anchor % 3 {
        0 => Duration::ZERO,
        1 => min,
        _ => max,
    };
    let offset = Duration::from_nanos((1 << (exponent % 31)) - 1);
    if below {
        bound.saturating_sub(offset)
    } else {
        bound + offset
    }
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
