//! Kafka message loader for loading messages by offset.
//!
//! This module provides [`KafkaFetcher`], which loads specific messages from
//! Kafka by their exact offset coordinates (topic, partition, offset), and
//! [`KafkaLoader`], which puts the cache tiers in front of it. The deferral and
//! keyed state share the same loader.
//!
//! # Architecture
//!
//! - **Dedicated consumer**: Uses a separate [`BaseConsumer`] with manual
//!   partition assignment to avoid interfering with the primary consumer's
//!   group coordination
//! - **Background polling thread**: Single blocking thread polls Kafka and
//!   fulfills load requests
//! - **Backpressure**: each request carries a loader permit, so the permits
//!   bound the queued requests
//! - **Lazy validation**: Detects deleted offsets by comparing requested vs
//!   received offsets after polling
//! - **Seek optimization**: Balances seeking cost against sequential read
//!   bandwidth
//!
//! # Deleted Offset Handling
//!
//! Three Kafka mechanisms can make an offset unreadable:
//!
//! - **Truncation** (time-based retention, `delete_records`): a contiguous
//!   prefix of the partition is removed and the Log Start Offset (LSO)
//!   advances. Seeking to a deleted offset auto-resets to the LSO.
//! - **Compaction**: individual messages are removed by key, leaving holes
//!   anywhere in the log. The LSO does not move; seeking to a compacted offset
//!   delivers the next surviving message after the hole.
//! - **Transaction gap**: the loader reads committed records only, so it never
//!   delivers an aborted record or a transaction marker. Seeking to one
//!   delivers the next committed message. A load behind an open transaction
//!   waits until the transaction ends.
//!
//! The loader handles all three cases identically:
//!
//! 1. **Assign/seek**: rdkafka automatically positions past the missing offset
//!    in each case.
//! 2. **Lazy validation**: when a message arrives at offset M, any pending
//!    requests in `[pending_seek, M)` are classified as deleted.
//! 3. **Explicit errors**: returns [`KafkaLoaderError::OffsetDeleted`] carrying
//!    `next_offset` — the offset of the first message the broker actually
//!    delivered. For truncation this equals the LSO. For a compaction hole or
//!    a transaction gap, it is the next readable message after the gap.
//!
//! This approach avoids upfront offset validation (which requires metadata
//! queries) and lets rdkafka handle offset recovery automatically.

use super::cassandra::CassandraTier;
use super::tiered::{Backstop, Coordinates, RecordTier, TieredLoader};
use crate::cassandra::{CassandraStore, Ttl};
use crate::consumer::decode::{DecodedRecord, decode_record};
use crate::consumer::startup::MaxUncommitted;
use crate::consumer::{ConsumerConfiguration, MAX_UNCOMMITTED};
use crate::heartbeat::HeartbeatRegistry;
use crate::kafka::{LogContext, base_config};
use crate::propagator::new_propagator;
use crate::subsystem::SubsystemName;
use crate::{JsonCodec, Offset, Partition, Topic};
use ahash::HashMap;
use educe::Educe;
use opentelemetry::propagation::TextMapCompositePropagator;
use parking_lot::Mutex;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::BorrowedMessage;
use rdkafka::util::Timeout;
use rdkafka::{Message, TopicPartitionList};
use smallvec::SmallVec;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, oneshot};
use tracing::{debug, error, instrument, warn};

use crate::Codec;
use crate::state::RESOLVE_FANOUT;
use whoami::hostname;

#[cfg(test)]
mod tests;

/// The most permits that one loader holds, whatever its configuration: the
/// permits of the largest `max_uncommitted`.
const MAX_PERMITS: usize = MAX_UNCOMMITTED * RESOLVE_FANOUT;

/// The loads that wait for one offset. The poll thread decodes the message
/// once and answers each load with a clone.
type Responses<P> = SmallVec<[Waiter<P>; 1]>;

/// The answer to one load: the record with the permit that the load sent.
type Response<P> = Result<(DecodedRecord<P>, OwnedSemaphorePermit), KafkaLoaderError>;

/// Per-partition state for the loader poll loop.
///
/// Groups the pending offset map with the `pending_seek` target so both are
/// scoped to the same partition and dropped together when the partition is
/// removed from `active`.
///
/// `pending_seek` holds the offset of the last seek or of the assignment,
/// which positions the consumer as a seek does. It is `Some` while the loader
/// waits for the broker to deliver a message at or past that offset, and
/// `None` after that message arrives. A request below `pending_seek` causes a
/// new seek, which replaces the stored value.
struct PartitionState<P> {
    offsets: BTreeMap<Offset, Responses<P>>,
    pending_seek: Option<Offset>,
}

/// Active load requests indexed by topic-partition.
///
/// Each partition tracks its requested offsets in sorted order (via
/// [`BTreeMap`] inside [`PartitionState`]) to efficiently find the minimum
/// offset for seek optimization. `pending_seek` is managed per-partition so
/// a message on one partition does not clear the flag for another.
type ActiveRequests<P> = HashMap<(Topic, Partition), PartitionState<P>>;

/// One load that waits for the poll thread. It holds its decode permit until
/// the poll thread answers it or drops it, so the permit count bounds the
/// request queue and the loads that wait in the poll thread.
struct Waiter<P> {
    tx: oneshot::Sender<Response<P>>,
    permit: OwnedSemaphorePermit,
}

impl<P> Waiter<P> {
    /// Fails the load and releases its permit.
    fn fail(self, error: KafkaLoaderError) {
        let _ = self.tx.send(Err(error));
    }

    /// Whether the caller cancelled the load.
    fn is_cancelled(&self) -> bool {
        self.tx.is_closed()
    }
}

mod config;
mod error;
mod request;
mod worker;

pub use config::{KafkaLoaderConfigError, KafkaLoaderConfiguration, LoaderConfiguration};
pub use error::KafkaLoaderError;
pub type KafkaLoaderConfigurationBuilder = config::KafkaLoaderConfigurationBuilder;
use worker::Lifecycle;

/// The production [`MessageLoader`](super::MessageLoader): a memory tier, the
/// Cassandra tier, and Kafka as the backstop.
///
/// All clones share one poll thread. The first load that reaches Kafka starts
/// it, and the thread ends after the last clone drops.
pub type KafkaLoader<C = JsonCodec> = TieredLoader<CassandraTier<C>, KafkaFetcher<C>>;

/// Loads records from Kafka by exact offset.
///
/// Uses a dedicated Kafka consumer with manual partition assignment to load
/// specific messages without interfering with the primary consumer's group
/// coordination. A background polling thread fulfills load requests.
#[derive(Educe)]
#[educe(Clone(bound()))]
pub struct KafkaFetcher<C: Codec> {
    lifecycle: Arc<Mutex<Lifecycle<C>>>,
}

impl<C: Codec> KafkaLoader<C> {
    /// Creates the production message loader. Its Cassandra tier uses
    /// `store`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The hostname for the client id is unavailable
    /// - librdkafka rejects the consumer configuration
    /// - The Cassandra TTL is outside the range that [`Ttl`] accepts
    /// - The Cassandra tier does not prepare its statements
    pub async fn new(
        config: LoaderConfiguration,
        store: CassandraStore,
        heartbeats: &HeartbeatRegistry,
    ) -> Result<Self, KafkaLoaderError> {
        let tier = CassandraTier::new(store, Ttl::try_from(config.cassandra_ttl)?).await?;
        Self::with_tier(config, tier, heartbeats)
    }

    /// Builds a [`KafkaLoader`] configured from the surrounding consumer. An
    /// unset `max_uncommitted` takes 64.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Self::new`].
    pub async fn for_consumer(
        consumer_config: &ConsumerConfiguration,
        responder: Option<&SubsystemName>,
        store: CassandraStore,
        heartbeats: &HeartbeatRegistry,
    ) -> Result<Self, KafkaLoaderError> {
        Self::new(
            LoaderConfiguration::for_consumer(
                consumer_config,
                MaxUncommitted::without_scheduler(consumer_config),
                responder,
            ),
            store,
            heartbeats,
        )
        .await
    }
}

impl<T, C> TieredLoader<T, KafkaFetcher<C>>
where
    T: RecordTier<C::Payload>,
    C: Codec,
{
    /// Creates a message loader that reads `tier` before Kafka.
    ///
    /// The loader creates its dedicated `BaseConsumer` at the first load that
    /// reaches Kafka. It uses manual partition assignment (`assign()`) and
    /// never commits offsets, so it does not participate in consumer group
    /// coordination.
    ///
    /// The consumer is configured with:
    /// - `client.id`: hostname or UUID (unique per instance)
    /// - `group.id`: `{config.group_id}.loader`
    /// - `auto.offset.reset=earliest` for recovery from deleted offsets
    /// - `enable.auto.commit=false` (manual offset management)
    /// - `enable.auto.offset.store=false` (manual seek/assign)
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The hostname for the client id is unavailable
    /// - librdkafka rejects the consumer configuration
    pub(crate) fn with_tier(
        mut config: LoaderConfiguration,
        tier: T,
        heartbeats: &HeartbeatRegistry,
    ) -> Result<Self, KafkaLoaderError> {
        config.max_permits = config.max_permits.min(MAX_PERMITS);
        Ok(TieredLoader::from_parts(
            tier,
            KafkaFetcher::new(config.clone(), heartbeats)?,
            config.cache_size,
            config.max_permits,
            config.responder,
            config.message_spans,
        ))
    }
}

impl<C: Codec> KafkaFetcher<C> {
    /// Validates the consumer configuration. The poll thread starts at the
    /// first fetch.
    ///
    /// `config.max_permits` must be the loader's permit count, because each
    /// queued fetch holds a permit and the queue has one slot for each.
    fn new(
        config: LoaderConfiguration,
        heartbeats: &HeartbeatRegistry,
    ) -> Result<Self, KafkaLoaderError> {
        let client_id = hostname().map_err(|error| KafkaLoaderError::Hostname(Arc::new(error)))?;
        let client = client_config(&config, &client_id);
        client
            .create_native_config()
            .map_err(KafkaLoaderError::ConsumerCreation)?;

        Ok(Self {
            lifecycle: Arc::new(Mutex::new(Lifecycle {
                client,
                config,
                heartbeats: heartbeats.clone(),
                requests: None,
            })),
        })
    }
}

impl<C: Codec> Backstop for KafkaFetcher<C> {
    type Error = KafkaLoaderError;
    type Payload = C::Payload;

    /// Sends a load request with its permit to the poll thread, which polls
    /// Kafka, decodes the message, and returns it with the permit.
    #[instrument(skip(self, permit), level = "debug", err(level = "warn"))]
    async fn fetch(
        &self,
        (topic, partition, offset): Coordinates,
        permit: OwnedSemaphorePermit,
    ) -> Result<(DecodedRecord<C::Payload>, OwnedSemaphorePermit), KafkaLoaderError> {
        let (tx, rx) = oneshot::channel();
        self.lifecycle.lock().load(Request {
            topic,
            partition,
            offset,
            waiter: Waiter { tx, permit },
        })?;

        rx.await.map_err(|_| KafkaLoaderError::Closed)?
    }
}

/// A load request for a specific message offset.
struct Request<P> {
    topic: Topic,
    partition: Partition,
    offset: Offset,
    waiter: Waiter<P>,
}

/// The loader permits for `max_uncommitted`: one resolve batch per message.
fn loader_capacity(max_uncommitted: usize) -> usize {
    max_uncommitted.saturating_mul(RESOLVE_FANOUT)
}

/// The loader consumer's librdkafka configuration. It joins the group
/// `{group_id}.loader` but never commits, and it fetches the rack's replica
/// when [`LoaderConfiguration::rack`] is set. Like the primary consumer, it
/// reads ordinary records and committed transactional records only.
///
/// Point lookups do not benefit from prefetch, so the queue holds one message.
/// A full queue postpones the next fetch by `fetch.queue.backoff.ms`, and the
/// default of 1 s stalls every partition behind that queue, so the backoff is
/// 1 ms. One fetch covers about 128 messages of 1 KiB, which is more than the
/// default discard threshold, and librdkafka grows it for larger messages.
/// librdkafka requires `fetch.max.bytes` >= `message.max.bytes`.
fn client_config(config: &LoaderConfiguration, client_id: &str) -> ClientConfig {
    let mut client_config = base_config(
        config.bootstrap_servers.join(","),
        config.connections_max_idle,
    );
    client_config
        .set("client.id", client_id)
        .set("group.id", format!("{}.loader", config.group_id))
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("queued.min.messages", "1")
        .set("queued.max.messages.kbytes", "64")
        .set("fetch.queue.backoff.ms", "1")
        .set("fetch.message.max.bytes", "131072")
        .set("message.max.bytes", "1048576")
        .set("fetch.max.bytes", "1048576")
        .set("fetch.wait.max.ms", "100");

    if let Some(rack) = &config.rack {
        client_config.set("client.rack", rack);
    }
    client_config
}
