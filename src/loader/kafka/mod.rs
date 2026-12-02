//! Kafka message loader for loading messages by offset.
//!
//! This module provides [`KafkaLoader`], which loads specific messages from
//! Kafka by their exact offset coordinates (topic, partition, offset). The
//! deferral and keyed state share the same loader.
//!
//! # Architecture
//!
//! - **Dedicated consumer**: Uses a separate [`BaseConsumer`] with manual
//!   partition assignment to avoid interfering with the primary consumer's
//!   group coordination
//! - **Dedicated poll thread**: One thread polls Kafka and fulfills load
//!   requests. The first load that misses the cache starts it, and
//!   [`MessageLoader::shutdown`] stops it. [`worker::poll_loop`] states why a Tokio
//!   runtime can drop while it runs.
//! - **Backpressure**: Semaphore-based permits limit concurrent decoding
//!   operations
//! - **Lazy validation**: Detects deleted offsets by comparing requested vs
//!   received offsets after polling
//! - **Seek optimization**: Balances seeking cost against sequential read
//!   bandwidth
//!
//! # Deleted Offset Handling
//!
//! Two Kafka mechanisms can make an offset unreadable:
//!
//! - **Truncation** (time-based retention, `delete_records`): a contiguous
//!   prefix of the partition is removed and the Log Start Offset (LSO)
//!   advances. Seeking to a deleted offset auto-resets to the LSO.
//! - **Compaction**: individual messages are removed by key, leaving holes
//!   anywhere in the log. The LSO does not move; seeking to a compacted offset
//!   delivers the next surviving message after the hole.
//!
//! The loader handles both cases identically:
//!
//! 1. **Assign/seek**: rdkafka automatically positions past the missing offset
//!    in both cases.
//! 2. **Lazy validation**: when a message arrives at offset M, any pending
//!    requests in `[pending_seek, M)` are classified as deleted.
//! 3. **Explicit errors**: returns [`KafkaLoaderError::OffsetDeleted`] carrying
//!    `next_offset` — the offset of the first message the broker actually
//!    delivered. For truncation this equals the LSO; for a compaction hole it
//!    is the next surviving message after the gap.
//!
//! This approach avoids upfront offset validation (which requires metadata
//! queries) and lets rdkafka handle offset recovery automatically.

use super::{MessageLoader, PermitMode};
use crate::consumer::ConsumerConfiguration;
use crate::consumer::MAX_UNCOMMITTED;
use crate::consumer::decode::{DecodedRecord, RecordMeta, decode_record};
use crate::consumer::message::ConsumerRecord;
use crate::heartbeat::{Heartbeat, HeartbeatRegistry};
use crate::kafka::{LogContext, base_config};
use crate::propagator::new_propagator;
use crate::{JsonCodec, Offset, Partition, Topic};
use ahash::HashMap;
use opentelemetry::propagation::TextMapCompositePropagator;
use parking_lot::Mutex;
use quick_cache::sync::Cache;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::BorrowedMessage;
use rdkafka::util::Timeout;
use rdkafka::{Message, TopicPartitionList};
use smallvec::SmallVec;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, oneshot};
use tracing::field::Empty;
use tracing::{Span, debug, error, instrument, warn};

use crate::Codec;
use crate::otel::SpanRelation;
use crate::related_span;
use crate::state::RESOLVE_FANOUT;
use crate::subsystem::SubsystemName;
use whoami::hostname;

#[cfg(test)]
mod tests;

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
/// `pending_seek` holds the offset we last sought to. It is `Some` while we
/// are waiting for the broker to deliver a message at or past that offset, and
/// `None` once the seek has materialised. A new seek is issued (replacing the
/// stored value) whenever `min_offset < pending_seek`, which handles the case
/// where a lower-offset request arrives after the seek was already dispatched.
struct PartitionState<P> {
    offsets: BTreeMap<Offset, Responses<P>>,
    pending_seek: Option<Offset>,
}

impl<P> Default for PartitionState<P> {
    fn default() -> Self {
        Self {
            offsets: BTreeMap::default(),
            pending_seek: None,
        }
    }
}

/// Active load requests indexed by topic-partition.
///
/// Each partition tracks its requested offsets in sorted order (via
/// [`BTreeMap`] inside [`PartitionState`]) to efficiently find the minimum
/// offset for seek optimization. `pending_seek` is managed per-partition so
/// a message on one partition does not clear the flag for another.
type ActiveRequests<P> = HashMap<(Topic, Partition), PartitionState<P>>;

/// A load request for a specific message offset.
struct Request<P> {
    topic: Topic,
    partition: Partition,
    offset: Offset,
    waiter: Waiter<P>,
}

/// One load that waits for the poll thread: its response channel and its
/// decode permit.
///
/// The permit stays with the load until the poll thread answers it, or until
/// the poll thread finds that the caller cancelled it. So the permit count
/// bounds the command queue and the loads that wait in the poll thread.
struct Waiter<P> {
    tx: oneshot::Sender<Response<P>>,
    permit: OwnedSemaphorePermit,
}

impl<P> Waiter<P> {
    /// Returns the permit to the load with the record. A cancelled load
    /// releases the permit.
    fn fulfill(self, record: DecodedRecord<P>) {
        // A cancelled load has no receiver, and its permit drops here.
        let _ = self.tx.send(Ok((record, self.permit)));
    }

    /// Fails the load and releases its permit.
    fn fail(self, error: KafkaLoaderError) {
        // A cancelled load has no receiver.
        let _ = self.tx.send(Err(error));
    }

    /// Whether the caller cancelled the load.
    fn is_cancelled(&self) -> bool {
        self.tx.is_closed()
    }
}

mod config;
mod error;
mod lifecycle;
mod request;
mod worker;

pub use config::{KafkaLoaderConfigError, KafkaLoaderConfiguration, LoaderConfiguration};
pub use error::KafkaLoaderError;
pub type KafkaLoaderConfigurationBuilder = config::KafkaLoaderConfigurationBuilder;
use lifecycle::{Lifecycle, Start};
use worker::create_load_span;

/// The most permits that one loader holds: the permits of the largest
/// `max_uncommitted`. [`KafkaLoader::new`] limits each configuration to it, so
/// the loader memory stays bounded on a path that does not validate the
/// consumer configuration.
const MAX_PERMITS: usize = MAX_UNCOMMITTED * RESOLVE_FANOUT;

/// Cache key and decoded record storage for the shared loader.
///
/// The topic, partition, and offset prevent collisions across partitions in
/// the multiplexed loader.
type LoadedCache<P> = Arc<Cache<(Topic, Partition, Offset), DecodedRecord<P>>>;

/// Kafka message loader for retrieving messages by exact offset.
///
/// Uses a dedicated Kafka consumer with manual partition assignment to load
/// specific messages without interfering with the primary consumer's group
/// coordination. A dedicated poll thread fulfills load requests and
/// semaphore-based permits provide backpressure. Messages are cached to avoid
/// redundant Kafka reads.
///
/// All clones share one poll thread. The first load that misses the cache
/// starts it. The thread stops when [`MessageLoader::shutdown`] runs through
/// any clone, or when the last clone drops. Await `shutdown` before the
/// runtime drops, so that the Kafka consumer closes cleanly.
pub struct KafkaLoader<C: Codec = JsonCodec> {
    lifecycle: Arc<Mutex<Lifecycle<C::Payload>>>,
    semaphore: Arc<Semaphore>,
    cache: LoadedCache<C::Payload>,
    message_spans: SpanRelation,
}

impl<C: Codec> Clone for KafkaLoader<C> {
    fn clone(&self) -> Self {
        Self {
            lifecycle: self.lifecycle.clone(),
            semaphore: self.semaphore.clone(),
            cache: self.cache.clone(),
            message_spans: self.message_spans,
        }
    }
}

impl<C: Codec> MessageLoader for KafkaLoader<C>
where
    C::Payload: Clone,
{
    type Error = KafkaLoaderError;
    type Payload = C::Payload;

    fn load_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> impl Future<Output = Result<ConsumerRecord<C::Payload>, Self::Error>> + Send {
        self.load_message_impl(topic, partition, offset, PermitMode::Wait)
    }

    fn try_load_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> impl Future<Output = Result<ConsumerRecord<C::Payload>, Self::Error>> + Send {
        self.load_message_impl(topic, partition, offset, PermitMode::Available)
    }

    fn shutdown(&self) -> impl Future<Output = ()> + Send {
        self.stop()
    }
}

impl<C: Codec> KafkaLoader<C> {
    /// Creates a new Kafka message loader.
    ///
    /// The first load that misses the cache creates a dedicated `BaseConsumer`
    /// and starts a poll thread that polls Kafka for requested messages. Until
    /// then, the loader holds no Kafka client and no thread. The loader uses
    /// manual partition assignment (`assign()`) and never commits offsets, so
    /// it does not participate in consumer group coordination.
    ///
    /// The consumer is configured with:
    /// - `client.id`: hostname or UUID (unique per instance)
    /// - `group.id`: `{config.group_id}.loader`
    /// - `auto.offset.reset=earliest` for recovery from deleted offsets
    /// - `enable.auto.commit=false` (manual offset management)
    /// - `enable.auto.offset.store=false` (manual seek/assign)
    ///
    /// The loader limits `max_permits` to the permits of the largest accepted
    /// `max_uncommitted`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The hostname for the client id is unavailable
    /// - librdkafka rejects the consumer configuration
    pub fn new(
        mut config: LoaderConfiguration,
        heartbeats: &HeartbeatRegistry,
    ) -> Result<Self, KafkaLoaderError>
    where
        C::Payload: Clone,
    {
        config.max_permits = config.max_permits.min(MAX_PERMITS);
        let client_id = hostname().map_err(|error| KafkaLoaderError::Hostname(Arc::new(error)))?;
        let client = client_config(&config, &client_id);
        client
            .create_native_config()
            .map_err(KafkaLoaderError::ConsumerCreation)?;

        Ok(Self {
            semaphore: Arc::new(Semaphore::new(config.max_permits)),
            cache: Arc::new(Cache::new(config.cache_size)),
            message_spans: config.message_spans,
            lifecycle: Arc::new(Mutex::new(Lifecycle::Idle(Box::new(Start::new(
                client,
                config,
                heartbeats.clone(),
            ))))),
        })
    }

    /// Builds a [`KafkaLoader`] configured from the surrounding consumer.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Self::new`].
    pub fn for_consumer(
        consumer_config: &ConsumerConfiguration,
        responder: Option<&SubsystemName>,
        heartbeats: &HeartbeatRegistry,
    ) -> Result<Self, KafkaLoaderError>
    where
        C::Payload: Clone,
    {
        Self::new(
            LoaderConfiguration::for_consumer(consumer_config, responder),
            heartbeats,
        )
    }

    /// Stops the poll thread and waits until it drops its Kafka consumer.
    /// [`MessageLoader::shutdown`] calls it. A loader that never started its
    /// thread stops at once.
    ///
    /// Pending and later loads through every clone fail with
    /// [`KafkaLoaderError::LoaderShutdown`]. A load that waits for a permit
    /// is pending. It needs no `Clone` payload, so a consumer of any codec can
    /// stop the loader that it owns.
    pub(crate) async fn stop(&self) {
        self.semaphore.close();
        let Some(ended) = self.lifecycle.lock().stop() else {
            return;
        };
        if ended.await.is_err() {
            error!(
                "The poll thread of the Kafka loader stopped because of a panic. Its pending \
                 loads failed. Report this defect."
            );
        }
    }

    /// Loads a specific message from Kafka by offset.
    ///
    /// Checks the cache first for a fast path. Cache hits return immediately,
    /// while cache misses load from Kafka and populate the cache. In both
    /// cases, creates a new span linked to the parent trace context from the
    /// original Kafka message headers, ensuring span lifecycles are independent
    /// of cache eviction.
    ///
    /// Fails with [`KafkaLoaderError::LoaderShutdown`] after a stop, with the
    /// start error if the poll thread does not start, or with a decode/Kafka
    /// error if the message can't be found or decoded.
    #[instrument(level = "debug", skip(self, mode), fields(cached = Empty), err(level = "warn"))]
    async fn load_message_impl(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
        mode: PermitMode,
    ) -> Result<ConsumerRecord<C::Payload>, KafkaLoaderError>
    where
        C::Payload: Clone,
    {
        debug!(
            topic = %topic,
            partition = partition,
            offset = offset,
            "Acquiring permit for message load"
        );

        let semaphore = self.semaphore.clone();
        let load_permit = match mode {
            PermitMode::Wait => semaphore
                .acquire_owned()
                .await
                .map_err(|_| KafkaLoaderError::LoaderShutdown)?,
            PermitMode::Available => {
                semaphore.try_acquire_owned().map_err(|error| match error {
                    TryAcquireError::Closed => KafkaLoaderError::LoaderShutdown,
                    TryAcquireError::NoPermits => KafkaLoaderError::CapacityExhausted,
                })?
            }
        };
        let instrument_span = Span::current();
        let cache_key = (topic, partition, offset);

        // Get decoded message from cache or load from Kafka, tracking cache status
        let (decoded_message, load_permit, cached) =
            if let Some(cached) = self.cache.get(&cache_key) {
                instrument_span.record("cached", true);
                debug!(
                    topic = %topic,
                    partition = partition,
                    offset = offset,
                    "Loading message from cache"
                );
                (cached, load_permit, true)
            } else {
                instrument_span.record("cached", false);
                let (decoded, load_permit) = self
                    .load_from_kafka(topic, partition, offset, load_permit)
                    .await?;
                (decoded, load_permit, false)
            };

        Ok(decoded_message.into_record(load_permit, |meta| {
            create_load_span(meta, cached, self.message_spans)
        }))
    }

    /// Loads a message from Kafka and caches the decoded result.
    ///
    /// Sends a load request with its permit to the poll thread, which handles
    /// Kafka polling and message decoding, and returns the permit with the
    /// record. Starts the thread when it does not exist yet. The decoded
    /// message is cached using `quick_cache`'s S3-FIFO eviction policy for
    /// efficient repeated access.
    #[instrument(skip(self, permit), level = "debug", err(level = "warn"))]
    async fn load_from_kafka(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
        permit: OwnedSemaphorePermit,
    ) -> Result<(DecodedRecord<C::Payload>, OwnedSemaphorePermit), KafkaLoaderError>
    where
        C::Payload: Clone,
    {
        debug!(
            topic = %topic,
            partition = partition,
            offset = offset,
            "Loading message from Kafka"
        );

        // Create response channel
        let (tx, rx) = oneshot::channel();

        self.lifecycle.lock().load::<C>(Request {
            topic,
            partition,
            offset,
            waiter: Waiter { tx, permit },
        })?;

        debug!(
            topic = %topic,
            partition = partition,
            offset = offset,
            "Load request queued, awaiting response"
        );

        let (decoded, permit) = rx.await.map_err(|_| KafkaLoaderError::LoaderShutdown)??;

        // Cache the decoded message (no permit needed, quick_cache manages capacity)
        let cache_key = (topic, partition, offset);
        self.cache.insert(cache_key, decoded.clone());

        debug!(
            topic = %topic,
            partition = partition,
            offset = offset,
            "Message cached for future loads"
        );

        Ok((decoded, permit))
    }
}

/// The loader permits for `max_uncommitted`: one resolve batch for each
/// uncommitted message.
fn loader_capacity(max_uncommitted: usize) -> usize {
    max_uncommitted.saturating_mul(RESOLVE_FANOUT)
}

/// The loader consumer's librdkafka configuration. It joins the group
/// `{group_id}.loader` but never commits, and it fetches the rack's replica
/// when [`LoaderConfiguration::rack`] is set.
///
/// Point lookups do not benefit from prefetch. The fetch sizes suit messages
/// of about 1 KiB, and librdkafka grows them for larger messages.
/// librdkafka requires `fetch.max.bytes` >= `message.max.bytes`.
fn client_config(config: &LoaderConfiguration, client_id: &str) -> ClientConfig {
    let mut client_config = base_config(config.bootstrap_servers.join(","));
    client_config
        .set("client.id", client_id)
        .set("group.id", format!("{}.loader", config.group_id))
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("queued.min.messages", "1")
        .set("queued.max.messages.kbytes", "64")
        .set("fetch.message.max.bytes", "16384")
        .set("message.max.bytes", "1048576")
        .set("fetch.max.bytes", "1048576")
        .set("fetch.wait.max.ms", "100");

    if let Some(rack) = &config.rack {
        client_config.set("client.rack", rack);
    }
    client_config
}
