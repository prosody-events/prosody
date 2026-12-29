//! A loader that reads a record through a memory tier, a durable tier, and a
//! backstop.
//!
//! A load answers from the first place that holds the record:
//!
//! 1. the memory tier, a bounded in-process cache;
//! 2. the durable tier, a cache that every process of the group shares;
//! 3. the backstop, the source of truth.
//!
//! A backstop load fills both tiers before it returns. A writer fills them
//! ahead of a load through [`MessageLoader::cache_record`].
//!
//! The tiers are caches, never sources of truth. A tier failure only costs a
//! backstop load, so it never fails a load or a write. A tier reports no error
//! and the loader's error type is the backstop's, so the type system enforces
//! this rule.
//!
//! The traits and types here are public only because the public
//! [`KafkaLoader`](super::KafkaLoader) alias names them.

use super::{MessageLoader, PermitMode, load_span};
use crate::consumer::decode::DecodedRecord;
use crate::consumer::message::ConsumerRecord;
use crate::error::ClassifyError;
use crate::otel::SpanRelation;
use crate::subsystem::SubsystemName;
use crate::{Offset, Partition, Topic};
use educe::Educe;
use quanta::Instant;
use quick_cache::sync::Cache;
use std::error::Error as StdError;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tracing::instrument;

mod metrics;

#[cfg(test)]
pub(crate) mod tests;

/// The topic, partition, and offset of one Kafka record.
pub(crate) type Coordinates = (Topic, Partition, Offset);

/// A durable cache between the memory tier and the backstop.
///
/// The tier traits exist so the property tests run this loader over an
/// in-memory tier and an oracle backstop. They stay two traits, because only
/// the backstop owns the permit and the loader's error type.
///
/// A tier logs its own failures. A failed read is a miss, and a failed write
/// leaves the record to a later backstop load.
pub trait RecordTier<P>: Clone + Send + Sync + 'static {
    /// Reads the record at `coordinates`. `None` is a miss.
    fn get(
        &self,
        coordinates: Coordinates,
    ) -> impl Future<Output = Option<DecodedRecord<P>>> + Send;

    /// Writes `record`.
    fn put(&self, record: &DecodedRecord<P>) -> impl Future<Output = ()> + Send;
}

/// The source of truth that a load reaches when no tier holds the record.
/// See [`RecordTier`] for why these traits exist.
pub trait Backstop: Clone + Send + Sync + 'static {
    /// The payload type of the records it holds.
    type Payload: Send + Sync + 'static;

    /// Error type for fetches. It is also the loader's error type, so it
    /// reports exhausted loader capacity too.
    type Error: StdError + ClassifyError + From<TryAcquireError> + Send + Sync + 'static;

    /// Fetches the record at `coordinates`.
    ///
    /// The load's permit travels with the fetch and returns with the record,
    /// so a backstop can bound its queued fetches by the permit count.
    fn fetch(
        &self,
        coordinates: Coordinates,
        permit: OwnedSemaphorePermit,
    ) -> impl Future<
        Output = Result<(DecodedRecord<Self::Payload>, OwnedSemaphorePermit), Self::Error>,
    > + Send;
}

/// A [`MessageLoader`] over a memory tier, the durable tier `T`, and the
/// backstop `B`.
///
/// All clones share the memory tier, the permits, and the tiers' resources.
/// The permits bound the loaded records that callers retain, whichever tier
/// answered.
#[derive(Educe)]
#[educe(Clone(bound = "T: Clone"))]
pub struct TieredLoader<T, B: Backstop> {
    memory: Arc<Cache<Coordinates, DecodedRecord<B::Payload>>>,
    tier: T,
    pub(crate) backstop: B,
    pub(in crate::loader) semaphore: Arc<Semaphore>,
    responder: Option<SubsystemName>,
    message_spans: SpanRelation,
}

impl<T, B> TieredLoader<T, B>
where
    T: RecordTier<B::Payload>,
    B: Backstop,
{
    /// Builds a loader whose memory tier holds `cache_size` records and whose
    /// callers retain at most `permits` records.
    ///
    /// `responder` is the subsystem this consumer answers requests for. A
    /// loaded message answers the record's request only when the record awaits
    /// it.
    pub(crate) fn from_parts(
        tier: T,
        backstop: B,
        cache_size: usize,
        permits: usize,
        responder: Option<SubsystemName>,
        message_spans: SpanRelation,
    ) -> Self {
        Self {
            memory: Arc::new(Cache::new(cache_size)),
            tier,
            backstop,
            semaphore: Arc::new(Semaphore::new(permits)),
            responder,
            message_spans,
        }
    }

    /// Loads one record from the first tier that holds it.
    #[instrument(level = "debug", skip(self, mode), err(level = "warn"))]
    async fn load(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
        mode: PermitMode,
    ) -> Result<ConsumerRecord<B::Payload>, B::Error> {
        let permit = mode.acquire(&self.semaphore).await?;

        let started = Instant::now();
        let (tier, result) = self.read((topic, partition, offset), permit).await;
        metrics::load(tier, started, &result);

        let (record, permit) = result?;
        Ok(record.into_record(permit, self.responder.as_ref(), |meta| {
            load_span(meta, tier, self.message_spans)
        }))
    }

    /// Reads the memory tier, then the durable tier, then the backstop.
    /// Returns the name of the tier that answered with its answer.
    ///
    /// State readers load records outside the `KeyManager`, so concurrent
    /// misses of one record can occur. Each reads the durable tier and the
    /// backstop, and each gets a correct record. The Kafka worker groups their
    /// fetches of one offset.
    async fn read(
        &self,
        coordinates: Coordinates,
        permit: OwnedSemaphorePermit,
    ) -> (
        &'static str,
        Result<(DecodedRecord<B::Payload>, OwnedSemaphorePermit), B::Error>,
    ) {
        if let Some(record) = self.memory.get(&coordinates) {
            return (metrics::MEMORY, Ok((record, permit)));
        }
        if let Some(record) = self.tier.get(coordinates).await {
            self.memory.insert(coordinates, record.clone());
            return (metrics::CASSANDRA, Ok((record, permit)));
        }

        let result = self.backstop.fetch(coordinates, permit).await;
        if let Ok((record, _)) = &result {
            self.memory.insert(coordinates, record.clone());
            // The load awaits this write. It costs one tier write, so that the
            // next load on any process finds the record.
            self.tier.put(record).await;
        }
        (metrics::KAFKA, result)
    }
}

impl<T, B> MessageLoader for TieredLoader<T, B>
where
    T: RecordTier<B::Payload>,
    B: Backstop,
{
    type Error = B::Error;
    type Payload = B::Payload;

    fn load_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> impl Future<Output = Result<ConsumerRecord<B::Payload>, B::Error>> + Send {
        self.load(topic, partition, offset, PermitMode::Wait)
    }

    fn try_load_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> impl Future<Output = Result<ConsumerRecord<B::Payload>, B::Error>> + Send {
        self.load(topic, partition, offset, PermitMode::Available)
    }

    async fn prefetch(&self, topic: Topic, partition: Partition, offset: Offset) {
        let coordinates = (topic, partition, offset);
        if self.memory.contains_key(&coordinates) {
            return;
        }
        let Ok(_permit) = self.semaphore.try_acquire() else {
            return;
        };
        // A speculative miss must never start a Kafka fetch.
        if let Some(record) = self.tier.get(coordinates).await {
            self.memory.insert(coordinates, record);
        }
    }

    async fn cache_record(&self, record: DecodedRecord<B::Payload>) {
        let meta = record.meta();
        self.memory
            .insert((meta.topic, meta.partition, meta.offset), record.clone());
        self.tier.put(&record).await;
    }
}
