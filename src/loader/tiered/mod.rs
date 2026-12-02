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
//! backstop load, so it never fails a load or a write. The loader's error type
//! is the backstop's, so the type system enforces this rule.
//!
//! The traits and types here are public only because the public
//! [`KafkaLoader`](super::KafkaLoader) alias names them.

use super::{MessageLoader, PermitMode, load_span};
use crate::consumer::decode::DecodedRecord;
use crate::consumer::message::ConsumerRecord;
use crate::error::{ClassifyError, ErrorCategory, log_at};
use crate::otel::SpanRelation;
use crate::subsystem::SubsystemName;
use crate::{Offset, Partition, Topic};
use quanta::Instant;
use quick_cache::sync::Cache;
use std::error::Error as StdError;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tracing::field::Empty;
use tracing::{Level, Span, instrument};

mod metrics;

#[cfg(test)]
pub(crate) mod tests;

/// The topic, partition, and offset of one Kafka record.
pub(crate) type Coordinates = (Topic, Partition, Offset);

/// A durable cache between the memory tier and the backstop.
pub trait RecordTier<P>: Clone + Send + Sync + 'static {
    /// The tier's name in spans, logs, and metrics.
    const NAME: &'static str;

    /// Error type for tier operations.
    type Error: StdError + ClassifyError + Send + Sync + 'static;

    /// Reads the record at `coordinates`. `Ok(None)` is a miss.
    fn get(
        &self,
        coordinates: Coordinates,
    ) -> impl Future<Output = Result<Option<DecodedRecord<P>>, Self::Error>> + Send;

    /// Writes `record`, or skips a record that the tier does not hold.
    fn put(
        &self,
        record: &DecodedRecord<P>,
    ) -> impl Future<Output = Result<TierWrite, Self::Error>> + Send;
}

/// The source of truth that a load reaches when no tier holds the record.
pub trait Backstop: Clone + Send + Sync + 'static {
    /// The backstop's name in spans and metrics.
    const NAME: &'static str;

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

/// What a durable tier did with a written record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TierWrite {
    /// The tier holds the record.
    Stored,
    /// The record exceeds the tier's size limit, so the tier skipped it.
    Oversize,
}

/// A [`MessageLoader`] over a memory tier, the durable tier `T`, and the
/// backstop `B`.
///
/// All clones share the memory tier, the permits, and the tiers' resources.
/// The permits bound the loaded records that callers retain, whichever tier
/// answered.
pub struct TieredLoader<T, B: Backstop> {
    memory: Arc<Cache<Coordinates, DecodedRecord<B::Payload>>>,
    tier: T,
    pub(in crate::loader) backstop: B,
    pub(in crate::loader) semaphore: Arc<Semaphore>,
    responder: Option<SubsystemName>,
    message_spans: SpanRelation,
}

impl<T: Clone, B: Backstop> Clone for TieredLoader<T, B> {
    fn clone(&self) -> Self {
        Self {
            memory: Arc::clone(&self.memory),
            tier: self.tier.clone(),
            backstop: self.backstop.clone(),
            semaphore: Arc::clone(&self.semaphore),
            responder: self.responder.clone(),
            message_spans: self.message_spans,
        }
    }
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
    #[instrument(level = "debug", skip(self, mode), fields(tier = Empty), err(level = "warn"))]
    async fn load(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
        mode: PermitMode,
    ) -> Result<ConsumerRecord<B::Payload>, B::Error> {
        let permit = match mode {
            // The semaphore never closes.
            PermitMode::Wait => Arc::clone(&self.semaphore)
                .acquire_owned()
                .await
                .map_err(|_| TryAcquireError::Closed)?,
            PermitMode::Available => Arc::clone(&self.semaphore).try_acquire_owned()?,
        };

        let started = Instant::now();
        let (tier, result) = self.read((topic, partition, offset), permit).await;
        metrics::load(tier, started, &result);
        Span::current().record("tier", tier);

        let (record, permit) = result?;
        Ok(record.into_record(permit, self.responder.as_ref(), |meta| {
            load_span(meta, tier, self.message_spans)
        }))
    }

    /// Reads the memory tier, then the durable tier, then the backstop.
    /// Returns the name of the tier that answered with its answer.
    async fn read(
        &self,
        coordinates: Coordinates,
        permit: OwnedSemaphorePermit,
    ) -> (
        &'static str,
        Result<(DecodedRecord<B::Payload>, OwnedSemaphorePermit), B::Error>,
    ) {
        // Concurrent loads of the same coordinates wait on this guard, so only
        // one of them reads the durable tier and the backstop. A placeholder
        // never evicts. A guard dropped without a value wakes the next load.
        let guard = match self.memory.get_value_or_guard_async(&coordinates).await {
            Ok(record) => return (metrics::MEMORY, Ok((record, permit))),
            Err(guard) => guard,
        };

        if let Some(record) = self.read_tier(coordinates).await {
            drop(guard.insert(record.clone()));
            return (T::NAME, Ok((record, permit)));
        }

        let result = self.backstop.fetch(coordinates, permit).await;
        if let Ok((record, _)) = &result {
            drop(guard.insert(record.clone()));
            // The load awaits this write. It costs one tier write, so that the
            // next load on any process finds the record.
            self.write_tier(record).await;
        }
        (B::NAME, result)
    }

    /// Reads the durable tier. A failure is a miss.
    async fn read_tier(
        &self,
        (topic, partition, offset): Coordinates,
    ) -> Option<DecodedRecord<B::Payload>> {
        match self.tier.get((topic, partition, offset)).await {
            Ok(Some(record)) => {
                metrics::read(T::NAME, metrics::HIT);
                Some(record)
            }
            Ok(None) => {
                metrics::read(T::NAME, metrics::MISS);
                None
            }
            Err(error) => {
                metrics::read(T::NAME, metrics::FAILED);
                log_at!(
                    level(&error),
                    topic = %topic,
                    partition = partition,
                    offset = offset,
                    tier = T::NAME,
                    "Prosody cannot read a cached message: {error:#}. Prosody loads the message \
                     from {} instead.",
                    B::NAME
                );
                None
            }
        }
    }

    /// Writes `record` to the durable tier. A failed write only logs, because a
    /// later load reads the backstop.
    async fn write_tier(&self, record: &DecodedRecord<B::Payload>) {
        let outcome = match self.tier.put(record).await {
            Ok(TierWrite::Stored) => metrics::STORED,
            Ok(TierWrite::Oversize) => metrics::OVERSIZE,
            Err(error) => {
                let meta = record.meta();
                log_at!(
                    level(&error),
                    topic = %meta.topic,
                    partition = meta.partition,
                    offset = meta.offset,
                    tier = T::NAME,
                    "Prosody cannot cache a message: {error:#}. A later load of the message \
                     reads {} instead.",
                    B::NAME
                );
                metrics::FAILED
            }
        };
        metrics::write(T::NAME, outcome);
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

    async fn cache_record(&self, record: &ConsumerRecord<B::Payload>) {
        let record = DecodedRecord::from(record);
        let meta = record.meta();
        self.memory
            .insert((meta.topic, meta.partition, meta.offset), record.clone());
        self.write_tier(&record).await;
    }
}

/// The level of a tier failure log. A terminal failure happens at shutdown,
/// where it is routine.
fn level(error: &impl ClassifyError) -> Level {
    match error.classify_error() {
        ErrorCategory::Terminal => Level::DEBUG,
        ErrorCategory::Transient | ErrorCategory::Permanent => Level::WARN,
    }
}
