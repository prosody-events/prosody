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
use ahash::RandomState;
use educe::Educe;
use quanta::Instant;
use quick_cache::sync::Cache;
use scc::hash_map::Entry;
use std::error::Error as StdError;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, watch};
use tracing::field::Empty;
use tracing::{Level, Span, instrument};

mod metrics;

#[cfg(test)]
pub(crate) mod tests;

/// The topic, partition, and offset of one Kafka record.
pub(crate) type Coordinates = (Topic, Partition, Offset);

/// The name of the tier that answered a load, with its answer.
type Answer<B> = (
    &'static str,
    Result<
        (
            DecodedRecord<<B as Backstop>::Payload>,
            OwnedSemaphorePermit,
        ),
        <B as Backstop>::Error,
    >,
);

/// The answer of one flight, as each of its loads receives it.
type Shared<B> = (
    &'static str,
    Result<DecodedRecord<<B as Backstop>::Payload>, <B as Backstop>::Error>,
);

/// The flights in progress, by coordinates. A flight is the set of
/// concurrent loads of one record that read past the memory tier.
type Flights<B> = scc::HashMap<Coordinates, watch::Receiver<Option<Shared<B>>>, RandomState>;

/// A durable cache between the memory tier and the backstop.
///
/// The tier traits exist so the property tests run this loader over an
/// in-memory tier and an oracle backstop. They stay two traits, because only
/// the backstop owns the permit and the loader's error type.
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

    /// Writes `record`. Returns `false` when the tier skips a record that it
    /// does not store, such as one too large for it.
    fn put(
        &self,
        record: &DecodedRecord<P>,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;
}

/// The source of truth that a load reaches when no tier holds the record.
/// See [`RecordTier`] for why these traits exist.
pub trait Backstop: Clone + Send + Sync + 'static {
    /// The backstop's name in spans and metrics.
    const NAME: &'static str;

    /// The payload type of the records it holds.
    type Payload: Send + Sync + 'static;

    /// Error type for fetches. It is also the loader's error type, so it
    /// reports exhausted loader capacity too. Each load of a flight receives a
    /// clone of its error.
    type Error: StdError + ClassifyError + From<TryAcquireError> + Clone + Send + Sync + 'static;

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
/// All clones share the memory tier, the flights, the permits, and the tiers'
/// resources. The permits bound the loaded records that callers retain,
/// whichever tier answered.
#[derive(Educe)]
#[educe(Clone(bound = "T: Clone"))]
pub struct TieredLoader<T, B: Backstop> {
    memory: Arc<Cache<Coordinates, DecodedRecord<B::Payload>>>,
    flights: Arc<Flights<B>>,
    tier: T,
    pub(in crate::loader) backstop: B,
    pub(in crate::loader) semaphore: Arc<Semaphore>,
    responder: Option<SubsystemName>,
    message_spans: SpanRelation,
}

/// Removes a flight from [`Flights`] when its leader returns or drops. So
/// each flight leaves the map, and the permits bound the map, because the
/// leader of each flight holds a permit.
struct Landing<'a, B: Backstop>(&'a Flights<B>, Coordinates);

impl<B: Backstop> Drop for Landing<'_, B> {
    fn drop(&mut self) {
        self.0.remove_sync(&self.1);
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
            flights: Arc::default(),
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
        let permit = mode.acquire(&self.semaphore).await?;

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
    async fn read(&self, coordinates: Coordinates, permit: OwnedSemaphorePermit) -> Answer<B> {
        loop {
            if let Some(record) = self.memory.get(&coordinates) {
                return (metrics::MEMORY, Ok((record, permit)));
            }

            // Concurrent loads of one record share one flight. Its leader reads
            // the durable tier and the backstop once, and every load receives
            // its answer. A cache placeholder shares only a value: after a
            // failure it gives the read to one waiter at a time.
            let mut flight = match self.flights.entry_async(coordinates).await {
                Entry::Occupied(entry) => entry.get().clone(),
                Entry::Vacant(entry) => {
                    let (sender, receiver) = watch::channel(None);
                    drop(entry.insert_entry(receiver));
                    let _landing = Landing::<B>(&self.flights, coordinates);
                    return self.lead(coordinates, permit, &sender).await;
                }
            };

            // An error means that the leader dropped without an answer, so
            // this load tries again.
            if let Ok(answer) = flight.wait_for(Option::is_some).await
                && let Some((tier, result)) = &*answer
            {
                return (*tier, result.clone().map(|record| (record, permit)));
            }
        }
    }

    /// Answers the loads of one flight: from the memory tier, which an earlier
    /// flight can fill, or from the durable tier, or from the backstop.
    async fn lead(
        &self,
        coordinates: Coordinates,
        permit: OwnedSemaphorePermit,
        flight: &watch::Sender<Option<Shared<B>>>,
    ) -> Answer<B> {
        if let Some(record) = self.memory.get(&coordinates) {
            return (metrics::MEMORY, Ok((record, permit)));
        }
        if let Some(record) = self.read_tier(coordinates).await {
            return self.land(coordinates, flight, (T::NAME, Ok((record, permit))));
        }

        let answer = self.land(
            coordinates,
            flight,
            (B::NAME, self.backstop.fetch(coordinates, permit).await),
        );
        if let (_, Ok((record, _))) = &answer {
            // The load awaits this write. It costs one tier write, so that the
            // next load on any process finds the record.
            self.write_tier(record).await;
        }
        answer
    }

    /// Puts a found record in the memory tier and sends a copy of `answer` to
    /// the loads that wait on `flight`.
    fn land(
        &self,
        coordinates: Coordinates,
        flight: &watch::Sender<Option<Shared<B>>>,
        answer: Answer<B>,
    ) -> Answer<B> {
        let (tier, result) = &answer;
        let shared = match result {
            Ok((record, _)) => {
                self.memory.insert(coordinates, record.clone());
                Ok(record.clone())
            }
            Err(error) => Err(error.clone()),
        };
        flight.send_replace(Some((*tier, shared)));
        answer
    }

    /// Reads the durable tier. A failure is a miss.
    async fn read_tier(
        &self,
        (topic, partition, offset): Coordinates,
    ) -> Option<DecodedRecord<B::Payload>> {
        self.tier
            .get((topic, partition, offset))
            .await
            .unwrap_or_else(|error| {
                metrics::operation("read", "failed");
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
            })
    }

    /// Writes `record` to the durable tier. A failed write only logs, because a
    /// later load reads the backstop.
    async fn write_tier(&self, record: &DecodedRecord<B::Payload>) {
        let outcome = match self.tier.put(record).await {
            Ok(true) => "stored",
            Ok(false) => "skipped",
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
                "failed"
            }
        };
        metrics::operation("write", outcome);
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

    async fn cache_record(&self, record: DecodedRecord<B::Payload>) {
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
