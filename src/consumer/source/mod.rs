//! Reads the records of each assigned partition from its own librdkafka queue.
//!
//! The rebalance context splits the queue of each partition before librdkafka
//! starts to fetch it. So every record of the partition goes to that queue,
//! and only the partition task reads it. [`Reader::read`] turns the queue into
//! the record stream of the partition task.
//!
//! Prosody never pauses a partition. A partition without an in-flight permit
//! stops reading, and its fetched records stay in librdkafka. librdkafka stops
//! fetching a partition when its queue holds the
//! [`partition_prefetch`](crate::consumer::ConsumerConfiguration::partition_prefetch).
//! A pause would discard those records and fetch them again.

use rdkafka::bindings::rd_kafka_position;
use rdkafka::error::{IsError, KafkaError, KafkaResult};
use rdkafka::{Message, TopicPartitionList};
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use async_stream::stream;
use educe::Educe;
use futures::{Stream, StreamExt, pin_mut};
use rdkafka::consumer::base_consumer::PartitionQueue;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

use crate::consumer::decode::decode_record;
use crate::consumer::message::ConsumerRecord;
use crate::consumer::partition::offsets::OffsetTracker;
use crate::kafka::log_error;
use crate::otel::SpanRelation;
use crate::propagator::new_propagator;
use crate::subsystem::SubsystemName;
use crate::{Codec, Offset, Partition, Topic};

#[cfg(test)]
mod tests;

/// A split queue and the single partition whose position it reports.
pub(super) struct Input<C: ConsumerContext> {
    queue: PartitionQueue<C>,
    consumer: Arc<BaseConsumer<C>>,
    position: TopicPartitionList,
}

impl<C: ConsumerContext> Input<C> {
    pub(super) fn split(
        consumer: &Arc<BaseConsumer<C>>,
        topic: Topic,
        partition: Partition,
    ) -> Option<Self> {
        let queue = consumer.split_partition_queue(&topic, partition)?;
        let mut position = TopicPartitionList::with_capacity(1);
        position.add_partition(&topic, partition);
        Some(Self {
            queue,
            consumer: Arc::clone(consumer),
            position,
        })
    }
}

/// rust-rdkafka drops the EOF offset. Its position method copies the full
/// assignment. Read only this partition before the next poll can advance it.
#[allow(unsafe_code)]
fn position<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    list: &mut TopicPartitionList,
) -> KafkaResult<Offset> {
    assert_eq!(list.count(), 1, "a split queue owns one partition");
    // SAFETY: Both owners live through this synchronous call. The list has
    // one initialized element and no other reader or writer. librdkafka
    // updates that element in place. The list owns its leader epoch data.
    let entry = unsafe {
        let error = rd_kafka_position(consumer.client().native_ptr(), list.ptr());
        if error.is_error() {
            return Err(KafkaError::MetadataFetch(error.into()));
        }
        &*(*list.ptr()).elems
    };
    if entry.err.is_error() {
        return Err(KafkaError::MetadataFetch(entry.err.into()));
    }
    Ok(entry.offset)
}

/// Reads partition queues into record streams. Every partition of a consumer
/// reads through a clone of one reader.
///
/// # Invariant
///
/// A record is decoded only while it holds one of `permits`. The record keeps
/// the permit until it completes. So the consumer holds at most
/// `max_uncommitted` decoded records, across all partitions.
#[derive(Educe)]
#[educe(Clone)]
pub(crate) struct Reader<C> {
    /// Limits the records in flight across all partitions.
    permits: Arc<Semaphore>,

    /// Names the subsystem that this consumer answers result requests for.
    responder: Option<SubsystemName>,

    /// How a receive span relates to the producer's trace context.
    spans: SpanRelation,

    _codec: PhantomData<fn() -> C>,
}

impl<C: Codec> Reader<C> {
    /// Creates a reader that allows `max_in_flight` records in flight.
    pub(crate) fn new(
        max_in_flight: usize,
        responder: Option<SubsystemName>,
        spans: SpanRelation,
    ) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(max_in_flight)),
            responder,
            spans,
            _codec: PhantomData,
        }
    }

    /// Reads the records of `queue` in offset order.
    ///
    /// The caller must reserve each record before it requests the next.
    /// An EOF can then advance only past records that the tracker knows.
    /// The stream ends if the tracker stops. It drops the queue on shutdown.
    pub(super) fn read<Ctx: ConsumerContext>(
        &self,
        source: Input<Ctx>,
        offsets: OffsetTracker,
    ) -> impl Stream<Item = ConsumerRecord<C::Payload>> + Send + use<Ctx, C> {
        let Input {
            mut queue,
            consumer,
            position: mut list,
        } = source;
        let ready = Arc::new(Notify::new());
        let notify = Arc::clone(&ready);
        queue.set_nonempty_callback(move || notify.notify_one());

        let Self {
            permits,
            responder,
            spans,
            ..
        } = self.clone();

        stream! {
            let propagator = new_propagator();
            // A failure can drop a polled record while it waits for a permit.
            let poll = || {
                let record = queue.poll(Duration::ZERO);
                if let Some(Ok(message)) = &record {
                    offsets.polled(message.offset());
                }
                record
            };
            let mut next_data = 0;
            let admitted = admit(poll, &ready, &permits);
            pin_mut!(admitted);

            while let Some(polled) = admitted.next().await {
                let (mut message, permit) = match polled {
                    Ok(record) => record,
                    Err(KafkaError::PartitionEOF(_)) => {
                        match position(&consumer, &mut list) {
                            Ok(next) if next > next_data => {
                                if offsets.eof(next).await.is_err() {
                                    return;
                                }
                            }
                            Ok(_) => {}
                            Err(error) => log_error(&error, "partition position failed"),
                        }
                        continue;
                    }
                    Err(error) => {
                        log_error(&error, "partition queue poll failed");
                        continue;
                    }
                };

                next_data = message.offset() + 1;
                let decoded = C::with_cached_local(|codec| {
                    decode_record(&mut message, &propagator, codec, responder.as_ref())
                });
                if let Some(decoded) = decoded {
                    yield decoded.into_record(permit, responder.as_ref(), |meta| {
                        meta.receive_span(spans)
                    });
                }
            }
        }
    }
}

/// Only data records need a permit. A partition can reach EOF while
/// other partitions hold all permits.
///
/// `poll` must not block. It returns `None` when the queue is empty. `ready`
/// must get a `notify_one` each time the queue changes from empty to not
/// empty.
///
/// # Invariants
///
/// - **At most one item waits.** The stream polls an item only after it yields
///   the previous one. While it waits for a permit, it holds that one item, and
///   the rest stay in the queue.
/// - **No lost wakeup.** The stream waits on `ready` only after `poll` returns
///   `None`. An item that arrives after that check calls `notify_one`, which
///   stores a permit when nothing waits yet. So the wait ends at once. The
///   stream polls again after each permit, so a queue that filled while the
///   stream waited for a permit gets read without a new notification.
fn admit<'a, M: 'a>(
    mut poll: impl FnMut() -> Option<KafkaResult<M>> + 'a,
    ready: &'a Notify,
    permits: &'a Arc<Semaphore>,
) -> impl Stream<Item = KafkaResult<(M, OwnedSemaphorePermit)>> + 'a {
    stream! {
        loop {
            match poll() {
                Some(Ok(record)) => {
                    let Ok(permit) = Arc::clone(permits).acquire_owned().await else {
                        break;
                    };
                    yield Ok((record, permit));
                }
                Some(Err(event)) => yield Err(event),
                None => ready.notified().await,
            }
        }
    }
}
