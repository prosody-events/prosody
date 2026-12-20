//! The coordinator of one source partition, over the producer pool of its
//! client and the segment row of the partition.

use super::{Decide, SessionStage, Transactional};
use crate::Topic;
use crate::batch::{CancelSignal, Record, Sends};
use crate::decision::store::{DecisionStore, DecisionWriter, OpenError, Pending, Update};
use crate::decision::{BatchId, Decision, Destination, Output, RecordFingerprint, SegmentKey};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::producer::transaction::{
    CapacityError, Factory, Lease, LeaseError, Ownership, Requester, SendError, Transactions,
};
use crate::state::session::sealed::{DecisionRun, MarkerIdentity, StateLifecycle};
use crate::timers::datetime::{CompactDateTime, CompactDateTimeError};
use crate::timers::duration::CompactDuration;
use std::error::Error as StdError;
use std::future::Future;
use std::mem::replace;
use std::sync::Arc;
use thiserror::Error;
use tokio::select;
use tokio::sync::{Mutex, OwnedMutexGuard};
use tracing::error;

/// The coordinator of the transactional sends of one source partition.
///
/// Clones share the partition's lease requests and its decision writer. One
/// batch runs at a time: a prepare waits until the transaction of the earlier
/// batch ends, and a decide holds the writer until the batch retires.
pub(crate) struct Coordinator<F: Factory, O, S> {
    inner: Arc<Inner<F, O, S>>,
}

struct Inner<F: Factory, O, S> {
    transactions: Arc<Transactions<F>>,
    requester: Requester<F, O>,
    /// The ownership of the partition. A decision write stops retrying when
    /// the client loses the partition.
    owner: O,
    store: S,
    writer: Arc<Mutex<Writer<S>>>,
    segment: SegmentKey,
    /// The destinations whose recovery window the client verified. A record
    /// to another topic fails its prepare.
    destinations: Arc<[Destination]>,
    /// The dedup version that derives the dedup ids of the sources.
    version: Arc<str>,
    /// The time from the first send that recovery has to finish the batch.
    window: CompactDuration,
}

/// The decision writer of the partition.
enum Writer<S> {
    /// The owner did not read the segment row yet.
    Unread,
    /// The row is idle, and the owner can decide.
    Open(DecisionWriter<S>),
    /// A decided batch did not finish, or the row needs recovery. The owner
    /// decides no other batch.
    Lost,
}

/// An open transaction that delivered every record of one attempt.
pub(crate) struct Prepared<F: Factory> {
    lease: Lease<F>,
    /// The address of each record, in call order.
    outputs: Vec<Output>,
    /// The recovery deadline of the batch. The clock read that sets it comes
    /// before the first enqueue, so no record is older than the deadline
    /// allows.
    deadline: CompactDateTime,
}

/// A decided batch with an open transaction. It holds the writer of the
/// partition until the batch retires.
pub(crate) struct Decided<F: Factory, S> {
    lease: Lease<F>,
    batch: Retiring<S>,
}

/// A decided batch whose transaction committed.
pub(crate) struct Retiring<S> {
    guard: OwnedMutexGuard<Writer<S>>,
    writer: DecisionWriter<S>,
}

impl<F: Factory, O, S> Clone for Coordinator<F, O, S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<F: Factory, O: Ownership + Clone + 'static, S: DecisionStore + Clone> Coordinator<F, O, S> {
    /// The coordinator of the partition of `segment`, which `owner` tracks.
    /// It reads the segment row from `store` at its first decide.
    pub(crate) fn new(
        transactions: Arc<Transactions<F>>,
        owner: O,
        store: S,
        segment: SegmentKey,
        destinations: Arc<[Destination]>,
        version: Arc<str>,
        window: CompactDuration,
    ) -> Self {
        let requester = transactions.requester(owner.clone());
        Self {
            inner: Arc::new(Inner {
                transactions,
                requester,
                owner,
                store,
                writer: Arc::new(Mutex::new(Writer::Unread)),
                segment,
                destinations,
                version,
                window,
            }),
        }
    }
}

impl<F: Factory, O: Ownership + 'static, S: DecisionStore + Clone> Inner<F, O, S> {
    /// Whether the client lost the partition.
    fn lost(&self) -> bool {
        !self.owner.owned()
    }

    /// The verified destination of `topic`.
    fn destination(&self, topic: Topic) -> Result<Destination, PartitionError> {
        (self.destinations.iter())
            .find(|destination| destination.name == topic)
            .copied()
            .ok_or(PartitionError::Unverified(topic))
    }

    /// Reserves capacity for `records`, leases a producer, and sends them.
    async fn open(&self, records: &[Record]) -> Result<Prepared<F>, PartitionError> {
        for record in records {
            self.destination(record.topic)?;
        }
        let reservation = self.transactions.reserve(records).await?;
        let lease = self.requester.begin(reservation).await?;
        let deadline = CompactDateTime::now()?.add_duration(self.window)?;
        let (lease, coordinates) = match lease.send(records).await {
            Ok(sent) => sent,
            Err(mut failed) => {
                let error = replace(&mut failed.error, SendError::Unreserved);
                // An unknown abort outcome discards the producer, and the
                // next owner fences the transaction.
                let _ = failed.abort().await;
                return Err(PartitionError::Send(error));
            }
        };
        let mut outputs = Vec::with_capacity(records.len());
        for (placed, record) in coordinates.iter().zip(records) {
            outputs.push(Output {
                destination: self.destination(placed.topic())?,
                partition: placed.partition(),
                offset: placed.offset(),
                record: RecordFingerprint::from(&record.id),
            });
        }
        Ok(Prepared {
            lease,
            outputs,
            deadline,
        })
    }

    /// Takes the writer of an idle segment row. It reads the row first if
    /// the owner did not read it yet. Leaves [`Writer::Lost`] in its place.
    async fn writer(&self, guard: &mut Writer<S>) -> Option<DecisionWriter<S>> {
        match replace(guard, Writer::Lost) {
            Writer::Open(writer) => Some(writer),
            Writer::Lost => None,
            Writer::Unread => match DecisionWriter::open(self.store.clone(), self.segment).await {
                Ok((writer, Pending::Idle)) => Some(writer),
                Ok((_, Pending::Decided(_))) => {
                    error!(
                        segment = ?self.segment,
                        "The partition has a decided batch that recovery did not finish. \
                         Prosody publishes no transactional send on the partition. Reassign the \
                         partition to a release that recovers decided batches."
                    );
                    None
                }
                Err(open) => {
                    log_unreadable(self.segment, &open);
                    if open.classify_error() == ErrorCategory::Transient {
                        *guard = Writer::Unread;
                    }
                    None
                }
            },
        }
    }
}

impl<F, O, S> Transactional for Coordinator<F, O, S>
where
    F: Factory,
    O: Ownership + Clone + 'static,
    S: DecisionStore + Clone,
{
    type Committed = Retiring<S>;
    type Decided = Decided<F, S>;
    type Error = PartitionError;
    type Prepared = Prepared<F>;

    fn selected(&self) -> bool {
        true
    }

    fn prepare<'a>(
        &'a self,
        sends: Sends,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<Prepared<F>, PartitionError>> + Send + 'a, Sends> {
        Ok(async move {
            // A stopped prepare drops its lease, which schedules the abort.
            // The next prepare of the partition waits for that abort.
            select! {
                biased;
                () = cancel.on_cancel() => Err(PartitionError::Stopped),
                prepared = self.inner.open(sends.records()) => prepared,
            }
        })
    }

    async fn abort(&self, prepared: Prepared<F>) {
        // An unknown outcome discards the producer, and the next owner
        // fences the transaction.
        let _ = prepared.lease.abort().await;
    }

    async fn decide<'a, L>(
        &'a self,
        prepared: Prepared<F>,
        session: &'a L,
        stage: SessionStage<L>,
    ) -> Decide<Decided<F, S>, L>
    where
        L: StateLifecycle + MarkerIdentity,
    {
        let inner = &*self.inner;
        let Prepared {
            lease,
            outputs,
            deadline,
        } = prepared;
        let Some(DecisionRun(mut run)) = session.decision_run(&stage) else {
            drop(lease.abort().await);
            return Err(Some(stage));
        };
        run.outputs = outputs;
        let decision = Decision {
            batch: BatchId::new(),
            version: inner.version.clone(),
            deadline,
            runs: vec![run],
        };

        let mut guard = inner.writer.clone().lock_owned().await;
        let Some(writer) = inner.writer(&mut guard).await else {
            drop(lease.abort().await);
            return Err(Some(stage));
        };
        let update = match Update::decide(&decision) {
            Ok(update) => update,
            Err(encode) => {
                *guard = Writer::Open(writer);
                drop(lease.abort().await);
                error!(
                    segment = ?inner.segment,
                    %encode,
                    "The decision of a transactional send exceeds a batch limit. Prosody aborts \
                     the send and restores its keyed state. Reduce the records or the \
                     collections of one call."
                );
                return Err(Some(stage));
            }
        };
        // From this write on, the batch belongs to recovery until the clear.
        let alert = RetryAlert::default();
        let Ok(writer) = writer.write(update, &alert, || inner.lost()).await else {
            return Err(None);
        };
        let batch = Retiring { guard, writer };
        Ok((Decided { lease, batch }, stage))
    }

    async fn commit(&self, decided: Decided<F, S>) -> Option<Retiring<S>> {
        let Decided { lease, batch } = decided;
        if let Err(failure) = lease.commit().await {
            error!(
                segment = ?self.inner.segment,
                %failure,
                "Kafka did not commit a decided transaction. Prosody stops the transactional \
                 sends of the partition. Recovery publishes the batch again when the partition \
                 is reassigned."
            );
            return None;
        }
        Some(batch)
    }

    async fn retire(&self, committed: Retiring<S>) {
        let Retiring { mut guard, writer } = committed;
        let alert = RetryAlert::default();
        let clear = writer.write(Update::CLEAR, &alert, || self.inner.lost());
        if let Ok(writer) = clear.await {
            *guard = Writer::Open(writer);
        }
    }
}

/// Logs a segment row that the owner cannot read.
fn log_unreadable<E: StdError>(segment: SegmentKey, open: &OpenError<E>) {
    error!(
        ?segment,
        %open,
        "Prosody cannot read the pending batch of the partition. Prosody publishes no \
         transactional send on the partition until it reads the row. Check the deduplication \
         table."
    );
}

/// A failed prepare.
#[derive(Debug, Error)]
pub(crate) enum PartitionError {
    /// The client did not verify the recovery window of the destination.
    #[error("the destination {0} has no verified recovery window")]
    Unverified(Topic),

    /// The records do not fit in the client capacity.
    #[error(transparent)]
    Capacity(#[from] CapacityError),

    /// No producer began the transaction.
    #[error(transparent)]
    Lease(#[from] LeaseError),

    /// The clock cannot give the recovery deadline.
    #[error(transparent)]
    Clock(#[from] CompactDateTimeError),

    /// A record failed.
    #[error(transparent)]
    Send(SendError),

    /// The cancel signal of the attempt stopped the prepare.
    #[error("the attempt stopped before every record arrived")]
    Stopped,
}

impl ClassifyError for PartitionError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Unverified(_)
            | Self::Lease(LeaseError::Revoked)
            | Self::Capacity(CapacityError::Closed(_)) => ErrorCategory::Terminal,
            Self::Capacity(CapacityError::Exceeded) | Self::Send(SendError::Unreserved) => {
                ErrorCategory::Permanent
            }
            Self::Lease(LeaseError::Pool(_) | LeaseError::Begin(_))
            | Self::Clock(_)
            | Self::Stopped
            | Self::Send(SendError::Clock(_) | SendError::Invalid { .. }) => {
                ErrorCategory::Transient
            }
            Self::Send(SendError::Kafka(error)) => error.classify_error(),
        }
    }
}
