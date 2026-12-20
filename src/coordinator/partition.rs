//! The coordinator of one source partition, over the producer pool of its
//! client and the segment row of the partition.

use super::{PublishResult, Transactional};
use crate::batch::{CancelSignal, Record, Sends};
use crate::decision::store::{DecisionStore, DecisionWriter, OpenError, Pending, Update};
use crate::decision::{BatchId, Decision, Destination, Output, RecordFingerprint, SegmentKey};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::producer::transaction::{
    CapacityError, Factory, Lease, LeaseError, Ownership, Requester, SendError, Transactions,
};
use crate::state::session::StageResult;
use crate::state::session::sealed::{MarkerIdentity, Persisted, StateLifecycle};
use crate::timers::datetime::{CompactDateTime, CompactDateTimeError};
use crate::timers::duration::CompactDuration;
use crate::Topic;
use futures::future::join;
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
/// batch ends, and a publish holds the writer from the decision to the clear.
pub(crate) struct Coordinator<F: Factory, O, S> {
    inner: Arc<Inner<F, O, S>>,
}

struct Inner<F: Factory, O, S> {
    transactions: Arc<Transactions<F>>,
    requester: Requester<F, O>,
    store: S,
    writer: Arc<Mutex<Writer<S>>>,
    segment: SegmentKey,
    /// The destinations whose recovery window the client verified. A record
    /// to another topic fails its prepare.
    destinations: Arc<[Destination]>,
    /// The dedup version that derives the dedup ids of the sources.
    version: Arc<str>,
    /// The time after the decision that recovery has to finish the batch.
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
}

/// A batch whose decision is durable. It holds the writer of the partition
/// until [`Transactional::retire`] clears the decision.
pub(crate) struct Decided<S> {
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

impl<F: Factory, O: Ownership, S: DecisionStore + Clone> Coordinator<F, O, S> {
    /// The coordinator of the partition of `segment`, which `owner` tracks.
    /// It reads the segment row from `store` at its first publish.
    pub(crate) fn new(
        transactions: Arc<Transactions<F>>,
        owner: O,
        store: S,
        segment: SegmentKey,
        destinations: Arc<[Destination]>,
        version: Arc<str>,
        window: CompactDuration,
    ) -> Self {
        let requester = transactions.requester(owner);
        Self {
            inner: Arc::new(Inner {
                transactions,
                requester,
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
        // A failed send drops its lease, which aborts the transaction.
        let (lease, coordinates) = lease
            .send(records)
            .await
            .map_err(|failed| PartitionError::Send(failed.error))?;
        let mut outputs = Vec::with_capacity(records.len());
        for (placed, record) in coordinates.iter().zip(records) {
            outputs.push(Output {
                destination: self.destination(placed.topic())?,
                partition: placed.partition(),
                offset: placed.offset(),
                record: RecordFingerprint::from(&record.id),
            });
        }
        Ok(Prepared { lease, outputs })
    }

    /// Takes the writer of an idle segment row, and reads the row first if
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
    O: Ownership + 'static,
    S: DecisionStore + Clone,
{
    type Decided = Decided<S>;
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
            // A stopped prepare drops its lease, which aborts the transaction.
            select! {
                biased;
                () = cancel.on_cancel() => Err(PartitionError::Stopped),
                prepared = self.inner.open(sends.records()) => prepared,
            }
        })
    }

    async fn publish<'a, L, R, Fut, T>(
        &'a self,
        prepared: Prepared<F>,
        session: &'a L,
        stage: StageResult<L::Cell, L::Checks>,
        record: R,
        alert: &'a RetryAlert,
        shutdown: impl Fn() -> bool + Copy + Send + Sync + 'a,
    ) -> PublishResult<T, Decided<S>, L>
    where
        L: StateLifecycle + MarkerIdentity,
        R: FnOnce(Persisted) -> Fut + Send + 'a,
        Fut: Future<Output = Option<T>> + Send + 'a,
        T: Send + 'a,
    {
        let inner = &*self.inner;
        let Prepared { lease, outputs } = prepared;
        let Some(mut run) = session.decision_run(&stage) else {
            return Err(Some(stage));
        };
        run.outputs = outputs;
        let Ok(deadline) = deadline(inner.window) else {
            return Err(Some(stage));
        };
        let decision = Decision {
            batch: BatchId::new(),
            version: inner.version.clone(),
            deadline,
            runs: vec![run],
        };

        let mut guard = inner.writer.clone().lock_owned().await;
        let Some(writer) = inner.writer(&mut guard).await else {
            return Err(Some(stage));
        };
        let update = match Update::decide(&decision) {
            Ok(update) => update,
            Err(encode) => {
                *guard = Writer::Open(writer);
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
        let Ok(writer) = writer.write(update, alert, shutdown).await else {
            return Err(None);
        };

        let persisted = match stage {
            StageResult::Staged(staged) => staged.promote(alert, shutdown).await,
            StageResult::Clean(clean) => Some(Persisted::Clean(clean)),
            StageResult::Rejected(_) | StageResult::Abandoned => None,
        };
        let Some(persisted) = persisted else {
            return Err(None);
        };
        // Every promotion finished, so the commit can start. The dedup records
        // of a promoted stage run beside it. A clean stage records in offset
        // order after Kafka succeeds.
        let output = if matches!(persisted, Persisted::Promoted(_)) {
            let (committed, recorded) = join(lease.commit(), record(persisted)).await;
            committed.map_err(|failure| log_uncommitted(inner.segment, &failure))?;
            recorded
        } else {
            let committed = lease.commit().await;
            committed.map_err(|failure| log_uncommitted(inner.segment, &failure))?;
            record(persisted).await
        };
        let output = output.ok_or(None)?;
        Ok((output, Decided { guard, writer }))
    }

    async fn retire<'a>(
        &'a self,
        decided: Decided<S>,
        alert: &'a RetryAlert,
        shutdown: impl Fn() -> bool + Send + Sync + 'a,
    ) {
        let Decided { mut guard, writer } = decided;
        if let Ok(writer) = writer.write(Update::CLEAR, alert, shutdown).await {
            *guard = Writer::Open(writer);
        }
    }
}

/// The recovery deadline of a decision that starts now.
fn deadline(window: CompactDuration) -> Result<CompactDateTime, CompactDateTimeError> {
    CompactDateTime::now()?.add_duration(window)
}

/// Logs a segment row that the owner cannot read.
fn log_unreadable<E: std::error::Error>(segment: SegmentKey, open: &OpenError<E>) {
    error!(
        ?segment,
        %open,
        "Prosody cannot read the pending batch of the partition. Prosody publishes no \
         transactional send on the partition until it reads the row. Check the deduplication \
         table."
    );
}

/// Logs a decided transaction that Kafka did not commit. Returns the error of
/// a publish whose decision started.
fn log_uncommitted<E: std::error::Error, R>(segment: SegmentKey, failure: &E) -> Option<R> {
    error!(
        ?segment,
        %failure,
        "Kafka did not commit a decided transaction. Prosody stops the transactional sends of \
         the partition. Recovery publishes the batch again when the partition is reassigned."
    );
    None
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
            Self::Unverified(_) | Self::Lease(LeaseError::Revoked) => ErrorCategory::Terminal,
            Self::Capacity(CapacityError::Exceeded) => ErrorCategory::Permanent,
            Self::Capacity(CapacityError::Closed(_)) => ErrorCategory::Terminal,
            Self::Lease(LeaseError::Pool(_) | LeaseError::Begin(_)) | Self::Stopped => {
                ErrorCategory::Transient
            }
            Self::Send(SendError::Kafka(error)) => error.classify_error(),
            Self::Send(SendError::Clock(_) | SendError::Invalid { .. }) => ErrorCategory::Transient,
            Self::Send(SendError::Unreserved) => ErrorCategory::Permanent,
        }
    }
}
