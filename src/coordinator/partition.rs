//! The coordinator of one source partition, over the producer pool of its
//! client and the segment row of the partition.

use super::{Completes, DestinationError, Destinations, SessionStage, Transactional, Undecided};
use crate::Topic;
use crate::batch::{CancelSignal, Record, Sends, Weight};
use crate::decision::limits::{DESTINATIONS, Limits};
use crate::decision::store::{DecisionStore, DecisionWriter, Update};
use crate::decision::{
    BatchId, Decision, Destination, InvalidDecision, Output, OverLimit, RecordFingerprint,
    SegmentKey,
};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::producer::transaction::{
    CapacityError, Coordinates, Factory, Lease, LeaseError, Ownership, Requester, SendError,
    TransactionError, Transactions,
};
use crate::state::session::sealed::{DecisionRun, MarkerIdentity, Persisted, StateLifecycle};
use crate::timers::datetime::{CompactDateTime, CompactDateTimeError};
use crate::timers::duration::CompactDuration;
use futures::future::try_join_all;
use smallvec::SmallVec;
use std::future::Future;
use std::mem::replace;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use thiserror::Error;
use tokio::select;
use tokio::sync::{Mutex, OwnedMutexGuard};
use tracing::{error, warn};

/// The coordinator of the transactional sends of one source partition.
///
/// Clones share the partition's lease requests and its decision writer. One
/// batch runs at a time: a prepare waits until the transaction of the earlier
/// batch ends, and a decide holds the writer until the batch retires.
///
/// **Invariant:** the writer slot is empty only while a batch holds the
/// writer, or after a decided batch did not retire. In the second case the
/// partition stops: each later prepare fails `Terminal` before it sends.
/// Recovery finishes the batch and fills the slot through [`Self::refill`].
pub(crate) struct Coordinator<F: Factory, O, S> {
    inner: Arc<Inner<F, O, S>>,
}

/// The settings of a client that each coordinator of the client shares.
#[derive(Clone)]
pub(crate) struct Settings {
    /// The destinations whose recovery window the client verified. A
    /// prepare checks each other topic before it sends.
    pub(crate) destinations: Destinations,
    /// The dedup version that derives the dedup ids of the sources.
    pub(crate) version: Arc<str>,
    /// The time from the first send that recovery has to finish the batch.
    pub(crate) window: CompactDuration,
    /// The limits of one call and of its decision.
    pub(crate) limits: Limits,
}

struct Inner<F: Factory, O, S> {
    transactions: Arc<Transactions<F>>,
    requester: Requester<F, O>,
    /// The ownership of the partition. A decision write stops retrying when
    /// the client loses the partition.
    owner: O,
    /// The writer of the idle segment row. See [`Coordinator`].
    writer: Arc<Mutex<Option<DecisionWriter<S>>>>,
    /// Whether a batch took the writer and did not put it back. Only a holder
    /// of the slot lock changes it, so a clear flag shows a full slot.
    taken: AtomicBool,
    segment: SegmentKey,
    settings: Settings,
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
    guard: OwnedMutexGuard<Option<DecisionWriter<S>>>,
    writer: DecisionWriter<S>,
}

impl<F: Factory, O, S> Clone for Coordinator<F, O, S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<F: Factory, O, S> Coordinator<F, O, S> {
    /// Fills an empty writer slot with the writer that `recover` returns.
    ///
    /// A full slot costs one atomic load, with no lock and no I/O. While a
    /// batch holds the writer, the call waits for the slot lock until the
    /// batch retires. An empty slot then runs `recover`, which must finish
    /// the batch that left the slot empty. The call holds the slot lock
    /// throughout, so a concurrent decide waits for recovery.
    ///
    /// # Errors
    ///
    /// Returns the error of `recover`. The slot then stays empty.
    pub(crate) async fn refill<E, Fut>(&self, recover: impl FnOnce() -> Fut) -> Result<(), E>
    where
        Fut: Future<Output = Result<DecisionWriter<S>, E>>,
    {
        if !self.inner.taken.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut slot = self.inner.writer.lock().await;
        if slot.is_none() {
            *slot = Some(recover().await?);
            self.inner.taken.store(false, Ordering::Release);
        }
        Ok(())
    }
}

impl<F: Factory, O: Ownership + Clone + 'static, S: DecisionStore> Coordinator<F, O, S> {
    /// The coordinator of the partition of `segment`, which `owner` tracks.
    /// `writer` is the writer of the segment row, which the assignment read
    /// and found idle.
    pub(crate) fn new(
        transactions: Arc<Transactions<F>>,
        owner: O,
        writer: DecisionWriter<S>,
        segment: SegmentKey,
        settings: Settings,
    ) -> Self {
        let requester = transactions.requester(owner.clone());
        Self {
            inner: Arc::new(Inner {
                transactions,
                requester,
                owner,
                writer: Arc::new(Mutex::new(Some(writer))),
                taken: AtomicBool::new(false),
                segment,
                settings,
            }),
        }
    }
}

impl<F: Factory, O: Ownership + 'static, S: DecisionStore> Inner<F, O, S> {
    /// Whether the client lost the partition.
    fn lost(&self) -> bool {
        !self.owner.owned()
    }

    /// Whether a decided batch did not retire. A held writer belongs to a
    /// running batch, so the partition still runs.
    fn stopped(&self) -> bool {
        self.writer.try_lock().is_ok_and(|writer| writer.is_none())
    }

    /// Checks that `topic` keeps its records for the recovery window, and
    /// records that it passed.
    async fn destination(&self, topic: Topic) -> Result<(), PartitionError> {
        let window = self.settings.window.into();
        self.transactions.verify(topic, window).await?;
        self.settings.destinations.insert(topic);
        Ok(())
    }

    /// The distinct destinations of `records`, in the order of first use.
    /// Checks the limits that the records decide, then each destination. A
    /// call over its limits or with an unsafe destination fails before it
    /// reserves capacity.
    async fn destinations(
        &self,
        records: &[Record],
    ) -> Result<SmallVec<[Destination; 4]>, PartitionError> {
        let limit = self.settings.limits.call().records;
        if records.len() > limit {
            let needed = records.len();
            return Err(InvalidDecision::from(OverLimit { needed, limit }).into());
        }
        let mut destinations = SmallVec::new();
        for record in records {
            let destination = Destination { name: record.topic };
            if !destinations.contains(&destination) {
                destinations.push(destination);
            }
        }
        if destinations.len() > DESTINATIONS {
            return Err(InvalidDecision::Destinations(destinations.len()).into());
        }
        // A verified topic costs no I/O, and the checks of the others run
        // together.
        let verified = &self.settings.destinations;
        let checks = (destinations.iter())
            .filter(|destination| !verified.verified(destination.name))
            .map(|destination| self.destination(destination.name));
        try_join_all(checks).await?;
        Ok(destinations)
    }

    /// Reserves capacity for `records`, leases a producer, and sends them.
    ///
    /// A stopped partition and a call over a batch limit fail before any
    /// send. `cancel` stops only the wait for a lease. A started send runs to
    /// its end, so a stopped or failed prepare returns only after its abort.
    async fn open(
        &self,
        records: &[Record],
        cancel: CancelSignal<'_>,
    ) -> Result<Prepared<F>, PartitionError> {
        if self.stopped() {
            return Err(PartitionError::Stopped);
        }
        let destinations = self.destinations(records).await?;
        let lease = async {
            let reservation = self.transactions.reserve(records).await?;
            Ok::<_, PartitionError>(self.requester.begin(reservation).await?)
        };
        let lease = select! {
            biased;
            () = cancel.on_cancel() => return Err(PartitionError::Cancelled),
            lease = lease => lease?,
        };

        // The clock read comes before the first enqueue, so the deadline
        // never counts from a later time than the oldest record.
        let deadline =
            match CompactDateTime::now().and_then(|now| now.add_duration(self.settings.window)) {
                Ok(deadline) => deadline,
                Err(clock) => {
                    abort(lease.abort()).await;
                    return Err(clock.into());
                }
            };
        // Kafka places each record on the topic of the record, in call order.
        let mut outputs = Vec::with_capacity(records.len());
        let mut unplaced = records.iter();
        let place = |placed: Coordinates| {
            let Some(record) = unplaced.next() else {
                return;
            };
            let destination = destinations.iter().find(|d| d.name == record.topic);
            if let Some(&destination) = destination {
                outputs.push(Output {
                    destination,
                    partition: placed.partition(),
                    offset: placed.offset(),
                    record: RecordFingerprint::from(&record.id),
                });
            }
        };
        let lease = match lease.send(records, place).await {
            Ok(lease) => lease,
            Err(mut failed) => {
                let error = replace(&mut failed.error, SendError::Unreserved);
                abort(failed.abort()).await;
                return Err(PartitionError::Send(error));
            }
        };
        if cancel.should_cancel() {
            abort(lease.abort()).await;
            return Err(PartitionError::Cancelled);
        }
        if outputs.len() != records.len() {
            abort(lease.abort()).await;
            return Err(PartitionError::Unplaced);
        }
        Ok(Prepared {
            lease,
            outputs,
            deadline,
        })
    }
}

impl<F, O, S> Transactional for Coordinator<F, O, S>
where
    F: Factory,
    O: Ownership + Clone + 'static,
    S: DecisionStore,
{
    type Committed = Retiring<S>;
    type Decided = Decided<F, S>;
    type Error = PartitionError;
    type Prepared = Prepared<F>;

    fn call_limit(&self) -> Option<Weight> {
        let call = self.inner.settings.limits.call();
        Some(Weight {
            records: call.records,
            bytes: call.bytes,
        })
    }

    fn prepare<'a>(
        &'a self,
        sends: Sends,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<Prepared<F>, PartitionError>> + Send + 'a, Sends> {
        Ok(async move { self.inner.open(sends.records(), cancel).await })
    }

    async fn abort(&self, prepared: Prepared<F>) {
        abort(prepared.lease.abort()).await;
    }

    async fn decide<'a, L>(
        &'a self,
        prepared: Prepared<F>,
        session: &'a L,
        stage: &'a SessionStage<L>,
        completes: Completes<'a>,
    ) -> Result<Decided<F, S>, Undecided>
    where
        L: StateLifecycle + MarkerIdentity,
    {
        let inner = &*self.inner;
        let Prepared {
            lease,
            outputs,
            deadline,
        } = prepared;
        let Some(DecisionRun(mut run)) = session.decision_run(stage, completes) else {
            abort(lease.abort()).await;
            return Err(Undecided::Aborted);
        };
        run.outputs = outputs;

        // The prepare checked the limits that the records decide. The key,
        // the sources and the collections can still exceed the size limit.
        let settings = &inner.settings;
        let version = settings.version.clone();
        let decision = Decision::new(
            BatchId::new(),
            version,
            deadline,
            vec![run],
            settings.limits,
        );
        let decision = match decision {
            Ok(decision) => decision,
            Err(invalid) => {
                abort(lease.abort()).await;
                error!(
                    segment = ?inner.segment,
                    %invalid,
                    "The decision of a transactional send breaks a batch limit. Prosody aborts \
                     the send and restores its keyed state. Reduce the records or the \
                     collections of one call."
                );
                return Err(Undecided::Aborted);
            }
        };

        let mut guard = inner.writer.clone().lock_owned().await;
        let Some(writer) = guard.take() else {
            abort(lease.abort()).await;
            return Err(Undecided::Aborted);
        };
        inner.taken.store(true, Ordering::Release);
        // From this write on, the batch belongs to recovery until the clear.
        let update = Update::decide(&decision);
        let alert = RetryAlert::default();
        let Ok(writer) = writer.write(update, &alert, || inner.lost()).await else {
            warn!(
                segment = ?inner.segment,
                "The client lost the partition during the decision write of a transactional \
                 batch. Prosody stops the batch. The next owner of the partition finishes it."
            );
            return Err(Undecided::Lost);
        };
        let batch = Retiring { guard, writer };
        Ok(Decided { lease, batch })
    }

    async fn commit(&self, decided: Decided<F, S>, _promoted: &Persisted) -> Option<Retiring<S>> {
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
            *guard = Some(writer);
            self.inner.taken.store(false, Ordering::Release);
        }
    }
}

/// Waits for `abort`, the abort of a transaction, to end.
async fn abort(abort: impl Future<Output = Result<(), TransactionError>>) {
    if let Err(error) = abort.await {
        warn!(
            %error,
            "Kafka did not confirm the abort of a transaction. Prosody discards the producer, and \
             the next transaction of its transactional ID fences the open one. No record of the \
             transaction becomes visible."
        );
    }
}

/// A failed prepare.
#[derive(Debug, Error)]
pub(crate) enum PartitionError {
    /// A destination can remove a record before recovery reads it.
    #[error(transparent)]
    Destination(#[from] DestinationError),

    /// The records break a limit of one batch decision.
    #[error(transparent)]
    Invalid(#[from] InvalidDecision),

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

    /// The lease did not place each record once. This is a defect.
    #[error("the producer did not place each record of the transaction once")]
    Unplaced,

    /// The cancel signal of the attempt stopped the prepare.
    #[error("the attempt stopped before every record arrived")]
    Cancelled,

    /// A decided batch of the partition did not retire, so the partition
    /// publishes nothing more until recovery finishes the batch.
    #[error("a decided batch of the partition waits for recovery")]
    Stopped,
}

impl ClassifyError for PartitionError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Destination(error) => error.classify_error(),
            Self::Stopped
            | Self::Unplaced
            | Self::Lease(LeaseError::Revoked)
            | Self::Capacity(CapacityError::Closed(_)) => ErrorCategory::Terminal,
            Self::Capacity(CapacityError::Exceeded) | Self::Send(SendError::Unreserved) => {
                ErrorCategory::Permanent
            }
            // A call or a decision over its limits shows a limit that does not
            // match the handler. No data is corrupt, so the key retries.
            Self::Invalid(_)
            | Self::Lease(LeaseError::Pool(_) | LeaseError::Begin(_))
            | Self::Clock(_)
            | Self::Cancelled
            | Self::Send(SendError::Clock(_) | SendError::Invalid { .. }) => {
                ErrorCategory::Transient
            }
            Self::Send(SendError::Kafka(error)) => error.classify_error(),
        }
    }
}
