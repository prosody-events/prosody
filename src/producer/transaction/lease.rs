//! The lease of one producer for one transaction.

use super::capacity::Reservation;
use super::member::{Factory, Member, Members};
use super::{Coordinates, Outgoing, SendError, TransactionError};
use crate::batch::EnqueueError;
use crate::otel::mark_failed;
use deadpool::managed::Object;
use rdkafka::error::KafkaError;
use smallvec::SmallVec;
use std::fmt::{self, Debug, Formatter};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;
use tokio::sync::OwnedMutexGuard;
use tokio::task::coop::cooperative;
use tokio::task::spawn_blocking;
use tokio_util::sync::CancellationToken;

/// The longest wait of one librdkafka transaction call. A client that stops
/// waits at most this long for the call to return.
const WAIT: Duration = Duration::from_secs(1);

/// One transaction on a producer that the lease owns alone.
///
/// [`Requester::begin`](super::Requester::begin) creates it. Each send of the
/// transaction consumes it, and a complete send returns it. A failed send
/// returns a [`Failed`] lease, which can only abort. [`Lease::commit`] and
/// [`Lease::abort`] consume it. A lease that drops without either aborts its
/// transaction.
///
/// The end runs on a blocking thread, which owns the producer until Kafka
/// confirms the outcome. A caller that stops its wait does not stop the end.
/// The producer returns to the pool only after a confirmed commit or abort.
/// Otherwise its slot stays empty, and the pool discards it.
pub(crate) struct Lease<F: Factory> {
    /// `None` only after the end starts.
    held: Option<Held<F>>,
}

/// What a lease holds until its transaction ends.
pub(super) struct Held<F: Factory> {
    pub(super) member: F::Member,
    /// The pool slot of the member. It stays empty while the lease holds the
    /// member.
    pub(super) slot: Object<Members<F>>,
    /// The client capacity of the records of the transaction.
    pub(super) reservation: Reservation,
    /// The one request of the source partition.
    pub(super) request: OwnedMutexGuard<()>,
    /// The longest time to retry a retriable commit or abort.
    pub(super) timeout: Duration,
    /// Fires when the client drops its transactions.
    pub(super) stop: CancellationToken,
}

/// A failed commit or abort, by what the lease does next.
#[derive(Debug)]
pub(crate) enum Failure {
    /// Retry the same operation on the same producer.
    Retriable(KafkaError),
    /// Abort the transaction.
    Abortable(KafkaError),
    /// Discard the producer: the error is fatal, or the outcome is unknown.
    Unknown(KafkaError),
}

/// A lease whose send failed. Its transaction can only abort.
///
/// When it drops, its lease drops and aborts the transaction.
pub(crate) struct Failed<F: Factory> {
    /// The failure of the send.
    pub(crate) error: SendError,
    /// The position of the record that failed, or the count of the records
    /// when no single record failed.
    pub(crate) at: usize,
    /// Boxed, so a failed send returns a small error.
    lease: Box<Lease<F>>,
}

/// How a transaction ends.
#[derive(Clone, Copy, Debug)]
enum End {
    Commit,
    Abort,
}

impl<F: Factory> Lease<F> {
    pub(super) fn new(held: Held<F>) -> Self {
        Self { held: Some(held) }
    }

    /// Sends `records` in the transaction, and gives `place` the coordinates
    /// of each record, once and in the order of `records`.
    ///
    /// It enqueues every record in call order before it waits for a delivery.
    /// The idempotent producer keeps that order in each partition. It then
    /// waits for each delivery in call order. A failure marks the span of its
    /// record failed. A failed send can give `place` the coordinates of a
    /// prefix of `records`. The transaction then aborts, so they never become
    /// visible.
    ///
    /// The send owns the lease. Only a send that delivers every record returns
    /// it, so a commit always follows a complete send. A cancelled send drops
    /// the lease, which aborts the transaction.
    ///
    /// # Errors
    ///
    /// Returns [`Failed`] with [`SendError::Unreserved`] when the records do
    /// not fit in the rest of the reservation, and otherwise with the first
    /// failure. The transaction can then only abort.
    pub(crate) async fn send<'r, R: Outgoing + 'r, I>(
        mut self,
        records: I,
        place: impl FnMut(Coordinates),
    ) -> Result<Self, Failed<F>>
    where
        I: IntoIterator<Item = &'r R, IntoIter: Clone>,
    {
        match self.deliver(records.into_iter(), place).await {
            Ok(()) => Ok(self),
            Err((at, error)) => Err(Failed {
                error,
                at,
                lease: Box::new(self),
            }),
        }
    }

    /// Adds the capacity of `reservation` to the transaction. It never waits,
    /// because the reservation already holds its capacity. That capacity
    /// stays reserved until the transaction ends, by commit or by abort.
    pub(crate) fn join(&mut self, reservation: Reservation) {
        if let Some(held) = &mut self.held {
            held.reservation.join(reservation);
        }
    }

    /// Sends `records`, as [`Self::send`] does. A failure names the position
    /// of its record, or the count of the records when no single record
    /// failed.
    async fn deliver<'r, R: Outgoing + 'r>(
        &mut self,
        records: impl Iterator<Item = &'r R> + Clone,
        mut place: impl FnMut(Coordinates),
    ) -> Result<(), (usize, SendError)> {
        let count = records.clone().count();
        let held = (self.held.as_mut()).ok_or((count, SendError::Kafka(KafkaError::Canceled)))?;
        (held.reservation.consume(records.clone())).map_err(|error| (count, error))?;

        let mut deliveries = SmallVec::<[_; 1]>::with_capacity(count);
        for (at, record) in records.enumerate() {
            let span = record.send_span();
            match record.enqueue(&held.member, &span) {
                Ok(delivery) => deliveries.push((record.topic(), delivery, span)),
                Err(EnqueueError::Full(error) | EnqueueError::Failed(error)) => {
                    mark_failed(&span, &error);
                    return Err((at, error));
                }
            }
        }

        for (at, (topic, delivery, span)) in deliveries.into_iter().enumerate() {
            let placed = cooperative(delivery)
                .await
                .and_then(|(partition, offset)| Coordinates::new(topic, partition, offset));
            match placed {
                Ok(placed) => place(placed),
                Err(error) => {
                    mark_failed(&span, &error);
                    return Err((at, error));
                }
            }
        }
        Ok(())
    }

    /// Commits the transaction. If Kafka requires it, the transaction aborts
    /// in its place.
    ///
    /// The commit starts now, and it completes even if the caller drops the
    /// returned future.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError::Aborted`] when the transaction aborted in
    /// place of the commit, and [`TransactionError::Unresolved`] when its
    /// outcome is unknown.
    pub(crate) fn commit(self) -> impl Future<Output = Result<(), TransactionError>> + Send {
        self.end(End::Commit)
    }

    /// Aborts the transaction. A `read_committed` reader never sees its
    /// records.
    ///
    /// The abort starts now, and it completes even if the caller drops the
    /// returned future.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError::Unresolved`] when the outcome is unknown.
    pub(crate) fn abort(self) -> impl Future<Output = Result<(), TransactionError>> + Send {
        self.end(End::Abort)
    }

    fn end(mut self, end: End) -> impl Future<Output = Result<(), TransactionError>> + Send {
        let task = self
            .held
            .take()
            .map(|held| spawn_blocking(move || held.end(end)));
        async move {
            let Some(task) = task else {
                return Err(TransactionError::Unresolved(KafkaError::Canceled));
            };
            task.await
                .unwrap_or(Err(TransactionError::Unresolved(KafkaError::Canceled)))
        }
    }
}

impl<F: Factory> Failed<F> {
    /// Aborts the transaction, as [`Lease::abort`] does. Returns the failure
    /// of the send with the result of the abort, which is
    /// [`TransactionError::Unresolved`] when the outcome is unknown.
    pub(crate) fn abort(
        self,
    ) -> impl Future<Output = (SendError, Result<(), TransactionError>)> + Send {
        let Self { error, lease, .. } = self;
        let abort = lease.abort();
        async move { (error, abort.await) }
    }
}

impl<F: Factory> Debug for Failed<F> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Failed")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl<F: Factory> Drop for Lease<F> {
    /// Aborts a transaction that neither committed nor aborted. Without a
    /// runtime, it aborts on the current thread.
    fn drop(&mut self) {
        let Some(held) = self.held.take() else {
            return;
        };
        match Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(move || held.end(End::Abort))),
            Err(_) => drop(held.end(End::Abort)),
        }
    }
}

impl<F: Factory> Held<F> {
    /// Ends the transaction, then releases what the lease holds. The member
    /// returns to its slot only when Kafka confirmed the outcome. It blocks.
    fn end(self, end: End) -> Result<(), TransactionError> {
        let Self {
            member,
            mut slot,
            reservation,
            request,
            timeout,
            stop,
        } = self;
        let result = resolve(&member, end, timeout, &stop);
        if matches!(result, Err(TransactionError::Unresolved(_))) {
            drop(member);
        } else {
            slot.put(member);
        }
        drop((slot, reservation, request));
        result
    }
}

/// Ends the transaction of `member`.
///
/// It retries a retriable failure on the same member, as [`retry`] does. A
/// commit that requires an abort aborts. Any other failure leaves the outcome
/// unknown.
fn resolve<M: Member>(
    member: &M,
    end: End,
    timeout: Duration,
    stop: &CancellationToken,
) -> Result<(), TransactionError> {
    let abort = || retry(|wait| member.abort(wait), timeout, stop);
    let ended = match end {
        End::Commit => retry(|wait| member.commit(wait), timeout, stop),
        End::Abort => abort(),
    };
    match (end, ended) {
        (_, Ok(())) => Ok(()),
        (End::Commit, Err(Failure::Abortable(error))) => match abort() {
            Ok(()) => Err(TransactionError::Aborted(error)),
            Err(failure) => Err(TransactionError::Unresolved(failure.into())),
        },
        (_, Err(failure)) => Err(TransactionError::Unresolved(failure.into())),
    }
}

/// Calls `op` until it succeeds, it fails without a retriable error, `timeout`
/// passes, or the client stops. Each call waits at most [`WAIT`], and the next
/// one resumes it.
///
/// A Tokio runtime waits for its blocking threads when it drops. So a call
/// that waits for an unavailable broker must not hold its thread for longer.
pub(super) fn retry(
    op: impl Fn(Duration) -> Result<(), Failure>,
    timeout: Duration,
    stop: &CancellationToken,
) -> Result<(), Failure> {
    let deadline = Instant::now() + timeout;
    loop {
        match op(WAIT) {
            Err(Failure::Retriable(_)) if Instant::now() < deadline && !stop.is_cancelled() => {}
            result => return result,
        }
    }
}

impl From<KafkaError> for Failure {
    fn from(error: KafkaError) -> Self {
        match &error {
            KafkaError::Transaction(kind) if kind.is_fatal() => Self::Unknown(error),
            KafkaError::Transaction(kind) if kind.is_retriable() => Self::Retriable(error),
            KafkaError::Transaction(kind) if kind.txn_requires_abort() => Self::Abortable(error),
            _ => Self::Unknown(error),
        }
    }
}

impl From<Failure> for KafkaError {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Retriable(error) | Failure::Abortable(error) | Failure::Unknown(error) => {
                error
            }
        }
    }
}
