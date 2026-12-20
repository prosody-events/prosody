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
struct Held<F: Factory> {
    member: F::Member,
    /// The pool slot of the member. It stays empty while the lease holds the
    /// member.
    slot: Object<Members<F>>,
    /// What the caller of the checkout adds. `None` only in a lease that no
    /// caller took.
    claim: Option<Claim>,
    /// The longest time to retry a retriable commit or abort.
    timeout: Duration,
}

/// What the caller of a checkout holds for the transaction.
struct Claim {
    /// The client capacity of the records of the transaction.
    reservation: Reservation,
    /// The one request of the source partition.
    _request: OwnedMutexGuard<()>,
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
    /// A lease of `member` in `slot` with no claim yet.
    pub(super) fn new(member: F::Member, slot: Object<Members<F>>, timeout: Duration) -> Self {
        Self {
            held: Some(Held {
                member,
                slot,
                claim: None,
                timeout,
            }),
        }
    }

    /// Adds the reservation and the request of the caller of the checkout.
    pub(super) fn claim(&mut self, reservation: Reservation, request: OwnedMutexGuard<()>) {
        if let Some(held) = &mut self.held {
            held.claim = Some(Claim {
                reservation,
                _request: request,
            });
        }
    }

    /// Sends `records` in the transaction. Returns the lease and the
    /// coordinates of each record, in the order of `records`.
    ///
    /// It enqueues every record in call order before it waits for a delivery.
    /// The idempotent producer keeps that order in each partition. It then
    /// waits for each delivery in call order. A failure marks the span of its
    /// record failed.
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
    pub(crate) async fn send<R: Outgoing>(
        mut self,
        records: &[R],
    ) -> Result<(Self, Vec<Coordinates>), Failed<F>> {
        match self.deliver(records).await {
            Ok(coordinates) => Ok((self, coordinates)),
            Err(error) => Err(Failed {
                error,
                lease: Box::new(self),
            }),
        }
    }

    /// Adds the capacity of `reservation` to the transaction. It never waits,
    /// because the reservation already holds its capacity. That capacity
    /// stays reserved until the transaction ends, by commit or by abort.
    pub(crate) fn join(&mut self, reservation: Reservation) {
        if let Some(claim) = self.held.as_mut().and_then(|held| held.claim.as_mut()) {
            claim.reservation.join(reservation);
        }
    }

    async fn deliver<R: Outgoing>(&mut self, records: &[R]) -> Result<Vec<Coordinates>, SendError> {
        let held = self
            .held
            .as_mut()
            .ok_or(SendError::Kafka(KafkaError::Canceled))?;
        held.claim
            .as_mut()
            .ok_or(SendError::Unreserved)?
            .reservation
            .consume(records)?;

        let mut deliveries = SmallVec::<[_; 1]>::with_capacity(records.len());
        for record in records {
            let span = record.send_span();
            match record.enqueue(&held.member, &span) {
                Ok(delivery) => deliveries.push((record.topic(), delivery, span)),
                Err(EnqueueError::Full(error) | EnqueueError::Failed(error)) => {
                    mark_failed(&span, &error);
                    return Err(error);
                }
            }
        }

        let mut coordinates = Vec::with_capacity(records.len());
        for (topic, delivery, span) in deliveries {
            let placed = cooperative(delivery)
                .await
                .and_then(|(partition, offset)| Coordinates::new(topic, partition, offset));
            match placed {
                Ok(placed) => coordinates.push(placed),
                Err(error) => {
                    mark_failed(&span, &error);
                    return Err(error);
                }
            }
        }
        Ok(coordinates)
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
    /// Aborts the transaction, as [`Lease::abort`] does.
    ///
    /// # Errors
    ///
    /// Returns [`TransactionError::Unresolved`] when the outcome is unknown.
    pub(crate) fn abort(self) -> impl Future<Output = Result<(), TransactionError>> + Send {
        self.lease.abort()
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
            claim,
            timeout,
        } = self;
        let result = resolve(&member, end, timeout);
        if matches!(result, Err(TransactionError::Unresolved(_))) {
            drop(member);
        } else {
            slot.put(member);
        }
        drop((slot, claim));
        result
    }
}

/// Ends the transaction of `member`.
///
/// It retries a retriable failure on the same member for up to `timeout`. A
/// commit that requires an abort aborts. Any other failure leaves the outcome
/// unknown.
fn resolve<M: Member>(member: &M, end: End, timeout: Duration) -> Result<(), TransactionError> {
    let ended = match end {
        End::Commit => retry(|| member.commit(), timeout),
        End::Abort => retry(|| member.abort(), timeout),
    };
    match (end, ended) {
        (_, Ok(())) => Ok(()),
        (End::Commit, Err(Failure::Abortable(error))) => match retry(|| member.abort(), timeout) {
            Ok(()) => Err(TransactionError::Aborted(error)),
            Err(failure) => Err(TransactionError::Unresolved(failure.into())),
        },
        (_, Err(failure)) => Err(TransactionError::Unresolved(failure.into())),
    }
}

/// Runs `op` until it succeeds, it fails without a retriable error, or
/// `timeout` passes. It retries at once: librdkafka returns a retriable error
/// of a commit or an abort only after its own wait.
fn retry<O: Fn() -> Result<(), Failure>>(op: O, timeout: Duration) -> Result<(), Failure> {
    let deadline = Instant::now() + timeout;
    loop {
        match op() {
            Err(Failure::Retriable(_)) if Instant::now() < deadline => {}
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
