//! The coordinator of transactional sends for one source partition.
//!
//! The handler of a selected input holds its sends. At the end of a successful
//! attempt, the leaf calls [`Transactional::prepare`]. It sends the records in
//! one Kafka transaction, beside the stage of keyed state. The transaction
//! stays open, and the session keeps it.
//!
//! The settle boundary then calls [`Transactional::publish`]. It saves the
//! decision, promotes each staged collection, and commits the transaction. A
//! `read_committed` reader can see a record only after every promotion of its
//! stage. The sources commit next, and [`Transactional::retire`] clears the
//! decision last.
//!
//! A transaction that does not reach the decision aborts. Its lease aborts
//! when it drops, so a reset, a restore, or an abandon needs no other step.
//! After the decision write starts, no handler call runs for the event again.
//! A failure then leaves the decision to recovery.

use crate::batch::{CancelSignal, Sends};
use crate::error::{ClassifyError, RetryAlert};
use crate::state::session::StageResult;
use crate::state::session::sealed::{MarkerIdentity, Persisted, StateLifecycle};
use std::convert::Infallible;
use std::error::Error;
use std::future::Future;

#[cfg(test)]
mod partition;
#[cfg(test)]
pub(crate) use partition::{Coordinator, PartitionError};

/// The end of a publish: the output of its record and the decided batch, or
/// the stage result that a publish with no decision returns for a restore.
pub type PublishResult<T, D, L> = Result<
    (T, D),
    Option<StageResult<<L as StateLifecycle>::Cell, <L as StateLifecycle>::Checks>>,
>;

/// The transactional sends of one source partition.
///
/// The state backend of a partition supplies it. `()` never sends
/// transactionally, so a partition without a selected input pays nothing.
/// One batch runs at a time on a partition: its prepare waits until the
/// transaction of the earlier batch ends.
pub trait Transactional: Clone + Send + Sync + 'static {
    /// An open transaction that delivered every record of one attempt.
    /// Dropping it aborts the transaction.
    type Prepared: Send + Sync + 'static;

    /// A batch whose decision is durable. Only [`Self::retire`] clears the
    /// decision. A dropped value keeps the decision for recovery, and the
    /// partition then decides no other batch.
    type Decided: Send + 'static;

    /// The failure of a prepare.
    type Error: ClassifyError + Error + Send + Sync + 'static;

    /// Whether the handlers of the source partition send transactionally.
    fn selected(&self) -> bool;

    /// Sends `sends` in a new transaction when the source partition sends
    /// transactionally. Returns `sends` when it does not.
    ///
    /// The future reserves capacity for the records, leases a producer, and
    /// waits for each delivery. It stops when `cancel` fires. A failed or
    /// stopped prepare aborts its transaction, so no part of it commits.
    ///
    /// # Errors
    ///
    /// The future returns [`Self::Error`] when the records do not fit, the
    /// lease fails, a record fails, or `cancel` stops it.
    fn prepare<'a>(
        &'a self,
        sends: Sends,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<Self::Prepared, Self::Error>> + Send + 'a, Sends>;

    /// Publishes the transaction `prepared` of the successful attempt of
    /// `session`, whose stage result is `stage`.
    ///
    /// It saves the decision first. It then promotes the stage, and it
    /// commits the transaction only after every promotion. `record` records
    /// the dedup ids. It starts as soon as a promotion finishes, beside the
    /// commit. After a clean stage, it starts only after the commit. Returns
    /// the output of `record` and the decided batch only when the commit and
    /// `record` both succeeded. The caller then commits the sources, and then
    /// calls [`Self::retire`].
    ///
    /// # Errors
    ///
    /// Returns `Err(Some(stage))` when the decision write cannot start. The
    /// transaction then aborts, and the caller restores the stage. Returns
    /// `Err(None)` when a step after the start of the decision write stops or
    /// fails. Recovery then owns the batch.
    fn publish<'a, L, R, F, T>(
        &'a self,
        prepared: Self::Prepared,
        session: &'a L,
        stage: StageResult<L::Cell, L::Checks>,
        record: R,
        alert: &'a RetryAlert,
        shutdown: impl Fn() -> bool + Copy + Send + Sync + 'a,
    ) -> impl Future<Output = PublishResult<T, Self::Decided, L>> + Send + 'a
    where
        L: StateLifecycle + MarkerIdentity,
        R: FnOnce(Persisted) -> F + Send + 'a,
        F: Future<Output = Option<T>> + Send + 'a,
        T: Send + 'a;

    /// Clears the decision of `decided`, after its sources committed. The
    /// partition can then decide its next batch.
    fn retire<'a>(
        &'a self,
        decided: Self::Decided,
        alert: &'a RetryAlert,
        shutdown: impl Fn() -> bool + Send + Sync + 'a,
    ) -> impl Future<Output = ()> + Send + 'a;
}

/// A source partition that never sends transactionally.
impl Transactional for () {
    type Decided = Infallible;
    type Error = Infallible;
    type Prepared = Infallible;

    fn selected(&self) -> bool {
        false
    }

    fn prepare<'a>(
        &'a self,
        sends: Sends,
        _cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<Infallible, Infallible>> + Send + 'a, Sends> {
        Err::<std::future::Pending<_>, _>(sends)
    }

    async fn publish<'a, L, R, F, T>(
        &'a self,
        prepared: Infallible,
        _session: &'a L,
        _stage: StageResult<L::Cell, L::Checks>,
        _record: R,
        _alert: &'a RetryAlert,
        _shutdown: impl Fn() -> bool + Copy + Send + Sync + 'a,
    ) -> PublishResult<T, Infallible, L>
    where
        L: StateLifecycle + MarkerIdentity,
        R: FnOnce(Persisted) -> F + Send + 'a,
        F: Future<Output = Option<T>> + Send + 'a,
        T: Send + 'a,
    {
        match prepared {}
    }

    async fn retire<'a>(
        &'a self,
        decided: Infallible,
        _alert: &'a RetryAlert,
        _shutdown: impl Fn() -> bool + Send + Sync + 'a,
    ) {
        match decided {}
    }
}
