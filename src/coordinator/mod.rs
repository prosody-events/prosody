//! The coordinator of transactional sends for one source partition.
//!
//! The handler of a selected input holds its sends. At the end of a successful
//! attempt or at a whole context commit, the leaf calls
//! [`Transactional::prepare`]. It sends the records in one Kafka transaction,
//! beside the stage of keyed state. The session keeps the open transaction
//! until the attempt or the commit ends.
//!
//! Two callers publish the transaction: the settle boundary for a final
//! success, and a whole context commit. Both use this order:
//!
//! 1. [`Transactional::decide`] saves the decision of the batch.
//! 2. The caller promotes each staged collection. [`decide_and_promote`] runs
//!    the first two steps for both callers. Only it makes the [`Publishable`]
//!    batch that the commit takes.
//! 3. [`Transactional::commit`] commits the transaction. The dedup records of
//!    the completed calls are written beside it for a promoted stage, and after
//!    it for a clean stage.
//! 4. Settle retires the fired timer after Kafka and the dedup records succeed.
//!    A context commit leaves its current event eligible.
//! 5. [`Transactional::retire`] retires the run from its batch. It takes the
//!    [`Recorded`] proof of the dedup records.
//! 6. Settle commits the offsets and releases the source guards.
//!
//! One batch holds the runs of several keys of the partition. Each caller
//! takes these steps for its own run, and the batch takes each shared step
//! once: one Kafka transaction, one decision write and one commit. A
//! `read_committed` reader can see a record only after every promotion of
//! every run of its batch. Every other end of the attempt calls
//! [`Transactional::abort`] and waits for it. After the decision write starts,
//! no handler call runs for the event again. A failure then leaves the decision
//! to recovery. The partition then processes no more events in this
//! assignment. The next owner recovers the batch before its first admission.

use crate::batch::{CancelSignal, EarlierCalls, Sends, Weight};
use crate::consumer::middleware::Recorded;
use crate::error::ClassifyError;
use crate::state::fanout::CollectionBudget;
use crate::state::session::StageResult;
use crate::state::session::sealed::{MarkerIdentity, StateLifecycle};
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use std::convert::Infallible;
use std::error::Error;
use std::future::{Future, Pending, pending};

mod destinations;
mod partition;
mod publish;
pub(crate) use destinations::{DestinationError, Destinations, describe};
pub(crate) use partition::{Coordinator, Settings};
pub(crate) use publish::{Publishable, Unpublished, decide_and_promote};

/// The stage result of the session `L`.
pub type SessionStage<L> = StageResult<<L as StateLifecycle>::Cell, <L as StateLifecycle>::Checks>;

/// A decide that made no decision durable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Undecided {
    /// The decision write did not start, and the transaction aborted. The
    /// caller restores the stage.
    Aborted,
    /// The decision write started, and the loss of the partition stopped it.
    /// Recovery owns the batch.
    Lost,
}

/// The calls that a flush completes. A decision names them as the sources
/// that recovery may retire.
#[derive(Clone, Copy)]
pub enum Completes<'a> {
    /// The end of an attempt completes its event and the later messages of
    /// its run. A deferred timer sets the latest time when it can rejoin.
    Attempt(Option<CompactDateTime>),
    /// A context commit completes only the earlier calls of a run, never the
    /// current event. `None` when no earlier call completed.
    Commit(Option<&'a EarlierCalls>),
}

/// The calls that the transaction of a flush completes. The prepare sizes
/// the decision of the transaction from them, before any send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Plan {
    /// The end of an attempt completes its event and `later` messages of its
    /// run.
    Attempt {
        /// The count of the later messages of the run.
        later: usize,
    },
    /// A whole context commit completes the `calls` calls of a run that
    /// returned before it. The count is zero outside a run and in its first
    /// call.
    Commit {
        /// The count of the calls that returned.
        calls: usize,
    },
}

/// The transactional sends of one source partition.
///
/// The state backend of a partition supplies it. `()` never sends
/// transactionally, so a partition without a selected input pays nothing.
/// The prepares of several keys can share one batch. The transactions of a
/// partition run one at a time, and a decision waits until the earlier
/// batch retired.
pub trait Transactional: Clone + Send + Sync + 'static {
    /// An open transaction that delivered every record of one attempt, with
    /// the recovery deadline of its batch. Only [`Self::decide`] and
    /// [`Self::abort`] take it. Dropping it only schedules an abort, so each
    /// end of an attempt awaits [`Self::abort`] instead.
    type Prepared: Send + Sync + 'static;

    /// A batch whose decision is durable and whose transaction is open.
    /// Dropping it schedules an abort and keeps the decision for recovery.
    /// The partition then stops: each later prepare fails `Terminal`, and the
    /// next owner finishes the batch.
    type Decided: Send + 'static;

    /// A decided batch whose transaction committed. Only [`Self::commit`]
    /// makes it. Dropping it keeps the decision, as [`Self::Decided`] does.
    type Committed: Send + 'static;

    /// The failure of a prepare.
    type Error: ClassifyError + Error + Send + Sync + 'static;

    /// Minimum coverage for a deferred delivery with a pending decision.
    fn recovery_window(&self) -> CompactDuration;

    /// The collection work that all keys of this partition share.
    fn budget(&self) -> CollectionBudget;

    /// The records and bytes that one handler call of the source partition
    /// can hold. `None` when its handlers do not send transactionally.
    fn call_limit(&self) -> Option<Weight>;

    /// Whether the handlers of the source partition send transactionally.
    fn selected(&self) -> bool {
        self.call_limit().is_some()
    }

    /// Sends `sends` of `session` in a new transaction when the source
    /// partition sends transactionally. Returns `sends` when it does not.
    /// The transaction completes the calls of `plan`.
    ///
    /// The future first sizes the decision of the transaction. It then
    /// reserves capacity for the records and leases a producer. It reads the
    /// clock for the recovery deadline before the first enqueue, and then
    /// waits for each delivery. Before the batch freezes, cancellation
    /// returns the reservation immediately. After the freeze, a cancelled
    /// prepare waits for the transaction to abort before it returns.
    ///
    /// # Errors
    ///
    /// The future returns [`Self::Error`] when the partition stopped, the
    /// decision breaks a batch limit, the records do not fit, the lease
    /// fails, a record fails, or `cancel` stops it. The first three fail
    /// before any send.
    fn prepare<'a, L: StateLifecycle>(
        &'a self,
        sends: Sends,
        session: &'a L,
        plan: Plan,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<Self::Prepared, Self::Error>> + Send + 'a, Sends>;

    /// Aborts the transaction of `prepared`, and waits until Kafka confirms
    /// the abort or the producer is discarded.
    fn abort(&self, prepared: Self::Prepared) -> impl Future<Output = ()> + Send + '_;

    /// Aborts `prepared`, if any, and waits as [`Self::abort`] does.
    fn abort_open(&self, prepared: Option<Self::Prepared>) -> impl Future<Output = ()> + Send + '_ {
        async move {
            if let Some(prepared) = prepared {
                self.abort(prepared).await;
            }
        }
    }

    /// Saves the decision of `prepared`, a transaction of `session` whose
    /// stage result is `stage`. The decision names the calls of `completes`.
    /// The caller keeps the stage, and promotes or restores it by the result.
    /// The write retries until it succeeds or the client loses the partition.
    ///
    /// # Errors
    ///
    /// Returns [`Undecided`] when no decision became durable.
    fn decide<'a, L>(
        &'a self,
        prepared: Self::Prepared,
        session: &'a L,
        stage: &'a SessionStage<L>,
        completes: Completes<'a>,
    ) -> impl Future<Output = Result<Self::Decided, Undecided>> + Send + 'a
    where
        L: StateLifecycle + MarkerIdentity;

    /// Commits the transaction of `publishable`, a decided batch whose
    /// promotions finished. The batch commits once, after every run of the
    /// batch promoted. Returns `None` when Kafka did not commit. Recovery
    /// then owns the batch.
    fn commit(
        &self,
        publishable: Publishable<Self::Decided>,
    ) -> impl Future<Output = Option<Self::Committed>> + Send + '_;

    /// Retires the run of `committed` after any timer retirement and before
    /// offset commit. `recorded` proves each required dedup write succeeded.
    /// It waits until every run of the batch retired. The partition
    /// can then decide its next batch, whose decision replaces this one. When
    /// no later batch runs, the decision clears. The write retries until it
    /// succeeds or the client loses the partition. A deferred timer waits
    /// for that write. A lost confirmation returns false.
    fn retire<'a>(
        &'a self,
        committed: Self::Committed,
        recorded: &'a Recorded,
    ) -> impl Future<Output = bool> + Send + 'a;
}

/// A source partition that never sends transactionally. It never prepares, so
/// no method that takes a transaction or a batch can run.
impl Transactional for () {
    type Committed = Infallible;
    type Decided = Infallible;
    type Error = Infallible;
    type Prepared = Infallible;

    fn budget(&self) -> CollectionBudget {
        CollectionBudget::default()
    }

    fn recovery_window(&self) -> CompactDuration {
        CompactDuration::MIN
    }

    fn call_limit(&self) -> Option<Weight> {
        None
    }

    fn prepare<'a, L: StateLifecycle>(
        &'a self,
        sends: Sends,
        _session: &'a L,
        _plan: Plan,
        _cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<Infallible, Infallible>> + Send + 'a, Sends> {
        Err::<Pending<_>, _>(sends)
    }

    fn abort(&self, _prepared: Infallible) -> impl Future<Output = ()> + Send + '_ {
        pending()
    }

    fn decide<'a, L>(
        &'a self,
        _prepared: Infallible,
        _session: &'a L,
        _stage: &'a SessionStage<L>,
        _completes: Completes<'a>,
    ) -> impl Future<Output = Result<Infallible, Undecided>> + Send + 'a
    where
        L: StateLifecycle + MarkerIdentity,
    {
        pending()
    }

    fn commit(
        &self,
        _publishable: Publishable<Infallible>,
    ) -> impl Future<Output = Option<Infallible>> + Send + '_ {
        pending()
    }

    fn retire<'a>(
        &'a self,
        _committed: Infallible,
        _recorded: &'a Recorded,
    ) -> impl Future<Output = bool> + Send + 'a {
        pending()
    }
}
