//! The coordinator of one source partition, over the producer pool of its
//! client and the segment row of the partition.
//!
//! The coordinator completes the ready runs of several keys in one batch:
//! one Kafka transaction and one decision. Each call of [`Transactional`]
//! is the work of one member of a batch, that is one key run or one context
//! commit. The task of each batch takes the steps that run once for all its
//! members.

use super::{Completes, Destinations, Plan, Publishable, SessionStage, Transactional, Undecided};
use crate::Topic;
use crate::batch::{CancelSignal, Record, Sends, Weight};
use crate::consumer::middleware::Recorded;
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, DecisionWriter};
use crate::decision::{
    Decision, Destination, InvalidDecision, OverLimit, SegmentKey, check_destinations,
};
use crate::error::{ClassifyError, ErrorCategory};
use crate::producer::transaction::{Factory, Ownership, Requester, TransactionError, Transactions};
use crate::state::retry::DURABILITY_RETRY_DELAY;
use crate::state::session::sealed::{DecisionRun, MarkerIdentity, StateLifecycle};
use crate::timers::duration::CompactDuration;
use batch::{Link, Outcome};
use futures::future::try_join_all;
use join::Open;
use smallvec::SmallVec;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::select;
#[cfg(test)]
use tokio::sync::watch;
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::time::sleep;
use tracing::{debug, error, warn};

mod batch;
mod error;
mod join;
mod task;

use error::PartitionError;

/// The coordinator of the transactional sends of one source partition.
///
/// Clones share the partition's lease requests, its open batch and its
/// decision writer. The transactions of the partition run one at a time: a
/// batch begins only after the transaction of the earlier batch ended. A
/// batch can send while the earlier batch retires. It writes its decision
/// only after the earlier batch retired fully.
///
/// **Invariant:** the writer slot is empty only while a batch holds the
/// writer, or after a decided batch lost it: the batch released the slot
/// lock without putting the writer back. In the second case the partition
/// stops: each later prepare fails `Terminal` before it sends. Recovery
/// finishes the batch and fills the slot through [`Self::refill`].
///
/// **Lock order:** a batch task takes the request lock of its lease, then
/// the slot lock. A refill takes the refill lock, then a producer for its
/// resend, then the slot lock. It never holds the slot lock while it waits
/// for a producer. So a batch that holds the only producer and waits for
/// the slot finds it empty, aborts, and frees the producer.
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
    /// The batch that later members can join. The `join` module owns it.
    open: parking_lot::Mutex<Option<Open>>,
    /// The count of the batch tasks that run. A batch that retires while
    /// another task runs leaves its decision in the row for the next
    /// decision to replace.
    batches: AtomicUsize,
    /// The writer of the segment row. See [`Coordinator`].
    writer: Arc<Mutex<Option<Idle<S>>>>,
    /// The count of the prepares that joined a batch, for tests.
    #[cfg(test)]
    placed: watch::Sender<usize>,
    /// Whether a batch lost the writer. Only a holder of the slot lock changes
    /// it, so a clear flag shows a slot that is full or that a running batch
    /// holds.
    lost: Arc<AtomicBool>,
    /// Lets one refill run at a time. See [`Coordinator`] for the lock order.
    refills: Mutex<()>,
    segment: SegmentKey,
    settings: Settings,
}

/// The writer of the segment row while no batch holds it.
struct Idle<S> {
    writer: DecisionWriter<S>,
    row: Row,
}

/// What the segment row holds while no batch holds its writer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Row {
    /// Empty bytes: no batch needs recovery.
    Clear,
    /// The decision of a batch whose every member retired. The next decision
    /// replaces it, or the last batch task clears it.
    Retired,
}

/// The work of one member whose records arrived in the open transaction of
/// its batch.
pub(crate) struct Prepared {
    link: Link,
    /// The held sends. A member that another member's failure releases joins
    /// a later batch with them.
    sends: Arc<Sends>,
    /// The size of the run of the decision without its outputs, as the
    /// prepare checked it.
    planned: usize,
}

/// A member of a batch whose decision is durable.
pub(crate) struct Decided {
    link: Link,
}

/// A member of a batch whose transaction committed.
pub(crate) struct Retiring {
    link: Link,
}

/// The slot lock that a batch holds while it takes the writer. Its release
/// with an empty slot marks the writer lost, so the next refill recovers.
struct Slot<S> {
    guard: OwnedMutexGuard<Option<Idle<S>>>,
    lost: Arc<AtomicBool>,
}

impl<F: Factory, O, S> Clone for Coordinator<F, O, S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<F: Factory, O, S> Coordinator<F, O, S> {
    /// The transactional producers of the client, for tests.
    #[cfg(test)]
    pub(crate) fn transactions(&self) -> &Arc<Transactions<F>> {
        &self.inner.transactions
    }

    /// Waits until `members` prepares joined a batch, for tests. Returns
    /// `false` if the count can no longer change.
    #[cfg(test)]
    pub(crate) async fn placed(&self, members: usize) -> bool {
        let mut placed = self.inner.placed.subscribe();
        placed.wait_for(|placed| *placed >= members).await.is_ok()
    }

    /// Fills the writer slot that a batch lost with the writer that `recover`
    /// returns.
    ///
    /// Unless a batch lost the writer, the call costs one atomic load, with
    /// no lock and no I/O. A running batch that holds the writer does not
    /// make it wait. After a loss, refills run one at a time, and `recover`
    /// must finish the batch that lost the writer. The call takes the slot
    /// lock only to put the writer back, as [`Coordinator`] orders the locks.
    /// A decide that waits for the slot meanwhile finds it empty and aborts.
    ///
    /// # Errors
    ///
    /// Returns the error of `recover`. The writer then stays lost.
    pub(crate) async fn refill<E, Fut>(&self, recover: impl FnOnce() -> Fut) -> Result<(), E>
    where
        Fut: Future<Output = Result<DecisionWriter<S>, E>>,
    {
        let lost = || self.inner.lost.load(Ordering::Acquire);
        if !lost() {
            return Ok(());
        }
        let _refill = self.inner.refills.lock().await;
        // An earlier refill can have filled the slot while this one waited.
        if !lost() {
            return Ok(());
        }
        let writer = recover().await?;
        let mut slot = self.inner.writer.lock().await;
        *slot = Some(Idle {
            writer,
            row: Row::Clear,
        });
        self.inner.lost.store(false, Ordering::Release);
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
                open: parking_lot::Mutex::new(None),
                batches: AtomicUsize::new(0),
                writer: Arc::new(Mutex::new(Some(Idle {
                    writer,
                    row: Row::Clear,
                }))),
                #[cfg(test)]
                placed: watch::channel(0).0,
                lost: Arc::new(AtomicBool::new(false)),
                refills: Mutex::new(()),
                segment,
                settings,
            }),
        }
    }

    /// Joins batches with `sends`, whose run takes `planned` bytes before
    /// its outputs, until a batch delivers them.
    async fn join_until_sent(
        &self,
        sends: &Arc<Sends>,
        planned: usize,
    ) -> Result<Link, PartitionError> {
        loop {
            if let Some(link) = self.inner.join(sends, planned).await? {
                return Ok(link);
            }
        }
    }

    /// Joins a later batch after another member's failure released this
    /// member before its decision. The handler of the member does not run
    /// again. A `Transient` failure retries after a delay. Any other failure
    /// makes the member give up its decision, and settle abandons the event.
    async fn rejoin(&self, sends: &Arc<Sends>, planned: usize) -> Result<Link, Undecided> {
        loop {
            let error = match self.join_until_sent(sends, planned).await {
                Ok(link) => return Ok(link),
                Err(error) => error,
            };
            match error.classify_error() {
                ErrorCategory::Transient => warn!(
                    segment = ?self.inner.segment,
                    %error,
                    "A transactional send cannot join a new batch after another send of its \
                     batch failed. Prosody retries every second."
                ),
                // The client lost the partition or closed.
                ErrorCategory::Terminal => {
                    debug!(
                        segment = ?self.inner.segment,
                        %error,
                        "A transactional send cannot join a new batch after another send of \
                         its batch failed, because the partition stopped. Prosody restores its \
                         keyed state. The event runs again after the partition is assigned again."
                    );
                    return Err(Undecided::Aborted);
                }
                ErrorCategory::Permanent => {
                    error!(
                        segment = ?self.inner.segment,
                        %error,
                        "A transactional send failed permanently when it joined a new batch \
                         after another send of its batch failed. Prosody restores its keyed state \
                         and abandons the event. The event runs again only after the partition is \
                         assigned again. Check the destination topics and their access rights."
                    );
                    return Err(Undecided::Aborted);
                }
            }
            sleep(DURABILITY_RETRY_DELAY).await;
        }
    }
}

impl<F: Factory, O: Ownership, S> Inner<F, O, S> {
    /// Whether the client lost the partition.
    fn revoked(&self) -> bool {
        !self.owner.owned()
    }

    /// Whether a decided batch lost the writer. A held writer belongs to a
    /// running batch, so the partition still runs.
    fn stopped(&self) -> bool {
        self.lost.load(Ordering::Acquire)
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
    /// Checks the limits of the decision of the records with a run of `run`
    /// bytes before its outputs, then each destination. A decision over a
    /// limit or an unsafe destination fails before any capacity is reserved.
    ///
    /// The held work refuses each send over the call limit of records or of
    /// topics, so a prepare over either is a defect. Only the key, the dedup
    /// ids and the collection names can make a valid call exceed a limit.
    async fn destinations(
        &self,
        records: &[Record],
        run: usize,
    ) -> Result<SmallVec<[Destination; 4]>, PartitionError> {
        let mut destinations: SmallVec<[Destination; 4]> = SmallVec::new();
        for record in records {
            let destination = Destination { name: record.topic };
            if !destinations.contains(&destination) {
                destinations.push(destination);
            }
        }
        let Settings {
            version, limits, ..
        } = &self.settings;
        let (needed, limit) = (records.len(), limits.call().records);
        let checked = if needed > limit {
            Err(InvalidDecision::from(OverLimit { needed, limit }))
        } else {
            check_destinations(destinations.len())
        };
        if let Err(invalid) = checked {
            error!(
                segment = ?self.segment,
                %invalid,
                "A transactional send reached its prepare over a limit that each send checks \
                 first. This is a defect. Prosody abandons the event. Report this defect."
            );
            return Err(PartitionError::Unchecked(invalid));
        }
        Decision::check_planned(version, &destinations, run, records.len(), *limits)
            .inspect_err(|over| {
                error!(
                    segment = ?self.segment,
                    %over,
                    "The batch decision of a transactional send is larger than the call limit \
                     of the client allows. Prosody refuses the send before any record goes to \
                     Kafka, and retries the event. Raise the call limit, or send fewer records \
                     or change fewer collections in one call or run."
                );
            })
            .map_err(InvalidDecision::from)?;

        // A verified topic costs no I/O, and the checks of the others run
        // together.
        let verified = &self.settings.destinations;
        let checks = (destinations.iter())
            .filter(|destination| !verified.verified(destination.name))
            .map(|destination| self.destination(destination.name));
        try_join_all(checks).await?;
        Ok(destinations)
    }
}

impl<F, O, S> Transactional for Coordinator<F, O, S>
where
    F: Factory,
    O: Ownership + Clone + 'static,
    S: DecisionStore,
{
    type Committed = Retiring;
    type Decided = Decided;
    type Error = PartitionError;
    type Prepared = Prepared;

    fn call_limit(&self) -> Option<Weight> {
        let call = self.inner.settings.limits.call();
        Some(Weight {
            records: call.records,
            bytes: call.bytes,
        })
    }

    fn prepare<'a, L: StateLifecycle>(
        &'a self,
        sends: Sends,
        session: &'a L,
        plan: Plan,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<Prepared, PartitionError>> + Send + 'a, Sends> {
        let planned = session.planned_len(plan);
        Ok(async move {
            let sends = Arc::new(sends);
            // `cancel` stops the wait of the member. A batch whose member left
            // after the freeze aborts its transaction.
            let link = select! {
                biased;
                () = cancel.on_cancel() => return Err(PartitionError::Cancelled),
                link = self.join_until_sent(&sends, planned) => link?,
            };
            if cancel.should_cancel() {
                link.abort().await;
                return Err(PartitionError::Cancelled);
            }
            Ok(Prepared {
                link,
                sends,
                planned,
            })
        })
    }

    async fn abort(&self, prepared: Prepared) {
        prepared.link.abort().await;
    }

    async fn decide<'a, L>(
        &'a self,
        prepared: Prepared,
        session: &'a L,
        stage: &'a SessionStage<L>,
        completes: Completes<'a>,
    ) -> Result<Decided, Undecided>
    where
        L: StateLifecycle + MarkerIdentity,
    {
        let Prepared {
            mut link,
            sends,
            planned,
        } = prepared;
        let Some(DecisionRun(mut run)) = session.decision_run(stage, completes) else {
            link.abort().await;
            return Err(Undecided::Aborted);
        };
        // The prepare checked a run of this size, so the batch fits its
        // limits. A run of another size is a defect.
        if run.encoded_len() != planned {
            link.abort().await;
            error!(
                segment = ?self.inner.segment,
                "The decision of a transactional send does not match the decision that its \
                 prepare checked. This is a defect. Prosody aborts the send, restores its \
                 keyed state, and abandons the event. Report this defect."
            );
            return Err(Undecided::Aborted);
        }
        loop {
            match link.decided(run).await {
                Outcome::Decided => return Ok(Decided { link }),
                Outcome::Undecided(undecided) => return Err(undecided),
                Outcome::Again(again) => run = again,
            }
            link = self.rejoin(&sends, planned).await?;
        }
    }

    async fn commit(&self, publishable: Publishable<Decided>) -> Option<Retiring> {
        let Decided { link } = publishable.into_decided();
        link.committed().await.then_some(Retiring { link })
    }

    async fn retire(&self, committed: Retiring, _recorded: &Recorded) {
        committed.link.retired().await;
    }
}

impl<S> Drop for Slot<S> {
    fn drop(&mut self) {
        if self.guard.is_none() {
            self.lost.store(true, Ordering::Release);
        }
    }
}

/// Warns when Kafka did not confirm `aborted`, the abort of a transaction.
fn confirm(aborted: Result<(), TransactionError>) {
    if let Err(error) = aborted {
        warn!(
            %error,
            "Kafka did not confirm the abort of a transaction. Prosody discards the producer, and \
             the next transaction of its transactional ID fences the open one. No record of the \
             transaction becomes visible."
        );
    }
}
