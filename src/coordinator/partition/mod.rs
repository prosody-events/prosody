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
use crate::decision::Source;
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, DecisionWriter};
use crate::decision::{
    Decision, Destination, InvalidDecision, OverLimit, SegmentKey, check_destinations,
};
use crate::error::{ClassifyError, ErrorCategory};
use crate::producer::transaction::{Factory, Ownership, Requester, TransactionError, Transactions};
use crate::state::fanout::CollectionBudget;
use crate::state::retry::DURABILITY_RETRY_DELAY;
use crate::state::session::sealed::{DecisionRun, MarkerIdentity, Reload, StateLifecycle};
use crate::timers::duration::CompactDuration;
use batch::{Link, Outcome, Progress, Release};
use futures::future::try_join_all;
use join::{Open, Planned};
use smallvec::SmallVec;
use std::future::{Future, pending};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::{Mutex, OwnedMutexGuard, watch};
use tokio::time::sleep;
use tracing::{debug, error, warn};

mod batch;
mod error;
mod join;
#[cfg(test)]
mod probe;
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
/// **Invariant:** a later event of a key must wait for an abandoned event
/// of that key. The coordinator stops the partition before it returns a
/// `Terminal` prepare error or gives up a decision. A batch that releases
/// the slot lock without the writer also stops the partition. If shutdown
/// interrupts dedup or timer retirement, the batch task stops the partition
/// at the end of the batch.
///
/// The stop lasts until reassignment. Each new prepare fails before it
/// sends. The next call of `Recovering::recover` fails before admission.
/// The next owner recovers any decision before it admits events.
///
/// **Lock order:** a batch task takes the request lock of its lease, then
/// the slot lock.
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
    budget: CollectionBudget,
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
    #[cfg(test)]
    probe: probe::Probe,
    /// Whether the partition stopped. Nothing clears it. See [`Coordinator`].
    stopped: Arc<AtomicBool>,
    segment: SegmentKey,
    settings: Settings,
}

/// The writer of the segment row while no batch holds it.
struct Idle<S> {
    writer: DecisionWriter<S>,
    row: Row,
}

/// What the segment row holds while no batch holds its writer.
enum Row {
    /// Empty bytes: no batch needs recovery.
    Clear,
    /// The decision of a batch whose every member retired. The next decision
    /// replaces it, or the last batch task clears it.
    Retired(watch::Sender<Progress>),
}

impl Row {
    fn replaced(self) {
        if let Self::Retired(progress) = self {
            progress.send_replace(Progress::Ended);
        }
    }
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
    planned: Planned,
}

/// A member of a batch whose decision is durable.
pub(crate) struct Decided {
    link: Link,
    release: Release,
}

/// A member of a batch whose transaction committed.
pub(crate) struct Retiring {
    link: Link,
    release: Release,
}

/// The slot lock that a batch holds while it takes the writer. Its release
/// with an empty slot stops the partition.
struct Slot<S> {
    guard: OwnedMutexGuard<Option<Idle<S>>>,
    stopped: Arc<AtomicBool>,
}

impl<F: Factory, O, S> Clone for Coordinator<F, O, S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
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
                budget: CollectionBudget::shared(),
                owner,
                open: parking_lot::Mutex::new(None),
                batches: AtomicUsize::new(0),
                writer: Arc::new(Mutex::new(Some(Idle {
                    writer,
                    row: Row::Clear,
                }))),
                #[cfg(test)]
                probe: probe::Probe::default(),
                stopped: Arc::new(AtomicBool::new(false)),
                segment,
                settings,
            }),
        }
    }

    /// Whether the partition stopped. See [`Coordinator`].
    pub(crate) fn stopped(&self) -> bool {
        self.inner.stopped()
    }

    /// Joins a later batch after another member's failure released this
    /// member before its decision. The handler of the member does not run
    /// again. A `Transient` failure retries after a delay. Any other failure
    /// makes the member give up its decision, which stops the partition, and
    /// settle abandons the event.
    async fn rejoin(&self, sends: &Arc<Sends>, planned: Planned) -> Result<Link, Undecided> {
        loop {
            let joined = self
                .inner
                .join_until_sent(sends.clone(), planned, pending());
            let error = match joined.await {
                Ok(prepared) => return Ok(prepared.link),
                Err(error) => error,
            };
            match error.classify_error() {
                ErrorCategory::Transient => warn!(
                    segment = ?self.inner.segment,
                    %error,
                    "A transactional send cannot join a new batch after another send of its \
                     batch failed. Prosody retries every second."
                ),
                // The owner of the first cause of the stop logs it.
                ErrorCategory::Terminal if error.reports_stop() => {
                    debug!(
                        segment = ?self.inner.segment,
                        %error,
                        "A transactional send cannot join a new batch after another send of \
                         its batch failed, because the partition stopped. Prosody restores its \
                         keyed state. The event runs again after the partition is assigned again."
                    );
                    return Err(Undecided::Aborted);
                }
                ErrorCategory::Terminal | ErrorCategory::Permanent => {
                    error!(
                        segment = ?self.inner.segment,
                        %error,
                        "A transactional send failed when it joined a new batch after another \
                         send of its batch failed. Prosody restores its keyed state and abandons \
                         the event. The partition processes no more events in this assignment. \
                         The event runs again after the next assignment. Check the error, the \
                         destination topics and their access rights."
                    );
                    return Err(Undecided::Aborted);
                }
            }
            sleep(DURABILITY_RETRY_DELAY).await;
        }
    }

    /// Saves the decision of `prepared` in its batch, and joins later
    /// batches while other members' failures release it.
    async fn decide_in_batches<L>(
        &self,
        prepared: Prepared,
        session: &L,
        stage: &SessionStage<L>,
        completes: Completes<'_>,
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
            link.abort(sends).await;
            return Err(Undecided::Aborted);
        };
        // The prepare checked a run of this size, so the batch fits its
        // limits. A run of another size is a defect.
        if run.encoded_len() != planned.bytes() {
            link.abort(sends).await;
            error!(
                segment = ?self.inner.segment,
                "The decision of a transactional send does not match the decision that its \
                 prepare checked. This is a defect. Prosody aborts the send, restores its \
                 keyed state, and abandons the event. Report this defect."
            );
            return Err(Undecided::Aborted);
        }
        let release = match run.source {
            Source::Timer {
                reload: Some(Reload::Timer(_)),
                ..
            } => Release::Replaced,
            _ => Release::Retired,
        };
        loop {
            match link.decided(run).await {
                Outcome::Decided => return Ok(Decided { link, release }),
                Outcome::Undecided(undecided) => return Err(undecided),
                Outcome::Again(again) => run = again,
            }
            link = self.rejoin(&sends, planned).await?;
            if let Completes::Attempt(Some(limit)) = completes
                && !self.inner.can_rejoin(limit)
            {
                link.abort(sends).await;
                return Err(Undecided::Aborted);
            }
        }
    }
}

impl<F: Factory, O: Ownership, S> Inner<F, O, S> {
    /// Whether the client lost the partition.
    fn revoked(&self) -> bool {
        !self.owner.owned()
    }

    /// Whether the partition stopped. See [`Coordinator`].
    fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Checks that `topic` keeps its records for the recovery window, and
    /// records that it passed.
    async fn destination(&self, topic: Topic) -> Result<(), PartitionError> {
        let window = self.settings.window.into();
        self.transactions.verify(topic, window).await?;
        self.settings.destinations.insert(topic);
        Ok(())
    }

    /// Checks the decision before any reservation. Returns the verified
    /// destinations in order of first use. The held work already checked
    /// the records and topics of each call.
    async fn destinations(
        &self,
        records: &[Record],
        run: Planned,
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
        let check =
            |limit| Decision::check_planned(version, &destinations, run.bytes(), needed, limit);
        match run {
            Planned::Combined(_) => check(Limits::DEFAULT).map_err(InvalidDecision::from)?,
            Planned::Single(_) => check(*limits)
                .inspect_err(|over| {
                    error!(
                        segment = ?self.segment,
                        %over,
                        "The decision exceeds the call limit. Prosody retries the event before \
                         any send. Send fewer records or change fewer collections in one call."
                    );
                })
                .map_err(InvalidDecision::from)?,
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

    fn budget(&self) -> CollectionBudget {
        self.inner.budget.clone()
    }

    fn recovery_window(&self) -> CompactDuration {
        self.inner.settings.window
    }

    fn call_limit(&self) -> Option<Weight> {
        Some(self.inner.settings.limits.call().into())
    }

    fn prepare<'a, L: StateLifecycle>(
        &'a self,
        sends: Sends,
        session: &'a L,
        plan: Plan,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<Prepared, PartitionError>> + Send + 'a, Sends> {
        let planned = Planned::new(plan, session.planned_len(plan));
        Ok(async move {
            let prepared = self
                .inner
                .join_until_sent(Arc::new(sends), planned, cancel.on_cancel())
                .await
                .inspect_err(|error| {
                    if error.classify_error() == ErrorCategory::Terminal {
                        self.inner.stopped.store(true, Ordering::Release);
                    }
                })?;
            if cancel.should_cancel() {
                self.abort(prepared).await;
                return Err(PartitionError::Cancelled);
            }
            Ok(prepared)
        })
    }

    async fn abort(&self, prepared: Prepared) {
        prepared.link.abort(prepared.sends).await;
    }

    /// A member that gives up its decision stops the partition before its
    /// settle learns of it. See [`Coordinator`].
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
        let decided = self
            .decide_in_batches(prepared, session, stage, completes)
            .await;
        if matches!(decided, Err(Undecided::Aborted)) {
            self.inner.stopped.store(true, Ordering::Release);
        }
        decided
    }

    async fn commit(&self, publishable: Publishable<Decided>) -> Option<Retiring> {
        let Decided { link, release } = publishable.into_decided();
        link.committed().await.then_some(Retiring { link, release })
    }

    async fn retire(&self, committed: Retiring, _recorded: &Recorded) -> bool {
        let released = committed.link.retired(committed.release).await;
        if !released {
            self.inner.stopped.store(true, Ordering::Release);
        }
        released
    }
}

impl<S> Drop for Slot<S> {
    fn drop(&mut self) {
        if self.guard.is_none() {
            self.stopped.store(true, Ordering::Release);
        }
    }
}

/// Warns when Kafka did not confirm `aborted`, the abort of a transaction.
fn confirm(aborted: Result<(), TransactionError>) {
    if let Err(error) = aborted {
        warn!(
            %error,
            "Kafka did not confirm the abort of a transaction. Prosody discards the producer. \
             The transaction can stay open until the Kafka transaction timeout."
        );
    }
}
