//! One batch of a source partition: the members that share its Kafka
//! transaction and its decision.
//!
//! A member is the held sends of one key run or of one context commit. Each
//! member reports its steps in its own entry. The task of the batch reports
//! the progress of the batch to every member.

use super::error::PartitionError;
use crate::batch::Sends;
use crate::coordinator::Undecided;
use crate::decision::Run;
use crate::producer::transaction::Reservation;
use parking_lot::Mutex;
use smallvec::{SmallVec, smallvec};
use std::sync::{Arc, Weak};
use tokio::sync::{Notify, watch};

/// The members that a batch holds without a heap allocation.
pub(super) const INLINE: usize = 4;

/// A member of a frozen batch: its index and its record count.
pub(super) type Member = (usize, usize);

/// The state that the task of a batch shares with its members.
pub(super) struct Batch {
    entries: Mutex<SmallVec<[Entry; INLINE]>>,
    /// Wakes the task after a member reports a step. The task is the only
    /// waiter, so a report before its wait keeps one permit.
    pub(super) changed: Notify,
    /// The writer retains the sender until the next decision or clear.
    progress: watch::Receiver<Progress>,
}

/// What one member reports, and what the task gives back to it.
pub(super) struct Entry {
    /// The member owns its sends until the decision rules out another join.
    /// The batch borrows them only for the send, never for retirement.
    pub(super) sends: Weak<Sends>,
    /// The capacity of the records, until the task joins it to the lease.
    pub(super) reservation: Option<Reservation>,
    /// The run of the decision of the member, without its outputs. The
    /// member sets it when it decides.
    pub(super) run: Option<Run>,
    /// The last step that the member reported.
    pub(super) step: Step,
    /// Whether the member left the batch: it aborted or dropped its handle.
    pub(super) left: bool,
    /// Why the batch released the member before its decision.
    pub(super) end: Option<End>,
}

/// A step of a member, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Step {
    Joined,
    Decided,
    Promoted,
    Retired,
}

/// Why a batch released a member before its decision.
#[derive(Clone)]
pub(super) enum End {
    /// Another member failed. The member joins a later batch with the same
    /// sends, and its handler does not run again.
    Again,
    /// The batch failed before every record arrived, for this member.
    Failed(Arc<PartitionError>),
    /// The batch made no durable decision.
    Undecided(Undecided),
}

/// The progress of a batch, as its members see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Progress {
    /// Members join. The batch waits for its lease.
    Open,
    /// Every record of every member arrived.
    Sent,
    /// The batch ended before its decision. Each member reads its end.
    Undone,
    /// The decision is durable.
    Decided,
    /// Kafka committed the transaction.
    Committed,
    /// Kafka did not commit, or a member left after the decision. Recovery
    /// owns the batch.
    Stopped,
    /// The members retired. The decision still occupies the row.
    Retained,
    /// The writer confirmed the next decision or clear.
    Ended,
}

/// A deferred timer must keep its retry proof until the old decision goes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Release {
    Retired,
    Replaced,
}

/// The place of one member in its batch. The batch only appends entries,
/// so the index stays valid until the link drops.
pub(super) struct Link {
    batch: Arc<Batch>,
    index: usize,
}

/// How the decision of a batch ended for one member.
pub(super) enum Outcome {
    /// The decision of the batch holds the run of the member.
    Decided,
    /// Another member failed. The member joins a later batch with its run.
    Again(Run),
    /// The batch made no durable decision.
    Undecided(Undecided),
}

impl Entry {
    /// The entry of a member that joins with `sends` and `reservation`.
    pub(super) fn new(sends: &Arc<Sends>, reservation: Reservation) -> Self {
        Self {
            sends: Arc::downgrade(sends),
            reservation: Some(reservation),
            run: None,
            step: Step::Joined,
            left: false,
            end: None,
        }
    }
}

impl Batch {
    /// A batch whose first member is `entry`, and the sender of its
    /// progress for its task.
    pub(super) fn new(entry: Entry) -> (Arc<Self>, watch::Sender<Progress>) {
        let (sender, progress) = watch::channel(Progress::Open);
        let batch = Arc::new(Self {
            entries: Mutex::new(smallvec![entry]),
            changed: Notify::new(),
            progress,
        });
        (batch, sender)
    }

    /// Adds `entry`, and returns its index.
    pub(super) fn add(&self, entry: Entry) -> usize {
        let mut entries = self.entries.lock();
        entries.push(entry);
        entries.len() - 1
    }

    /// Runs `f` on the entries.
    pub(super) fn with<R>(&self, f: impl FnOnce(&mut SmallVec<[Entry; INLINE]>) -> R) -> R {
        f(&mut self.entries.lock())
    }

    /// Waits until each member of `members` reported `step`, or one of them
    /// left. Returns `false` when one left.
    pub(super) async fn gather(&self, members: &[Member], step: Step) -> bool {
        loop {
            let reached = self.with(|entries| {
                let mut all = true;
                for &(at, _) in members {
                    match entries.get(at) {
                        Some(entry) if !entry.left => all &= entry.step >= step,
                        _ => return Some(false),
                    }
                }
                all.then_some(true)
            });
            if let Some(reached) = reached {
                return reached;
            }
            self.changed.notified().await;
        }
    }

    /// A member can still leave while the previous batch retires.
    pub(super) async fn departed(&self, members: &[Member]) {
        while !self.with(|entries| departed(entries, members)) {
            self.changed.notified().await;
        }
    }

    /// Ends the batch before its decision, and sends it to `progress`. Each
    /// member of `members` that did not leave gets the end that `end` gives
    /// its index.
    pub(super) fn release(
        &self,
        progress: &watch::Sender<Progress>,
        members: &[Member],
        mut end: impl FnMut(usize) -> End,
    ) {
        self.with(|entries| {
            for &(at, _) in members {
                if let Some(entry) = entries.get_mut(at).filter(|entry| !entry.left) {
                    entry.end = Some(end(at));
                }
            }
        });
        progress.send_replace(Progress::Undone);
    }
}

impl Link {
    /// The place of member `index` of `batch`.
    pub(super) fn new(batch: Arc<Batch>, index: usize) -> Self {
        Self { batch, index }
    }

    /// Applies `report` to the entry of the member, and wakes the task.
    fn report<R>(&self, report: impl FnOnce(&mut Entry) -> R) -> R {
        let result = self.batch.with(|entries| report(&mut entries[self.index]));
        self.batch.changed.notify_one();
        result
    }

    /// Waits until the progress of the batch passes `passed`. Returns `None`
    /// when the task ended without it.
    async fn wait(&self, passed: impl Fn(Progress) -> bool) -> Option<Progress> {
        let mut progress = self.batch.progress.clone();
        let reached =
            (progress.wait_for(|progress| passed(*progress)).await).map(|progress| *progress);
        reached.ok()
    }

    /// Takes the end that the batch gave the member.
    fn end(&self) -> Option<End> {
        (self.batch).with(|entries| entries.get_mut(self.index)?.end.take())
    }

    /// Waits until every record of the batch arrived. Returns `false` when
    /// the member must join a later batch.
    ///
    /// # Errors
    ///
    /// Returns the failure of the batch for this member.
    pub(super) async fn sent(&self) -> Result<bool, PartitionError> {
        let progress = self.wait(|progress| progress != Progress::Open).await;
        match (progress, self.end()) {
            (_, Some(End::Again)) => Ok(false),
            (_, Some(End::Failed(error))) => Err(PartitionError::Shared(error)),
            (Some(_), None) => Ok(true),
            (None, _) | (_, Some(End::Undecided(_))) => Err(PartitionError::Stopped),
        }
    }

    /// Reports the run of the member, and waits until the batch decided.
    pub(super) async fn decided(&self, run: Run) -> Outcome {
        self.report(|entry| {
            entry.run = Some(run);
            entry.step = Step::Decided;
        });
        let undecided = |progress: Progress| matches!(progress, Progress::Open | Progress::Sent);
        let progress = self.wait(|progress| !undecided(progress)).await;
        match (progress, self.end()) {
            (_, Some(End::Again)) => {
                let run = (self.batch).with(|entries| entries.get_mut(self.index)?.run.take());
                run.map_or(Outcome::Undecided(Undecided::Aborted), Outcome::Again)
            }
            (_, Some(End::Undecided(undecided))) => Outcome::Undecided(undecided),
            (_, Some(End::Failed(_))) => Outcome::Undecided(Undecided::Aborted),
            (Some(_), None) => Outcome::Decided,
            (None, None) => Outcome::Undecided(Undecided::Lost),
        }
    }

    /// Reports that the member promoted its stage, and waits for the Kafka
    /// commit of the batch. Returns whether Kafka committed.
    pub(super) async fn committed(&self) -> bool {
        self.report(|entry| entry.step = Step::Promoted);
        let ended = |progress: Progress| {
            matches!(
                progress,
                Progress::Committed | Progress::Stopped | Progress::Retained | Progress::Ended
            )
        };
        self.wait(ended).await == Some(Progress::Committed)
    }

    /// Reports that the member recorded its dedup IDs and retired any fired
    /// timer. Only the member waits. The batch task must return the writer.
    pub(super) async fn retired(&self, release: Release) -> bool {
        self.report(|entry| entry.step = Step::Retired);
        self.wait(|progress| {
            progress == Progress::Ended
                || (release == Release::Retired && progress == Progress::Retained)
        })
        .await
        .is_some()
    }

    /// Leave under the same lock that freezes the batch. Only a frozen
    /// member has already given its reservation to the transaction.
    fn leave(&self) -> bool {
        self.report(|entry| {
            entry.left |= entry.step != Step::Retired;
            entry.reservation.take().is_none()
        })
    }

    /// Before the freeze, return capacity immediately. After the freeze,
    /// wait for the transaction to abort before the handler can run again.
    pub(super) async fn abort(&self, sends: Arc<Sends>) {
        let frozen = self.leave();
        drop(sends);
        if frozen {
            self.wait(|progress| !matches!(progress, Progress::Open | Progress::Sent))
                .await;
        }
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.leave();
    }
}

/// Whether the frozen batch lost a member.
pub(super) fn departed(entries: &[Entry], members: &[Member]) -> bool {
    members.iter().any(|&(index, _)| entries[index].left)
}
