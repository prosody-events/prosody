//! Mergers: one flush for the objects of several keys.
//!
//! Each definition whose batch implements [`Merge`] and has a linger gets one
//! merger and one merge task. In phase 1, the object of an attempt joins the
//! merger instead of running its own steps.
//!
//! The merge task collects the objects of attempts on other keys. It merges
//! them into one group object while the sum of their sizes stays within the
//! limit of the definition. It then runs the phases of the group, as [`group`]
//! describes. Each member follows the protocol of [`member`], and gets its
//! object back with the result of the group.
//!
//! The merger holds objects and returns only answers and objects. It has no
//! access to a handler, so a failed group never fails or reprocesses another
//! key.

mod group;
mod member;
mod task;

pub(crate) use member::{Approved, Exit, PreparedMember};

use group::Reply;
use member::Report;

use super::method::{Scope, end_object};
use super::set::Kind;
use super::table::{BatchRegistration, Table};
use super::{Batch, MemberSize, Merge};
use crate::consumer::startup::FlushBudget;
use futures::future::join_all;
use opentelemetry::trace::SpanContext;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::mem::take;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tokio_util::sync::CancellationToken;
use tracing::error;

/// The merger of one definition.
///
/// Every member wait ends, because the merger answers it. On every exit,
/// including a panic or an abort, the merge task answers each member that it
/// holds and wakes the attempt of each member. A closed merger gives each
/// object back to its member.
pub(crate) struct Merger<B> {
    /// The longest wait of a member for other members.
    linger: Duration,
    /// The time that a group has beyond the linger.
    limit: FlushBudget,
    /// Whether the mock mode runs the group failure path on each group.
    mock: bool,
    /// The subscription, which counts the free member places.
    subscription: Arc<BatchRegistration>,
    /// Fires when the subscription closes its mergers.
    close: CancellationToken,
    members: Mutex<Members<B>>,
    /// Wakes the merge task.
    wake_task: Notify,
    /// Wakes the attempt of each member.
    wake_members: Box<[Notify]>,
    /// Whether a group of this merger failed before.
    failed_before: AtomicBool,
}

/// The member records of a merger, and the queue of members that wait for the
/// next group.
///
/// A merger has one record for each member place. The mutex never crosses an
/// await, and only Prosody's own tasks take it. No batch method runs under it,
/// because a method of a language client's object can wait for the client's
/// runtime. The mutex never nests with the mutex of an attempt gate.
struct Members<B> {
    records: Box<[Member<B>]>,
    /// The indexes of the free records.
    free: Vec<usize>,
    /// The indexes of the members that wait for the next group and that no
    /// group holds, with their sizes, in join order. While no group runs, only
    /// the merge task takes a member out.
    queue: VecDeque<(usize, MemberSize)>,
    /// The indexes of the members whose objects the group of the merge task
    /// merged, with their sizes, in join order. Each joined before every
    /// queued member. Only a merge adds a member, so the group holds the work
    /// of each grouped member. It is empty while the merge task holds no
    /// group.
    grouped: Vec<(usize, MemberSize)>,
    /// The indexes of the members of the group that runs, in join order. Empty
    /// while no group runs.
    flushing: Vec<usize>,
    /// Whether the merge task ended. Only a join reads it.
    closed: bool,
}

/// The record of one member.
///
/// The object stays in the record from the join until an answer gives it
/// back, or until the member takes it back. The merger takes the object when
/// its member has left, and for the length of a merge, while the member waits.
/// The merger holds a record while the record is in the queue, the grouped
/// list, or the group. A record frees only through [`Members::free`], which
/// decides how the object ends.
///
/// The `merge` module owns the fields of a record. Its child modules use them
/// under the one mutex.
struct Member<B> {
    object: Option<B>,
    joined: Instant,
    /// The span of the member's attempt, for the links of the group spans.
    /// Only the join of a free member writes it, so it stays fixed until the
    /// member frees.
    link: SpanContext,
    report: Report,
    answer: Reply,
}

/// The merger's answer to one member.
///
/// An answer moves from `Waiting` to `Prepared`, `Covered`, or `Returned`.
/// `Prepared` moves to `Approved` or `Returned`, and `Approved` moves to
/// `Covered` or `Returned`. Only [`Reply`] makes these moves.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Answer {
    Waiting,
    /// The group prepared. The member now reports `ready` or leaves.
    Prepared,
    /// Every member reported `ready`, and the group flushes.
    Approved,
    /// A group flush that returned `Ok` covered the member's work.
    Covered,
    /// The merger gives the object back with no flush.
    Returned(ReturnReason),
}

/// Why a merger gives an object back with no flush.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReturnReason {
    /// The merger ended the wait with no group. The member runs its object as
    /// its own.
    NoGroup,
    /// The group failed before approval. The member runs its object alone.
    NotApproved,
    /// No group flush succeeded after the approval. The member prepares and
    /// flushes its object alone in phase 2.
    NotFlushed,
}

/// The mergers of one subscription. Close them after the consumer stops. A
/// drop closes them without a wait.
pub struct Mergers {
    close: CancellationToken,
    tasks: Vec<JoinHandle<()>>,
    /// The flush budget: the time that a group has beyond its linger, and the
    /// longest wait of a close for the merge tasks.
    limit: FlushBudget,
}

impl<B> Members<B> {
    /// Takes the object of the member at `index` out, with the way that it
    /// leaves the merger. `None` while the answer is not final.
    fn out(&mut self, index: usize) -> Option<(B, Exit)> {
        let member = &mut self.records[index];
        let out = match member.answer.get() {
            Answer::Waiting | Answer::Prepared | Answer::Approved => return None,
            Answer::Covered => Exit::Covered,
            Answer::Returned(ReturnReason::NoGroup) => Exit::Returned,
            Answer::Returned(ReturnReason::NotApproved | ReturnReason::NotFlushed) => {
                Exit::Fallback
            }
        };
        member.object.take().map(|object| (object, out))
    }

    /// Takes out the object of the first queued member for a merge, with its
    /// index. `None` when the member has left or took its object back.
    fn take_for_merge(&mut self) -> Option<(usize, B)> {
        let &(index, _) = self.queue.front()?;
        let member = &mut self.records[index];
        if member.report.left() {
            return None;
        }
        Some((index, member.object.take()?))
    }

    /// Ungroups the members: puts them back at the front of the queue, in join
    /// order.
    fn ungroup(&mut self) {
        while let Some(entry) = self.grouped.pop() {
            self.queue.push_front(entry);
        }
    }
}

impl<B: Batch> Members<B> {
    /// Frees the record at `index` when its member has left and no list holds
    /// the record. Returns the place to the subscription. Aborts the object
    /// that the record still held when no flush covered its work. A covered
    /// object drops.
    fn free(&mut self, index: usize, subscription: &BatchRegistration) {
        let mut waiting = self.queue.iter().chain(&self.grouped);
        let held = waiting.any(|&(member, _)| member == index) || self.flushing.contains(&index);
        let member = &mut self.records[index];
        if held || !member.report.left() {
            return;
        }
        let covered = member.answer.get() == Answer::Covered;
        abort(member.object.take().filter(|_| !covered), Scope::Own);
        *member = Member::new(member.joined);
        self.free.push(index);
        subscription.free_place();
    }

    /// Ungroups the members, and ends the answer of each queued member with
    /// `end`. Returns the number of members. Aborts the object of each member
    /// that left.
    fn answer(
        &mut self,
        wake_members: &[Notify],
        end: fn(&mut Reply) -> bool,
        subscription: &BatchRegistration,
    ) -> usize {
        self.ungroup();
        let members = self.queue.len();
        while let Some((index, _)) = self.queue.pop_back() {
            self.give_back(index, wake_members, end, subscription);
        }
        members
    }

    /// Ends the answer of the member at `index`, which no list holds, with
    /// `end`. Wakes the member when the answer changed.
    fn give_back(
        &mut self,
        index: usize,
        wake_members: &[Notify],
        end: fn(&mut Reply) -> bool,
        subscription: &BatchRegistration,
    ) {
        if end(&mut self.records[index].answer) {
            wake_members[index].notify_one();
        }
        self.free(index, subscription);
    }
}

impl<B> Member<B> {
    /// Whether the member has left or took its object back.
    fn gone(&self) -> bool {
        self.object.is_none() || self.report.left()
    }

    fn new(joined: Instant) -> Self {
        Self {
            object: None,
            joined,
            link: SpanContext::empty_context(),
            report: Report::default(),
            answer: Reply::WAITING,
        }
    }
}

impl Mergers {
    /// The mergers of a subscription with the flush budget `limit`.
    pub(super) fn new(limit: FlushBudget) -> Self {
        Self {
            close: CancellationToken::new(),
            tasks: Vec::new(),
            limit,
        }
    }

    /// Builds a merger for the objects of `kind`, with one record for each
    /// member place of `subscription`. Gives the merger to `table`, and starts
    /// its task. No merger exists without the task that serves it.
    pub(super) fn open<K: Kind<Batch: Merge>>(
        &mut self,
        linger: Duration,
        mock: bool,
        subscription: &Arc<BatchRegistration>,
        table: impl FnOnce(Arc<Merger<K::Batch>>) -> Arc<Table<K, K::Batch>>,
    ) -> Arc<Table<K, K::Batch>> {
        let places = subscription.places();
        let now = Instant::now();
        let merger = Arc::new(Merger {
            linger,
            limit: self.limit,
            mock,
            subscription: Arc::clone(subscription),
            close: self.close.clone(),
            members: Mutex::new(Members {
                records: (0..places).map(|_| Member::new(now)).collect(),
                free: (0..places).collect(),
                queue: VecDeque::with_capacity(places),
                grouped: Vec::with_capacity(places),
                flushing: Vec::with_capacity(places),
                closed: false,
            }),
            wake_task: Notify::new(),
            wake_members: (0..places).map(|_| Notify::new()).collect(),
            failed_before: AtomicBool::new(false),
        });
        let table = table(Arc::clone(&merger));
        self.tasks
            .push(tokio::spawn(task::serve(merger, Arc::clone(&table))));
        table
    }

    /// Closes each merger, and waits up to the flush budget for its task. A
    /// close cancels the signal of each group. A task that is still alive then
    /// stops, and the close logs at error.
    pub(crate) async fn close(mut self) {
        self.close.cancel();
        let mut tasks = take(&mut self.tasks);
        if timeout(self.limit.get(), join_all(tasks.iter_mut()))
            .await
            .is_err()
        {
            tasks.iter().for_each(JoinHandle::abort);
            error!(
                limit = ?self.limit.get(),
                "The merge task of a shared batch did not stop within the flush budget, so Prosody \
                 stopped it. Its members flush alone. Find the batch method that ignores its \
                 cancel signal."
            );
        }
    }
}

impl Drop for Mergers {
    fn drop(&mut self) {
        self.close.cancel();
    }
}

/// Aborts each of `objects`, which no flush finished, on a detached task.
/// The task calls `abort`, so a caller can hold the member mutex.
fn abort<B: Batch>(objects: impl IntoIterator<Item = B>, scope: Scope) {
    for object in objects {
        tokio::spawn(async move { end_object::<B, _>("abort", scope, object.abort()).await });
    }
}
