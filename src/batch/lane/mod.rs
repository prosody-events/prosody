//! Lanes: one flush for the objects of several keys.
//!
//! Each definition whose batch implements [`Merge`] and has a
//! linger gets one lane and one lane task. At phase 1, an attempt's object
//! joins the lane instead of its own steps. The lane gathers the objects of
//! attempts on other keys, merges them into one group object while the sum of
//! their sizes stays within the definition's limit, and runs the group's
//! phases in a [`flight`]. Each member follows the protocol of
//! [`member`], and gets its object back with the group's result.
//!
//! The lane holds objects and returns only answers and objects. It has no
//! access to a handler, so a failed group never fails or reprocesses another
//! key.

mod flight;
mod member;
mod task;

pub(crate) use member::{Committer, Out, Voter};

use flight::Reply;
use member::Report;

use super::set::Kind;
use super::step::{Scope, release};
use super::table::{Subscription, Table};
use super::{Batch, MemberSize, Merge};
use crate::consumer::startup::LaneLimit;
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

/// The lane of one definition.
///
/// Every member wait ends, because the lane answers it. On every exit, also
/// a panic or an abort, the lane task answers each seat that it holds and
/// wakes each member. A closed lane gives each object back to its member.
pub(crate) struct Lane<B> {
    /// The longest wait of a member for other members.
    linger: Duration,
    /// The time that a flight has beyond the linger.
    limit: LaneLimit,
    /// Whether the mock mode runs the group failure path on each flight.
    mock: bool,
    /// The subscription, which counts the free member places.
    subscription: Arc<Subscription>,
    /// Fires when the subscription closes its lanes.
    close: CancellationToken,
    seats: Mutex<Seating<B>>,
    /// Wakes the lane task.
    task: Notify,
    /// Wakes the member of each seat.
    wakes: Box<[Notify]>,
    /// Whether a group of this lane failed before.
    failed: AtomicBool,
}

/// The seats of a lane, and the members that gather for the next flight.
///
/// Each seat has one member. The mutex never crosses an await, and
/// only Prosody's own tasks take it. No batch method runs under it, because a
/// method of a language client's object can wait for the client's runtime. The
/// mutex never nests with the mutex of a hold gate.
struct Seating<B> {
    seats: Box<[Seat<B>]>,
    /// The free seats.
    free: Vec<usize>,
    /// The seats of the members that wait for the next flight and that no
    /// group holds, with their sizes, in join order. While no flight runs,
    /// only the lane task takes a seat out.
    queue: VecDeque<(usize, MemberSize)>,
    /// The seats of the members of the group that the lane task makes or
    /// holds, with their sizes, in join order. Each joined before every
    /// queued member. It is empty while the lane task neither makes nor
    /// holds a group, except after a failed merge: the next step of the lane
    /// task then ends the boarding.
    boarded: Vec<(usize, MemberSize)>,
    /// The seats of the flight that runs, in join order. Empty while no
    /// flight runs.
    flight: Vec<usize>,
    /// Whether the lane task ended. Only a join reads it.
    closed: bool,
}

/// One member's seat.
///
/// The object stays in the seat from the join until an answer gives it
/// back, or until the member takes it back. The lane takes the object
/// when its member left, and for the length of a merge, while the member
/// waits. The lane holds a seat while the seat is in the queue, the boarded
/// list, or the flight. A seat frees only through [`Seating::release`],
/// which decides how the object ends.
///
/// The `lane` module is the trust boundary of a seat: its child modules use
/// the fields under the one mutex.
struct Seat<B> {
    object: Option<B>,
    joined: Instant,
    /// The span of the member's attempt, for the links of the group spans.
    /// Only the join of a free seat writes it, so it stays fixed until the
    /// seat frees.
    link: SpanContext,
    report: Report,
    answer: Reply,
}

/// The lane's answer to one member.
///
/// An answer moves from `Waiting` to `Prepared`, `Flushed`, or `Back`.
/// `Prepared` moves to `Commit` or `Back`, and `Commit` moves to `Flushed`
/// or `Back`. Only [`Reply`] makes these moves.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Answer {
    Waiting,
    /// The group prepared, and the member votes.
    Prepared,
    /// Every member reported `ready`, and the group flushes.
    Commit,
    /// A group flush that returned `Ok` covered the member's work.
    Flushed,
    /// The lane gives the object back with no flush.
    Back(Back),
}

/// Why a lane gives an object back with no flush.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Back {
    /// The gathering ended with no group. The member runs its object as its
    /// own.
    Returned,
    /// The group failed before a commit. The member runs its object alone.
    Failed,
    /// No group flush landed after the commit. The member prepares and
    /// flushes its object alone in its phase 2.
    Unlanded,
}

/// The lanes of one subscription. Close them after the consumer stops. A
/// drop closes them without a wait.
pub struct Lanes {
    close: CancellationToken,
    tasks: Vec<JoinHandle<()>>,
    /// The lane limit: the time that a flight has beyond its linger, and the
    /// longest wait of a close for the lane tasks.
    limit: LaneLimit,
}

impl<B> Seating<B> {
    /// Takes the object of seat `index` out with the way it leaves the lane.
    /// `None` while the answer is not final.
    fn out(&mut self, index: usize) -> Option<(B, Out)> {
        let seat = &mut self.seats[index];
        let out = match seat.answer.get() {
            Answer::Waiting | Answer::Prepared | Answer::Commit => return None,
            Answer::Flushed => Out::Flushed,
            Answer::Back(Back::Returned) => Out::Returned,
            Answer::Back(Back::Failed | Back::Unlanded) => Out::Alone,
        };
        seat.object.take().map(|object| (object, out))
    }

    /// Takes out the object of the boarded member at `position` for a
    /// merge, with its seat. `None` when the member left or took its object
    /// back.
    fn lend(&mut self, position: usize) -> Option<(usize, B)> {
        let &(index, _) = self.boarded.get(position)?;
        let seat = &mut self.seats[index];
        if seat.report.left() {
            return None;
        }
        Some((index, seat.object.take()?))
    }

    /// Ends the boarding: puts the boarded members back at the front of the
    /// queue, in join order.
    fn unboard(&mut self) {
        while let Some(entry) = self.boarded.pop() {
            self.queue.push_front(entry);
        }
    }
}

impl<B: Batch> Seating<B> {
    /// Frees seat `index` once its member left and the lane holds the seat in
    /// no list, and gives its place back. Aborts the object that the seat
    /// still held when no flush covered its work. A covered object drops.
    fn release(&mut self, index: usize, subscription: &Subscription) {
        let mut waiting = self.queue.iter().chain(&self.boarded);
        let held = waiting.any(|&(seat, _)| seat == index) || self.flight.contains(&index);
        let seat = &mut self.seats[index];
        if held || !seat.report.left() {
            return;
        }
        let covered = seat.answer.get() == Answer::Flushed;
        abort(seat.object.take().filter(|_| !covered), Scope::Attempt);
        *seat = Seat::new(seat.joined);
        self.free.push(index);
        subscription.unplace();
    }

    /// Ends the boarding and the queue with `end` on the answer of each
    /// member, and returns the count of members. Aborts the object of each
    /// member that left.
    fn answer(
        &mut self,
        wakes: &[Notify],
        end: fn(&mut Reply) -> bool,
        subscription: &Subscription,
    ) -> usize {
        self.unboard();
        let members = self.queue.len();
        while let Some((index, _)) = self.queue.pop_back() {
            self.give_back(index, wakes, end, subscription);
        }
        members
    }

    /// Ends the answer of the member of seat `index`, which no list holds,
    /// with `end`, and wakes the member when the answer changed.
    fn give_back(
        &mut self,
        index: usize,
        wakes: &[Notify],
        end: fn(&mut Reply) -> bool,
        subscription: &Subscription,
    ) {
        if end(&mut self.seats[index].answer) {
            wakes[index].notify_one();
        }
        self.release(index, subscription);
    }
}

impl<B> Seat<B> {
    /// Whether the member left or took its object back.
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

impl Lanes {
    /// The lanes of a subscription with the lane limit `limit`.
    pub(super) fn new(limit: LaneLimit) -> Self {
        Self {
            close: CancellationToken::new(),
            tasks: Vec::new(),
            limit,
        }
    }

    /// Builds a lane for the objects of `kind`, with one seat for each member
    /// place of `subscription`. Gives the lane to `table`, and starts its
    /// task. So no lane exists without the task that serves it.
    pub(super) fn open<K: Kind<Batch: Merge>>(
        &mut self,
        linger: Duration,
        mock: bool,
        subscription: &Arc<Subscription>,
        table: impl FnOnce(Arc<Lane<K::Batch>>) -> Arc<Table<K, K::Batch>>,
    ) -> Arc<Table<K, K::Batch>> {
        let places = subscription.places();
        let now = Instant::now();
        let lane = Arc::new(Lane {
            linger,
            limit: self.limit,
            mock,
            subscription: Arc::clone(subscription),
            close: self.close.clone(),
            seats: Mutex::new(Seating {
                seats: (0..places).map(|_| Seat::new(now)).collect(),
                free: (0..places).collect(),
                queue: VecDeque::with_capacity(places),
                boarded: Vec::with_capacity(places),
                flight: Vec::with_capacity(places),
                closed: false,
            }),
            task: Notify::new(),
            wakes: (0..places).map(|_| Notify::new()).collect(),
            failed: AtomicBool::new(false),
        });
        let table = table(Arc::clone(&lane));
        self.tasks
            .push(tokio::spawn(task::serve(lane, Arc::clone(&table))));
        table
    }

    /// Closes each lane, and waits up to the lane limit for its task. A close
    /// fires the clock of each flight. A task that is still alive then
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
                "A lane of a shared batch did not close within the lane limit, so Prosody stopped \
                 it. Its members flush alone. Find the batch method that ignores its cancel \
                 signal."
            );
        }
    }
}

impl Drop for Lanes {
    fn drop(&mut self) {
        self.close.cancel();
    }
}

/// Aborts each of `objects`, which no flush finished, on a detached task.
/// The task calls `abort`, so a caller can hold the seat mutex.
fn abort<B: Batch>(objects: impl IntoIterator<Item = B>, scope: Scope) {
    for object in objects {
        tokio::spawn(async move { release::<B, _>("abort", scope, object.abort()).await });
    }
}
