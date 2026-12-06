//! Lanes: one flush for the objects of several keys.
//!
//! Each definition whose batch implements [`Merge`](super::Merge) and has a
//! linger gets one lane and one lane task. At phase 1, an attempt's object
//! joins the lane instead of its own steps. The lane gathers the objects of
//! attempts on other keys, merges them into one group object at each join,
//! and runs the group's phases in a flight. Each member then gets its object
//! back with the group's result: the group flushed it, the group prepared it,
//! or the member runs the object's steps alone.
//!
//! A member's phase-1 step waits for its lane's vote, never for a decision. A
//! member reports `ready` only with [`Joined`](super::tables::Joined). The
//! group flushes only after every member reported `ready`. A member that
//! leaves before it reports `ready` votes no, and after it reports `ready`
//! its vote stands.
//!
//! A failed group never fails a member: the member runs its own object
//! alone. The lane holds objects and returns only answers and objects, and
//! it has no access to a handler. So the failure of one key never fails or
//! reprocesses another key.

mod flight;
mod member;
mod task;

pub(crate) use member::{Committer, Decision, Seated, Vote, Voter};

use super::set::Kind;
use super::step::{Scope, release};
use super::table::{Subscription, Table};
use super::{Batch, Merge};
use crate::error::log_at;
use futures::future::join_all;
use opentelemetry::trace::{SpanContext, TraceContextExt};
use parking_lot::Mutex;
use std::any::type_name;
use std::mem::take;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{Level, Span, error};
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// The lane of one definition.
///
/// Every member wait ends: the lane answers it, or the lane closes. The lane
/// task marks the lane closed on every exit, also a panic or an abort, and
/// wakes each member. A member of a closed lane runs its object alone.
pub(crate) struct Lane<B> {
    /// The longest wait of a member for other members.
    linger: Duration,
    /// The time that a flight has beyond the linger.
    limit: Duration,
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
/// Each seat has one member, and each field of a seat has one writer: the
/// member, or the lane. The mutex never crosses an await, and only Prosody's
/// own tasks take it. Under it, the lane task merges a member's object. A
/// Rust merge is sync and does no I/O. The merge of a language client's
/// object waits for the client's runtime, and each user of the lane waits
/// behind it. The mutex never nests with the mutex of a hold gate.
struct Seating<B> {
    seats: Box<[Seat<B>]>,
    /// The free seats.
    free: Vec<usize>,
    /// The seats of the next flight, in join order.
    gathering: Vec<usize>,
    /// How many members at the front of the gathering the group object
    /// holds. Zero when the lane task has no group object.
    merged: usize,
    /// Whether the group object must go: a member that it holds left, or
    /// fewer than two members remain.
    stale: bool,
    /// Whether a flight runs.
    flying: bool,
    /// Whether the lane task ended.
    closed: bool,
}

/// One member's seat.
///
/// The object stays in the seat from the join until the lane answers the
/// member's vote, or until the member takes it back. The lane takes the
/// object only when its member left. A seat is free when neither its member
/// nor the lane holds it. Each site that clears `held` or `named` calls
/// [`Seating::release`], which decides how the object ends.
///
/// The `lane` module is the trust boundary of a seat: its child modules use
/// the fields under the one mutex. Each writer of `answer` takes a typed
/// answer, so only the moves of a flight give a success answer.
struct Seat<B> {
    object: Option<B>,
    joined: Instant,
    /// The span of the member's attempt, for the links of the group spans.
    link: SpanContext,
    /// Written by the member: a token of the seat is alive.
    held: bool,
    /// Written by the member: it reported `ready`.
    ready: bool,
    /// Written by the lane: a gathering or a flight holds the seat.
    named: bool,
    /// Written by the lane: how far the seat's flight came.
    answer: Answer,
}

/// How far the flight of a seat came. An answer moves from `None` to
/// `Flushed`, `Prepared`, `Gathered`, or `Failed`. `Prepared` moves to
/// `Commit` or `Failed`, and `Commit` moves to `Landed` or `Failed`. Only the
/// moves of a flight write `Flushed` or `Landed`. So a gathering or a failed
/// group cannot tell a member that a flush covered its work.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum Answer {
    #[default]
    None,
    /// The group had no prepare, and its flush returned `Ok`.
    Flushed,
    /// The group prepared.
    Prepared,
    /// Every member reported `ready`, and the group flushes.
    Commit,
    /// The group flush returned `Ok`.
    Landed,
    /// The gathering ended with no flight.
    Gathered(Gathered),
    /// The group failed.
    Failed(Failure),
}

/// How a gathering ends with no flight.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Gathered {
    /// The lane returned the object with no group, and the member runs it as
    /// its own.
    Returned,
    /// The factory failed, and the member runs its object alone.
    Alone,
}

/// How a failed group ends for its members.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Failure {
    /// The group failed before it prepared, and the member runs its object
    /// alone.
    Alone,
    /// The group failed after it prepared, and the member prepares alone.
    Abort,
    /// The group flush failed after the commit.
    Unlanded,
}

/// The lanes of one subscription. Close them after the consumer stops. A
/// drop closes them without a wait.
pub struct Lanes {
    close: CancellationToken,
    tasks: Vec<JoinHandle<()>>,
    /// The lane limit: the time that a flight has beyond its linger, and the
    /// longest wait of a close for the lane tasks.
    limit: Duration,
}

impl<B: Batch> Lane<B> {
    /// A lane with one seat for each member place of `subscription`. Only
    /// [`Lanes::open`] builds one, with the task that serves it until `close`
    /// fires.
    fn new(
        linger: Duration,
        limit: Duration,
        mock: bool,
        subscription: &Arc<Subscription>,
        close: CancellationToken,
    ) -> Arc<Self> {
        let places = subscription.places();
        let now = Instant::now();
        Arc::new(Self {
            linger,
            limit,
            mock,
            subscription: Arc::clone(subscription),
            close,
            seats: Mutex::new(Seating {
                seats: (0..places).map(|_| Seat::new(now)).collect(),
                free: (0..places).collect(),
                gathering: Vec::with_capacity(places),
                merged: 0,
                stale: false,
                flying: false,
                closed: false,
            }),
            task: Notify::new(),
            wakes: (0..places).map(|_| Notify::new()).collect(),
            failed: AtomicBool::new(false),
        })
    }

    /// Seats `object` in the gathering. Gives the object back when the lane
    /// closed, or when the subscription has no free member place.
    pub(crate) fn join(self: &Arc<Self>, object: B) -> Result<Seated<B>, B> {
        let link = Span::current().context().span().span_context().clone();
        let seat = {
            let mut seats = self.seats.lock();
            let Some(&index) = seats
                .free
                .last()
                .filter(|_| !seats.closed && self.subscription.place())
            else {
                return Err(object);
            };
            seats.free.pop();
            seats.seats[index] = Seat {
                object: Some(object),
                joined: Instant::now(),
                link,
                held: true,
                ready: false,
                named: true,
                answer: Answer::None,
            };
            seats.gathering.push(index);
            index
        };
        self.task.notify_one();
        Ok(Seated::new(Arc::clone(self), seat))
    }

    /// Logs a failed group, with the factory's `error` when the factory
    /// failed. The first failure of the lane logs at warn, and each later one
    /// at debug, because each member flushes alone and decides its own
    /// outcome. A close logs at debug. The span of a failed group step holds
    /// that step's error.
    fn failed(&self, step: &'static str, keys: usize, error: Option<&B::Error>) {
        let level = if self.close.is_cancelled() || self.failed.swap(true, Ordering::Relaxed) {
            Level::DEBUG
        } else {
            Level::WARN
        };
        log_at!(
            level,
            batch = type_name::<B>(),
            step,
            keys = i64::try_from(keys).unwrap_or(i64::MAX),
            error = error.map(display),
            "A shared flush of a batch failed, so each member flushes its own object alone. No \
             event fails because of it. If it repeats, find why that step of the group failed."
        );
    }
}

impl<B> Seating<B> {
    /// Frees seat `index` when neither its member nor the lane holds it, and
    /// gives its place back. Returns the object that the seat still held when
    /// no flush covered its work. A covered object drops.
    fn release(&mut self, index: usize, subscription: &Subscription) -> Option<B> {
        let seat = &mut self.seats[index];
        if seat.held || seat.named {
            return None;
        }
        let covered = matches!(seat.answer, Answer::Flushed | Answer::Landed);
        let object = seat.object.take().filter(|_| !covered);
        *seat = Seat::new(seat.joined);
        self.free.push(index);
        subscription.unplace();
        object
    }

    /// The earliest join of the gathering. Members join the gathering in
    /// time order, so the first member joined earliest.
    fn earliest(&self) -> Option<Instant> {
        self.gathering
            .first()
            .map(|&index| self.seats[index].joined)
    }

    /// Gives `answer` to each member of the gathering, and ends the
    /// gathering. Takes the object of each member that left into `ended`.
    fn answer(
        &mut self,
        wakes: &[Notify],
        answer: Gathered,
        subscription: &Subscription,
        ended: &mut Vec<B>,
    ) {
        self.merged = 0;
        while let Some(index) = self.gathering.pop() {
            let seat = &mut self.seats[index];
            seat.answer = Answer::Gathered(answer);
            seat.named = false;
            wakes[index].notify_one();
            ended.extend(self.release(index, subscription));
        }
    }
}

impl<B> Seat<B> {
    fn new(joined: Instant) -> Self {
        Self {
            object: None,
            joined,
            link: SpanContext::empty_context(),
            held: false,
            ready: false,
            named: false,
            answer: Answer::None,
        }
    }
}

impl Lanes {
    /// The lanes of a subscription with the lane limit `limit`. A close waits
    /// up to `limit`.
    pub(super) fn new(limit: Duration) -> Self {
        Self {
            close: CancellationToken::new(),
            tasks: Vec::new(),
            limit,
        }
    }

    /// Builds a lane for the objects of `kind`, gives it to `table`, and
    /// starts its task. So no lane exists without the task that serves it.
    pub(super) fn open<K: Kind<Batch: Merge>>(
        &mut self,
        linger: Duration,
        mock: bool,
        subscription: &Arc<Subscription>,
        table: impl FnOnce(Option<Arc<Lane<K::Batch>>>) -> Arc<Table<K, K::Batch>>,
    ) -> Arc<Table<K, K::Batch>> {
        let close = self.close.clone();
        let lane = Lane::new(linger, self.limit, mock, subscription, close);
        let table = table(Some(Arc::clone(&lane)));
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
        if timeout(self.limit, join_all(tasks.iter_mut()))
            .await
            .is_err()
        {
            tasks.iter().for_each(JoinHandle::abort);
            error!(
                limit = ?self.limit,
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

/// Aborts one object that no flush finished.
fn abort<B: Batch>(object: B, scope: Scope) -> impl Future<Output = ()> + Send + 'static {
    release::<B, _>("abort", scope, object.abort())
}
