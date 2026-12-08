//! The member side of a lane: the join, and tokens whose types give the
//! order of the protocol. A member waits for its vote, reports `ready` only
//! with [`Joined`], and waits for the group flush only after a commit.

use super::{Answer, Back, Lane, Seat, Seating};
use crate::batch::tables::Joined;
use crate::batch::{Batch, MemberSize, Signal};
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use opentelemetry::trace::TraceContextExt;
use std::pin::pin;
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use tokio::select;
use tokio::time::{Instant, sleep_until};
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// The time from a member's join to its vote.
static WAIT: LazyLock<Histogram<f64>> = LazyLock::new(|| {
    meter("prosody")
        .f64_histogram("prosody.batch.lane.wait")
        .with_description("Time from a member's join to the vote of its lane")
        .with_unit("s")
        .build()
});

/// A member that waits for its lane's vote.
pub(crate) struct Seated<B: Batch>(Token<B>);

/// A member whose group prepared. It reports `ready` or leaves.
pub(crate) struct Voter<B: Batch>(Token<B>);

/// A member whose lane commits the group. It waits for the group flush.
pub(crate) struct Committer<B: Batch>(Token<B>);

/// How an object leaves its lane, back to its member. All three steps give
/// this type, because a type for each step still needs a case for an answer
/// that the lane never gives that step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Out {
    /// A group flush covered the object's work.
    Flushed,
    /// The lane gave the object back with no group. The member runs it as
    /// its own.
    Returned,
    /// A failed group gave the object back. The member runs it alone.
    Alone,
}

/// What a member reported to its lane. Its fields are private to this
/// module, and it is not `Copy`. So only the member writes a report.
#[derive(Default)]
pub(super) struct Report {
    /// The member reported `ready`. The vote stands after the member leaves.
    ready: bool,
    /// The member's token dropped. A leave before `ready` votes no.
    left: bool,
}

/// The member's hold on its seat, and the only record of its place in the
/// protocol. Each step consumes the state that wraps the token, and gives
/// the next state or the object back. Until then the object waits in its
/// seat, and the token owns it. The drop of a token leaves the lane, which
/// then ends the object by `abort` unless a group flush covered its work.
struct Token<B: Batch> {
    lane: Arc<Lane<B>>,
    seat: usize,
}

impl Report {
    pub(super) fn ready(&self) -> bool {
        self.ready
    }

    pub(super) fn left(&self) -> bool {
        self.left
    }
}

impl<B: Batch> Lane<B> {
    /// The longest wait of a member in this lane: its linger, then the time
    /// that a flight has beyond it. Both are at most the lane limit, so the
    /// sum cannot overflow.
    pub(crate) fn longest_wait(&self) -> Duration {
        self.linger + self.limit.get()
    }

    /// Seats `object` with its `size` in the gathering. Gives the object back
    /// when the lane closed, or when the subscription has no free member
    /// place.
    pub(crate) fn join(self: &Arc<Self>, object: B, size: MemberSize) -> Result<Seated<B>, B> {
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
                link,
                size,
                ..Seat::new(Instant::now())
            };
            seats.gathering.push(index);
            index
        };
        self.task.notify_one();
        Ok(Seated(Token {
            lane: Arc::clone(self),
            seat,
        }))
    }
}

impl<B: Batch> Seated<B> {
    /// Waits for the lane's vote. Gives a [`Voter`] when the group prepared,
    /// and the object otherwise.
    ///
    /// The member takes its object back from the gathering and runs alone
    /// when `signal` fires, or when its linger ends while a flight runs.
    /// Once a flight holds the object, the member waits for the flight.
    pub(crate) async fn vote(self, signal: Signal<'_>) -> Result<Voter<B>, (B, Out)> {
        let Token { lane, seat } = &self.0;
        let joined = lane.seats.lock().seats[*seat].joined;
        let deadline = joined + lane.linger;
        let turn = loop {
            let mut woken = pin!(lane.wakes[*seat].notified());
            woken.as_mut().enable();
            if let Some(turn) = self.take(signal.should_cancel(), deadline) {
                break turn;
            }
            select! {
                () = woken => {}
                () = sleep_until(deadline), if Instant::now() < deadline => {}
                () = signal.on_cancel(), if !signal.should_cancel() => {}
            }
        };
        WAIT.record(joined.elapsed().as_secs_f64(), &[]);
        turn.map(|()| Voter(self.0))
    }

    /// Gives `Ok` when the group prepared. Takes the object with the lane's
    /// answer, or takes it back from the gathering. `None` while the member
    /// must wait.
    fn take(&self, cancelled: bool, deadline: Instant) -> Option<Result<(), (B, Out)>> {
        let Token { lane, seat } = &self.0;
        let mut guard = lane.seats.lock();
        let seats = &mut *guard;
        match seats.seats[*seat].answer.get() {
            Answer::Prepared | Answer::Commit => Some(Ok(())),
            Answer::Waiting => {
                // An object out of its seat is in a merge. The lane task
                // wakes the member when the object is back.
                seats.seats[*seat].object.as_ref()?;
                let flight = !seats.flight.is_empty();
                let leave = cancelled || (flight && Instant::now() >= deadline);
                if !leave || !seats.gathering.contains(seat) {
                    return None;
                }
                // While a flight runs, the lane task holds no gathering, so
                // the member takes its seat out. Otherwise the lane task takes
                // it out, because a group of the gathering can hold its work.
                if flight {
                    seats.gathering.retain(|index| index != seat);
                }
                let object = seats.seats[*seat].object.take();
                object.map(|object| Err((object, Out::Returned)))
            }
            _ => seats.out(*seat).map(Err),
        }
    }
}

impl<B: Batch> Voter<B> {
    /// Reports `ready` with the proof of [`Joined`], and waits for the
    /// decision. Gives a [`Committer`] when the group commits, and the
    /// object when the group failed before the commit.
    pub(crate) async fn ready(self, _joined: &Joined) -> Result<Committer<B>, (B, Out)> {
        self.0.lane.seats.lock().seats[self.0.seat].report.ready = true;
        self.0.lane.task.notify_one();
        let decided = self
            .0
            .until(|seats, seat| match seats.seats[seat].answer.get() {
                Answer::Commit | Answer::Flushed | Answer::Back(Back::Unlanded) => Some(Ok(())),
                _ => seats.out(seat).map(Err),
            });
        decided.await.map(|()| Committer(self.0))
    }
}

impl<B: Batch> Committer<B> {
    /// Waits for the group flush, and takes the object back.
    pub(crate) async fn landed(self) -> (B, Out) {
        self.0.until(Seating::out).await
    }
}

impl<B: Batch> Token<B> {
    /// Waits until `turn` gives the member's next move. `turn` runs under
    /// the seat mutex, with the index of the seat.
    async fn until<T>(&self, turn: impl Fn(&mut Seating<B>, usize) -> Option<T>) -> T {
        loop {
            let mut woken = pin!(self.lane.wakes[self.seat].notified());
            woken.as_mut().enable();
            if let Some(next) = turn(&mut self.lane.seats.lock(), self.seat) {
                return next;
            }
            woken.await;
        }
    }
}

impl<B: Batch> Drop for Token<B> {
    fn drop(&mut self) {
        let mut seats = self.lane.seats.lock();
        seats.seats[self.seat].report.left = true;
        seats.release(self.seat, &self.lane.subscription);
        drop(seats);
        self.lane.task.notify_one();
    }
}
