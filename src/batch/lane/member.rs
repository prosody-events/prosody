//! The member side of a lane: the join, and tokens whose types give the
//! order of the protocol. A member waits for its vote, reports `ready` only with
//! [`Joined`], and waits for the group flush only after a commit. The drop of
//! a token at any point leaves the lane.
//!
//! Each wait borrows a [`LaneWait`] for its whole length. So the session
//! counts the wait as lane time, and no budget of the member counts it.

use super::{Answer, Failure, Gathered, Lane, Seat, abort};
use crate::batch::hold::LaneWait;
use crate::batch::step::Scope;
use crate::batch::tables::Joined;
use crate::batch::{Batch, Signal};
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use opentelemetry::trace::TraceContextExt;
use std::pin::pin;
use std::sync::{Arc, LazyLock};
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

/// The vote of a lane on one member's object.
pub(crate) enum Vote<B: Batch> {
    /// The group flushed the object's work.
    Flushed,
    /// The lane returned the object with no group.
    Returned,
    /// A failed group returned the object, and the member runs it alone.
    Alone,
    /// The group prepared the object's work.
    Prepared(Voter<B>),
}

/// The decision of a lane after its vote.
pub(crate) enum Decision<B: Batch> {
    /// Every member reported `ready`, and the group flushes.
    Commit(Committer<B>),
    /// The group failed. The member prepares its object alone.
    Abort,
}

/// The member's hold on its seat. Its drop leaves the lane.
struct Token<B: Batch> {
    lane: Arc<Lane<B>>,
    seat: usize,
}

impl<B: Batch> Lane<B> {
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
                link,
                held: true,
                named: true,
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
    /// Waits for the lane's vote, and takes the object back.
    ///
    /// The member takes its object back from the gathering and runs alone
    /// when `signal` fires, or when its linger ends while a flight runs.
    /// Once a flight holds the object, the member waits for the flight.
    pub(crate) async fn vote(self, signal: Signal<'_>, _wait: &LaneWait<'_>) -> (B, Vote<B>) {
        let Token { lane, seat } = &self.0;
        let joined = lane.seats.lock().seats[*seat].joined;
        let deadline = joined + lane.linger;
        let (object, answer) = loop {
            let mut woken = pin!(lane.wakes[*seat].notified());
            woken.as_mut().enable();
            if let Some(found) = self.take(signal.should_cancel(), deadline) {
                break found;
            }
            select! {
                () = woken => {}
                () = sleep_until(deadline), if Instant::now() < deadline => {}
                () = signal.on_cancel(), if !signal.should_cancel() => {}
            }
        };
        WAIT.record(joined.elapsed().as_secs_f64(), &[]);
        let vote = match answer {
            Answer::Flushed => Vote::Flushed,
            Answer::None | Answer::Gathered(Gathered::Returned) => Vote::Returned,
            Answer::Gathered(Gathered::Alone) | Answer::Failed(Failure::Alone) => Vote::Alone,
            Answer::Prepared | Answer::Commit | Answer::Landed | Answer::Failed(_) => {
                Vote::Prepared(Voter(self.0))
            }
        };
        (object, vote)
    }

    /// Takes the object with the lane's answer, or takes it back from the
    /// gathering. `None` while the member must wait.
    fn take(&self, cancelled: bool, deadline: Instant) -> Option<(B, Answer)> {
        let Token { lane, seat } = &self.0;
        let mut guard = lane.seats.lock();
        let seats = &mut *guard;
        let answer = seats.seats[*seat].answer;
        if answer == Answer::None {
            // An object out of its seat is in a merge. The lane task wakes
            // the member when the object is back.
            seats.seats[*seat].object.as_ref()?;
            let gathered = seats.gathering.iter().position(|index| index == seat);
            let leave = cancelled || (seats.flying && Instant::now() >= deadline);
            match gathered {
                Some(position) if leave => {
                    seats.gathering.remove(position);
                    seats.stale |= position < seats.merged;
                    seats.seats[*seat].named = false;
                }
                None if seats.closed => {}
                _ => return None,
            }
        }
        let object = seats.seats[*seat].object.take()?;
        Some((object, answer))
    }
}

impl<B: Batch> Voter<B> {
    /// Reports `ready` with the proof of [`Joined`], and waits for the
    /// decision.
    pub(crate) async fn ready(self, _joined: &Joined, _wait: &LaneWait<'_>) -> Decision<B> {
        self.0.lane.seats.lock().seats[self.0.seat].ready = true;
        self.0.lane.task.notify_one();
        match self
            .0
            .until(|answer| matches!(answer, Answer::Commit | Answer::Landed | Answer::Failed(_)))
            .await
        {
            Answer::Commit | Answer::Landed | Answer::Failed(Failure::Unlanded) => {
                Decision::Commit(Committer(self.0))
            }
            _ => Decision::Abort,
        }
    }
}

impl<B: Batch> Committer<B> {
    /// Waits for the group flush. Returns `true` when it returned `Ok`.
    pub(crate) async fn landed(self, _wait: &LaneWait<'_>) -> bool {
        self.0
            .until(|answer| matches!(answer, Answer::Landed | Answer::Failed(Failure::Unlanded)))
            .await
            == Answer::Landed
    }
}

impl<B: Batch> Token<B> {
    /// Waits for an answer that `done` accepts, and returns it. A closed lane
    /// answers [`Answer::None`].
    async fn until<D: Fn(Answer) -> bool>(&self, done: D) -> Answer {
        loop {
            let mut woken = pin!(self.lane.wakes[self.seat].notified());
            woken.as_mut().enable();
            {
                let seats = self.lane.seats.lock();
                let answer = seats.seats[self.seat].answer;
                if done(answer) {
                    return answer;
                }
                if seats.closed {
                    return Answer::None;
                }
            }
            woken.await;
        }
    }
}

impl<B: Batch> Drop for Token<B> {
    fn drop(&mut self) {
        let object = {
            let mut seats = self.lane.seats.lock();
            seats.seats[self.seat].held = false;
            seats.release(self.seat, &self.lane.subscription)
        };
        abort(object, Scope::Attempt);
        self.lane.task.notify_one();
    }
}
