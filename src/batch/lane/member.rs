//! The member side of a lane: tokens whose types give the order of the
//! protocol. A member waits for its vote, reports `ready` only with proof
//! that its phase 1 succeeded, and waits for the group flush only after a
//! commit. The drop of a token at any point leaves the lane.

use super::{Answer, Lane};
use crate::batch::Signal;
use crate::batch::entry::Joined;
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use std::pin::pin;
use std::sync::{Arc, LazyLock};
use tokio::select;
use tokio::time::{Instant, sleep_until};

/// The time from a member's join to its vote.
static WAIT: LazyLock<Histogram<f64>> = LazyLock::new(|| {
    meter("prosody")
        .f64_histogram("prosody.batch.lane.wait")
        .with_description("Time from a member's join to the vote of its lane")
        .with_unit("s")
        .build()
});

/// A member that waits for its lane's vote.
pub(crate) struct Seated<B>(Token<B>);

/// A member whose group prepared. It reports `ready` or leaves.
pub(crate) struct Voter<B>(Token<B>);

/// A member whose lane commits the group. It waits for the group flush.
pub(crate) struct Committer<B>(Token<B>);

/// The vote of a lane on one member's object.
pub(crate) enum Vote<B> {
    /// The group flushed the object's work.
    Flushed,
    /// The member runs the object's steps alone.
    Alone,
    /// The group prepared the object's work.
    Prepared(Voter<B>),
}

/// The decision of a lane after its vote.
pub(crate) enum Decision<B> {
    /// Every member reported `ready`, and the group flushes.
    Commit(Committer<B>),
    /// The group failed. The member prepares its object alone.
    Abort,
}

/// The member's hold on its seat. Its drop leaves the lane.
struct Token<B> {
    lane: Arc<Lane<B>>,
    seat: usize,
}

impl<B> Seated<B> {
    pub(super) fn new(lane: Arc<Lane<B>>, seat: usize) -> Self {
        Self(Token { lane, seat })
    }

    /// Waits for the lane's vote, and takes the object back.
    ///
    /// The member takes its object back from the gathering and runs alone
    /// when `signal` fires, or when its linger ends while a flight runs.
    /// Once a flight holds the object, the member waits for the flight.
    pub(crate) async fn vote(self, signal: Signal<'_>) -> (B, Vote<B>) {
        let Token { lane, seat } = &self.0;
        let joined = lane.seats.lock().seats[*seat].joined;
        let deadline = joined + lane.linger;
        let (object, answer) = loop {
            let mut woken = pin!(lane.wakes[*seat].notified());
            woken.as_mut().enable();
            if let Some(found) = self.answer(signal.should_cancel(), deadline) {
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
            Answer::None | Answer::Alone => Vote::Alone,
            Answer::Prepared | Answer::Commit | Answer::Abort | Answer::Landed(_) => {
                Vote::Prepared(Voter(self.0))
            }
        };
        (object, vote)
    }

    /// Takes the object with the lane's answer, or takes it back from the
    /// gathering. `None` while the member must wait.
    fn answer(&self, cancelled: bool, deadline: Instant) -> Option<(B, Answer)> {
        let Token { lane, seat } = &self.0;
        let mut guard = lane.seats.lock();
        let seats = &mut *guard;
        let answer = seats.seats[*seat].answer;
        if answer == Answer::None {
            let gathered = seats.gathering.iter().position(|index| index == seat);
            let leave = cancelled || (seats.flying && Instant::now() >= deadline);
            match gathered {
                Some(position) if leave || seats.closed => {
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

impl<B> Voter<B> {
    /// Reports `ready`, and waits for the decision. Only a run whose phase 1
    /// succeeded has the proof.
    pub(crate) async fn ready(self, _joined: &Joined) -> Decision<B> {
        self.0.lane.seats.lock().seats[self.0.seat].ready = true;
        self.0.lane.task.notify_one();
        match self
            .0
            .until(|answer| matches!(answer, Answer::Commit | Answer::Landed(_) | Answer::Abort))
            .await
        {
            Answer::Commit | Answer::Landed(_) => Decision::Commit(Committer(self.0)),
            _ => Decision::Abort,
        }
    }
}

impl<B> Committer<B> {
    /// Waits for the group flush. Returns `true` when it returned `Ok`.
    pub(crate) async fn landed(self) -> bool {
        self.0
            .until(|answer| matches!(answer, Answer::Landed(_)))
            .await
            == Answer::Landed(true)
    }
}

impl<B> Token<B> {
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

impl<B> Drop for Token<B> {
    fn drop(&mut self) {
        let object = {
            let mut seats = self.lane.seats.lock();
            seats.seats[self.seat].held = false;
            seats.release(self.seat, &self.lane.subscription)
        };
        drop(object);
        self.lane.task.notify_one();
    }
}
