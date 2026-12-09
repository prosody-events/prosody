//! The member side of a merger: the join, and tokens whose types give the
//! order of the protocol. A member waits for its vote, reports `ready` only
//! with [`PhaseOneOk`], and waits for the group flush only after a commit.

use super::{Answer, Member, Members, Merger, ReturnReason};
use crate::batch::tables::PhaseOneOk;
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
        .f64_histogram("prosody.batch.group.wait")
        .with_description("Time from a member's join to the vote of its merger")
        .with_unit("s")
        .build()
});

/// A member that waits for its merger's vote.
pub(crate) struct Queued<B: Batch>(Token<B>);

/// A member whose group prepared. It reports `ready` or leaves.
pub(crate) struct Voter<B: Batch>(Token<B>);

/// A member whose merger commits the group. It waits for the group flush.
pub(crate) struct Approved<B: Batch>(Token<B>);

/// How an object leaves its merger, back to its member. All three steps give
/// this type, because a type for each step still needs a case for an answer
/// that the merger never gives that step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Exit {
    /// A group flush covered the object's work.
    Covered,
    /// The merger gave the object back with no group. The member runs it as
    /// its own.
    Returned,
    /// A failed group gave the object back. The member runs it alone.
    Fallback,
}

/// What a member reported to its merger. Its fields are private to this
/// module, and it is not `Copy`. So only the member writes a report.
#[derive(Default)]
pub(super) struct Report {
    /// The member reported `ready`. The vote stands after the member leaves.
    ready: bool,
    /// The member's token dropped. A leave before `ready` votes no.
    left: bool,
}

/// The member's hold on its member, and the only record of its place in the
/// protocol. Each step consumes the state that wraps the token, and gives
/// the next state or the object back. Until then the object waits in its
/// member, and the token owns it. The drop of a token leaves the merger, which
/// then ends the object by `abort` unless a group flush covered its work.
struct Token<B: Batch> {
    merger: Arc<Merger<B>>,
    member: usize,
}

impl Report {
    pub(super) fn ready(&self) -> bool {
        self.ready
    }

    pub(super) fn left(&self) -> bool {
        self.left
    }
}

impl<B: Batch> Merger<B> {
    /// The longest wait of a member in this merger: its linger, then the time
    /// that a group has beyond it. Both are at most the flush budget, so the
    /// sum cannot overflow.
    pub(crate) fn longest_wait(&self) -> Duration {
        self.linger + self.limit.get()
    }

    /// Members `object` with its `size` in the queue. Gives the object back
    /// when the merger closed, or when the subscription has no free member
    /// place.
    pub(crate) fn join(self: &Arc<Self>, object: B, size: MemberSize) -> Result<Queued<B>, B> {
        let link = Span::current().context().span().span_context().clone();
        let member = {
            let mut members = self.members.lock();
            let Some(&index) = members
                .free
                .last()
                .filter(|_| !members.closed && self.subscription.take_place())
            else {
                return Err(object);
            };
            members.free.pop();
            members.records[index] = Member {
                object: Some(object),
                link,
                ..Member::new(Instant::now())
            };
            members.queue.push_back((index, size));
            index
        };
        self.wake_task.notify_one();
        Ok(Queued(Token {
            merger: Arc::clone(self),
            member,
        }))
    }
}

impl<B: Batch> Queued<B> {
    /// Waits for the merger's vote. Gives a [`Voter`] when the group prepared,
    /// and the object otherwise.
    ///
    /// The member takes its object back and runs it as its own when `signal`
    /// fires, or when its linger ends while a group runs. Once a group
    /// holds the object, the member waits for the group.
    pub(crate) async fn vote(self, signal: Signal<'_>) -> Result<Voter<B>, (B, Exit)> {
        let Token { merger, member } = &self.0;
        let joined = merger.members.lock().records[*member].joined;
        let deadline = joined + merger.linger;
        let turn = loop {
            let mut woken = pin!(merger.wake_members[*member].notified());
            woken.as_mut().enable();
            if let Some(turn) = self.poll_vote(signal.should_cancel(), deadline) {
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

    /// Gives `Ok` when the group prepared. Takes the object with the merger's
    /// answer, or takes it back before a group holds it. `None` while the
    /// member must wait.
    fn poll_vote(&self, cancelled: bool, deadline: Instant) -> Option<Result<(), (B, Exit)>> {
        let Token { merger, member } = &self.0;
        let mut guard = merger.members.lock();
        let members = &mut *guard;
        match members.records[*member].answer.get() {
            Answer::Prepared | Answer::Approved => Some(Ok(())),
            Answer::Waiting => {
                // An object out of its member is in a merge. The merge task
                // wakes the member when the object is back.
                members.records[*member].object.as_ref()?;
                let flushing = !members.flushing.is_empty();
                let leave = cancelled || (flushing && Instant::now() >= deadline);
                if !leave || members.flushing.contains(member) {
                    return None;
                }
                // While a group runs, the merge task joins no member, so the
                // member takes its member out of the queue. Otherwise a group
                // can hold its work, and only the merge task ends a grouping.
                if flushing {
                    members.queue.retain(|&(index, _)| index != *member);
                }
                let object = members.records[*member].object.take();
                object.map(|object| Err((object, Exit::Returned)))
            }
            _ => members.out(*member).map(Err),
        }
    }
}

impl<B: Batch> Voter<B> {
    /// Reports `ready` with the proof of [`PhaseOneOk`], and waits for the
    /// decision. Gives a [`Approved`] when the group commits, and the
    /// object when the group failed before the commit.
    pub(crate) async fn ready(self, _joined: &PhaseOneOk) -> Result<Approved<B>, (B, Exit)> {
        self.0.merger.members.lock().records[self.0.member]
            .report
            .ready = true;
        self.0.merger.wake_task.notify_one();
        let decided = self.0.until(
            |members, member| match members.records[member].answer.get() {
                Answer::Approved | Answer::Covered | Answer::Returned(ReturnReason::NotFlushed) => {
                    Some(Ok(()))
                }
                _ => members.out(member).map(Err),
            },
        );
        decided.await.map(|()| Approved(self.0))
    }
}

impl<B: Batch> Approved<B> {
    /// Waits for the group flush, and takes the object back.
    pub(crate) async fn wait_for_flush(self) -> (B, Exit) {
        self.0.until(Members::out).await
    }
}

impl<B: Batch> Token<B> {
    /// Waits until `turn` gives the member's next move. `turn` runs under
    /// the member mutex, with the index of the member.
    async fn until<T>(&self, turn: impl Fn(&mut Members<B>, usize) -> Option<T>) -> T {
        loop {
            let mut woken = pin!(self.merger.wake_members[self.member].notified());
            woken.as_mut().enable();
            if let Some(next) = turn(&mut self.merger.members.lock(), self.member) {
                return next;
            }
            woken.await;
        }
    }
}

impl<B: Batch> Drop for Token<B> {
    fn drop(&mut self) {
        let mut members = self.merger.members.lock();
        members.records[self.member].report.left = true;
        members.free(self.member, &self.merger.subscription);
        drop(members);
        self.merger.wake_task.notify_one();
    }
}
