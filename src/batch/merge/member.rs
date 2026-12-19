//! The member side of a merger: the join, and tokens whose types give the
//! order of the protocol. A member waits for the group pre-flush, reports
//! `ready` only with [`PhaseOneOk`], and waits for the group flush only after
//! the merger approves the group.

use super::{Answer, Member, Members, Merger};
use crate::batch::tables::PhaseOneOk;
use crate::batch::{Batch, CancelSignal, MemberSize};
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

/// The time from a member's join to the group pre-flush, or to the return of
/// its object.
static WAIT: LazyLock<Histogram<f64>> = LazyLock::new(|| {
    meter("prosody")
        .f64_histogram("prosody.batch.group.wait")
        .with_description("Time from a member's join to the pre-flush of its group")
        .with_unit("s")
        .build()
});

/// A member that waits for the group pre-flush of its merger.
pub(crate) struct Queued<B: Batch>(Token<B>);

/// A member whose group ran its pre-flush. It reports `ready` or leaves.
pub(crate) struct PreFlushedMember<B: Batch>(Token<B>);

/// A member whose merger approved the group. It waits for the group flush.
pub(crate) struct Approved<B: Batch>(Token<B>);

/// How an object leaves its merger, back to its member. All three steps give
/// this type.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Exit {
    /// A group flush covered the object's work.
    Covered,
    /// The merger gave the object back with no group. The member runs the
    /// object as its own.
    Returned,
    /// The group failed before approval. The member runs its object alone.
    NotApproved,
    /// No group flush succeeded after the approval. The member runs its
    /// pre-flush and flushes its object alone in phase 2.
    NotFlushed,
}

/// What a member reported to its merger. Its fields are private to this
/// module, and it is not `Copy`. Only the member writes a report.
#[derive(Default)]
pub(super) struct Report {
    /// The member reported `ready`. The report stands after the member leaves.
    ready: bool,
    /// The member's token dropped. A member that leaves before `ready`
    /// rejects the group pre-flush.
    left: bool,
}

/// The claim of a member on its record, and the only evidence of its place in
/// the protocol. Each step consumes the state that wraps the token, and
/// returns the next state or the object. Until then the object waits in its
/// record, and the token owns it.
///
/// Dropping the token removes the member from the merger. The merger then
/// aborts the object, unless a group flush covered its work.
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
    /// The longest wait of a member in this merger: its `max_wait`, then the
    /// time that a group has beyond it. Both are at most the flush budget, so
    /// the sum cannot overflow.
    pub(crate) fn longest_wait(&self) -> Duration {
        self.max_wait + self.budget.get()
    }

    /// Puts `object` with its `size` in the queue. Returns the object when the
    /// merger has closed, or when the subscription has no free group capacity.
    pub(crate) fn join(self: &Arc<Self>, object: B, size: MemberSize) -> Result<Queued<B>, B> {
        let link = Span::current().context().span().span_context().clone();
        let member = {
            let mut members = self.members.lock();
            let Some(&index) = members
                .free
                .last()
                .filter(|_| !members.closed && members.subscription.reserve())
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
    /// Waits for the group pre-flush of the merger. Returns a
    /// [`PreFlushedMember`] when the group ran its pre-flush, and the object
    /// otherwise.
    ///
    /// The member takes its object back and runs it as its own when `cancel`
    /// has fired, or when its `max_wait` ends while a group runs. Once a group
    /// holds the object, the member waits for the group.
    pub(crate) async fn wait_pre_flushed(
        self,
        cancel: CancelSignal<'_>,
    ) -> Result<PreFlushedMember<B>, (B, Exit)> {
        let Token { merger, member } = &self.0;
        let joined = merger.members.lock().records[*member].joined;
        let deadline = joined + merger.max_wait;
        let turn = loop {
            let mut woken = pin!(merger.wake_members[*member].notified());
            woken.as_mut().enable();
            if let Some(turn) = self.poll_pre_flushed(cancel.should_cancel(), deadline) {
                break turn;
            }
            select! {
                () = woken => {}
                () = sleep_until(deadline), if Instant::now() < deadline => {}
                () = cancel.on_cancel(), if !cancel.should_cancel() => {}
            }
        };
        WAIT.record(joined.elapsed().as_secs_f64(), &[]);
        turn.map(|()| PreFlushedMember(self.0))
    }

    /// Returns `Ok` when the group ran its pre-flush. Takes the object with the
    /// answer of the merger, or takes it back before a group holds it. `None`
    /// while the member must wait.
    fn poll_pre_flushed(
        &self,
        cancelled: bool,
        deadline: Instant,
    ) -> Option<Result<(), (B, Exit)>> {
        let Token { merger, member } = &self.0;
        let mut guard = merger.members.lock();
        let members = &mut *guard;
        match members.records[*member].answer.get() {
            Answer::PreFlushed | Answer::Approved => Some(Ok(())),
            Answer::Waiting => {
                // An object out of its record is in a merge. The merge task
                // wakes the member when the object is back.
                members.records[*member].object.as_ref()?;
                let flushing = !members.flushing.is_empty();
                let leave = cancelled || (flushing && Instant::now() >= deadline);
                if !leave || members.flushing.contains(member) {
                    return None;
                }
                // While a group runs, the merge task adds no member to a group,
                // so the member takes itself out of the queue. Otherwise a
                // group can already hold its work. Only the merge task can
                // ungroup members.
                if flushing {
                    members.queue.retain(|&(index, _)| index != *member);
                }
                let object = members.records[*member].object.take();
                object.map(|object| Err((object, Exit::Returned)))
            }
            Answer::Exit(_) => members.out(*member).map(Err),
        }
    }
}

impl<B: Batch> PreFlushedMember<B> {
    /// Reports `ready` with the proof of [`PhaseOneOk`], and waits for the
    /// approval. Returns an [`Approved`] when the merger approves the group,
    /// and the object when the group failed before approval.
    pub(crate) async fn ready(self, _joined: &PhaseOneOk) -> Result<Approved<B>, (B, Exit)> {
        self.0.merger.members.lock().records[self.0.member]
            .report
            .ready = true;
        self.0.merger.wake_task.notify_one();
        let decided = self.0.until(
            |members, member| match members.records[member].answer.get() {
                Answer::Approved | Answer::Exit(Exit::Covered | Exit::NotFlushed) => Some(Ok(())),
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
    /// Waits until `turn` returns a value. `turn` runs under the mutex of the
    /// members, with the index of the member.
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
        members.free(self.member);
        drop(members);
        self.merger.wake_task.notify_one();
    }
}
