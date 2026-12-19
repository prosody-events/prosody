//! The answers that the calls of an attempt hold. Each answers a message that
//! requests a result, and it goes out in the flush that applies the other
//! held work of its call.

use super::super::{BatchAccessError, CancelSignal};
use super::Outbox;
use crate::consumer::event_context::EventContext;
use crate::peer::metrics::PeerMetrics;
use crate::peer::response::headers::RequestDeadline;
use crate::peer::response::sender::{
    DropReason, PeerMetricSource, PreparedResponse, ResponseRoute, deliver_response,
};
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use futures::{StreamExt, stream};
use opentelemetry::Context;
use smallvec::SmallVec;
use tokio::task::coop::cooperative;

/// One framed answer, with the trace of the message that requested it.
///
/// The respond layer frames an answer from the output of a call that returned
/// `Ok`, and holds it. It sends the answer of a final failure at once.
///
/// An answer that drops before its delivery starts counts as
/// [`DropReason::Stopped`]. A split run, a run that runs again, a dropped
/// attempt, and the discard of its own call drop held answers in this way.
pub struct Answer {
    pub(crate) response: PreparedResponse,
    pub(crate) trace: Context,
    pub(crate) deadline: RequestDeadline,
    pub(crate) unsent: Unsent,
}

/// The held answers since the last commit. Each call holds at most one, so a
/// flush holds at most one answer for each call of its run.
pub(crate) type Answers = SmallVec<[Answer; 1]>;

/// The count of a held answer that never starts its delivery. Its drop
/// counts one [`DropReason::Stopped`], unless the delivery started.
pub(crate) struct Unsent(Option<PeerMetrics>);

impl Answer {
    /// Delivers this answer through `route`, until `stop` completes.
    pub(crate) async fn deliver<R>(self, route: &R, stop: impl Future<Output = ()>)
    where
        R: ResponseRoute + PeerMetricSource,
    {
        let Self {
            response,
            trace,
            deadline,
            mut unsent,
        } = self;
        unsent.0 = None;
        deliver_response(route, response, trace, deadline, stop).await;
    }
}

impl Unsent {
    /// The count of an answer whose drop reports to `metrics`.
    pub(crate) fn new(metrics: &PeerMetrics) -> Self {
        Self(Some(metrics.clone()))
    }
}

impl Drop for Unsent {
    fn drop(&mut self) {
        if let Some(metrics) = self.0.take() {
            DropReason::Stopped.record(&metrics);
        }
    }
}

/// Delivers every one of `answers` through `outbox`, concurrently and in no
/// order. No answer waits for another. A delivery ends when `cancel` fires.
/// `answers` must not be empty, because an unordered buffer of zero futures
/// never ends.
pub(crate) async fn deliver_all<P, O>(answers: Answers, outbox: &O, cancel: CancelSignal<'_>)
where
    O: Outbox<P>,
{
    let count = answers.len();
    stream::iter(answers)
        .map(|answer| cooperative(outbox.answer(answer, cancel)))
        .buffer_unordered(count)
        .collect::<()>()
        .await;
}

/// Holds `answer` in the open attempt of the handler call of `context`,
/// beside the sends of the call. The next flush of the attempt delivers it.
/// The session of a [`HoldingContext`](crate::batch::HoldingContext) carries
/// the scope of its call, as for a send.
///
/// # Errors
///
/// `Terminated` when the call of `context` ended, or when `context` has no
/// session.
pub(crate) fn hold_answer<C: EventContext>(
    context: &C,
    answer: Answer,
) -> Result<(), BatchAccessError> {
    context
        .state(Registered::new(LifecycleAccess))
        .map_err(|_| BatchAccessError::Terminated)?
        .attempt_view()
        .held_work(|held| held.answer(answer))
}
