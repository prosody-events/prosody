//! The fire of a deferred key's retry timer as a reload run.

use std::future::Future;

use tokio::sync::watch;

use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::SettlementHandler;
use crate::consumer::middleware::defer::message::handler::Before;
use crate::consumer::partition::{Runs, ShutdownPhase};
use crate::error::RetryAlert;
use crate::timers::Trigger;

/// A stack that can process the retry timer of a deferred key as a reload
/// run: up to the run limit of queued messages of the key as one run.
///
/// Only two layers implement it. The message defer layer drives the fire over
/// an inner [`RunHandler`](super::RunHandler), and the retry layer forwards
/// it. So only a stack with a defer queue can select the fire strategy of the
/// partition.
pub(crate) trait FireHandler: SettlementHandler {
    /// One run attempt of `fire`, in its own session. The dispatch that owns
    /// the fired trigger acts on the answer.
    fn on_fire<C>(
        &self,
        context: C,
        fire: Fire<'_>,
    ) -> impl Future<Output = Fired<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>;

    /// The partition's alert for a fire that a terminal error aborts. The
    /// outermost retry layer owns it, so a reload run and a single reload
    /// share one alert. A stack with no retry layer has none.
    fn abort_alert(&self) -> Option<&RetryAlert>;
}

/// One run attempt of a fire.
pub(crate) struct Fire<'a> {
    /// The fired trigger of the key's retry timer.
    pub(crate) trigger: &'a Trigger,
    /// The run strategy of the partition, which bounds the calls of the run.
    pub(crate) runs: Runs,
    /// The end of a shorter run: the message whose call failed in the run
    /// attempt before it. `None` for the first run attempt.
    pub(crate) before: Option<Before>,
    /// The shutdown phase of the partition, so the run can stop at a drain.
    pub(crate) shutdown: watch::Receiver<ShutdownPhase>,
}

/// How one run attempt of a fire ended.
///
/// `Settle` never holds a transient error. The defer layer returns each
/// transient error, and each nonterminal failed write of its own, through
/// [`Again::Alone`]. The retry loop of the single reload then owns it. A
/// terminal failed write of the layer abandons the fire.
pub(crate) enum Fired<O, E> {
    /// The fire has one result. Settle takes it with the trigger as its only
    /// source. An error is only the permanent error of the head, with its
    /// completion token.
    Settle(Result<O, E>),
    /// Nothing settles. Each result gets `after_abort`, newest first. Then
    /// the fire runs again in a new session.
    Again(Vec<Result<O, E>>, Again),
    /// A terminal error or shutdown stopped the attempt. Each result gets
    /// `after_abort`, and the trigger fires again after redelivery.
    Abandoned(Vec<Result<O, E>>),
}

/// How a fire runs again after a run attempt that settled nothing.
pub(crate) enum Again {
    /// As a single reload of the head, through `on_timer` and its retry
    /// loop.
    Alone,
    /// As a shorter run that ends before the message whose call failed.
    Shorter(Before),
}
