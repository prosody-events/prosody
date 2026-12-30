//! The removal of a finished timer from the deferred queue.

use tracing::warn;

use super::TimerDeferHandler;
use crate::Key;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::Covered;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::timers::datetime::CompactDateTime;

/// The queue entry of a deferred timer that finished.
///
/// **Invariant:** the queue keeps the entry of a successful retry until the
/// source of that retry commits. `after_commit` then spends the `Completion`.
/// An attempt that ends without a commit drops it, and the entry runs again. A
/// permanent failure spends its `Completion` at once.
#[derive(Debug)]
pub struct Completion {
    pub(super) key: Key,
    pub(super) time: CompactDateTime,
}

impl Completion {
    /// The entry at `time` in the queue of `key`.
    pub(in crate::consumer::middleware::defer::timer) fn new(
        _: Covered,
        key: Key,
        time: CompactDateTime,
    ) -> Self {
        Self { key, time }
    }

    /// Removes the timer from the queue after its source committed. It makes
    /// one attempt. After a failure, the entry can run again.
    pub(super) async fn finish<T, S, D, C>(self, handler: &TimerDeferHandler<T, S, D>, context: &C)
    where
        T: FallibleHandler,
        S: TimerDeferStore,
        D: DeferralDecider,
        C: EventContext<Payload = T::Payload>,
    {
        if let Err(error) = handler.dequeue(context, &self).await {
            warn!(
                key = %self.key,
                time = %self.time,
                topic = %handler.topic,
                partition = handler.partition,
                "Prosody cannot finish the removal of a completed deferred timer: {error:#}. The \
                 retry timer fires again. If the timer is still in the queue, it runs again."
            );
        }
    }
}
