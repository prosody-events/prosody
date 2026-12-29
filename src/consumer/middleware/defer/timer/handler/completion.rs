//! The removal of a finished timer from the deferred queue.

use tracing::warn;

use super::TimerDeferHandler;
use crate::Key;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::DeferError;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::timers::datetime::CompactDateTime;

/// The queue entry of a deferred timer whose retry succeeded. It waits for
/// the commit of the retry.
///
/// **Invariant:** the queue keeps the entry of a successful retry until the
/// source of that retry commits. Only a successful retry makes a
/// `Completion`, and only `after_commit` spends it. An attempt that ends
/// without a commit drops it, and the entry runs again.
///
/// After a failed removal, the entry runs again after a backoff. The delay
/// does not grow while the removal keeps failing, because the store that
/// rejects the removal also holds the retry count.
#[derive(Debug)]
pub struct Completion {
    key: Key,
    time: CompactDateTime,
    retry_count: u32,
}

impl Completion {
    /// The entry at `time` in the queue of `key`, whose stored retry count was
    /// `retry_count` when the retry ran.
    pub(in crate::consumer::middleware::defer::timer) fn new(
        key: Key,
        time: CompactDateTime,
        retry_count: u32,
    ) -> Self {
        Self {
            key,
            time,
            retry_count,
        }
    }

    /// Removes the timer from the queue after its source committed. It makes
    /// one attempt. If the store rejects the removal, it delays the armed
    /// retry timer by the next backoff.
    pub(super) async fn finish<T, S, D, C>(self, handler: &TimerDeferHandler<T, S, D>, context: &C)
    where
        T: FallibleHandler,
        S: TimerDeferStore,
        D: DeferralDecider,
        C: EventContext<Payload = T::Payload>,
    {
        let Self {
            key,
            time,
            retry_count,
        } = self;
        let Err(error) = handler.dequeue(context, &key, time).await else {
            return;
        };
        warn!(
            key = %key,
            time = %time,
            topic = %handler.topic,
            partition = handler.partition,
            "Prosody cannot finish the removal of a completed deferred timer: {error:#}. The \
             retry timer fires again. If the timer is still in the queue, it runs again."
        );

        // Any other error left an empty queue. Its retry timer deletes the key.
        if matches!(error, DeferError::Store(_))
            && let Err(error) = handler
                .schedule_retry_timer(context, retry_count.saturating_add(1))
                .await
        {
            warn!(
                key = %key,
                time = %time,
                topic = %handler.topic,
                partition = handler.partition,
                "Prosody cannot delay the retry timer of a deferred timer: {error:#}. The timer \
                 that is already scheduled stays, so the retry can run without a delay."
            );
        }
    }
}
