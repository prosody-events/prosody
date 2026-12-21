//! The removal of a finished timer from the deferred queue.

use std::sync::Arc;

use tracing::{error, warn};

use super::super::context::TimerDeferContext;
use super::super::replacement::Replacement;
use super::super::store::{TimerDeferStore, TimerRetryCompletionResult};
use super::TimerDeferHandler;
use crate::Key;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::DeferError;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};

/// The queue entry of a deferred timer whose reload succeeded. It waits for
/// the commit of the reload.
///
/// **Invariant:** the queue keeps the entry of a reload until the source of
/// that reload commits. Only a successful reload makes a `Completion`, and
/// only `after_commit` spends it. An attempt that ends without a commit drops
/// it, and the entry runs again.
#[derive(Debug)]
pub struct Completion {
    key: Key,
    /// The reloaded time, and the timer that the reload scheduled there.
    replacement: Arc<Replacement>,
}

impl Completion {
    /// The entry at the time of `replacement` in the queue of `key`.
    pub(super) fn new(key: Key, replacement: Arc<Replacement>) -> Self {
        Self { key, replacement }
    }
}

impl<T, S, D> TimerDeferHandler<T, S, D>
where
    T: FallibleHandler,
    S: TimerDeferStore,
    D: DeferralDecider,
{
    /// Removes the timer from the queue after a permanent failure or a
    /// corrupted entry. The timer write covers the next entry before the
    /// queue advances.
    pub(super) async fn complete_and_advance<C>(
        &self,
        context: &C,
        trigger: &Trigger,
    ) -> Result<(), DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        self.schedule_retry_timer(context, 0).await?;
        self.dequeue(context, &trigger.key, trigger.time).await
    }

    /// Removes the timer of `completion` from the queue after its source
    /// committed, and then schedules its replacement. Each step makes one
    /// attempt. After a failed removal, the retry timer fires again, and the
    /// dedup filter skips the timer. The replacement then takes its row.
    pub(super) async fn complete<C>(&self, context: &C, completion: Completion)
    where
        C: EventContext<Payload = T::Payload>,
    {
        let Completion { key, replacement } = completion;
        let time = replacement.time();
        if let Err(error) = self.dequeue(context, &key, time).await {
            warn!(
                key = %key,
                original_time = %time,
                topic = %self.topic,
                partition = self.partition,
                "Prosody cannot remove a completed deferred timer from its queue: {error:#}. \
                 The retry timer fires again, the dedup filter skips the timer, and Prosody \
                 removes it then."
            );
        }

        let Some(change) = replacement.change() else {
            return;
        };
        let timers = TimerDeferContext::new(context.clone(), self.store.clone(), key.clone());
        if let Err(error) = timers.apply_timers(&change).await {
            error!(
                key = %key,
                time = %time,
                topic = %self.topic,
                partition = self.partition,
                "Prosody cannot schedule the timer that a deferred timer scheduled at its own \
                 time: {error:#}. Prosody discards this timer. Schedule it again for this key \
                 and time."
            );
        }
    }

    /// Removes the timer at `time` from the queue of `key`. A covering retry
    /// timer exists already. An empty queue clears the timer, so a drained
    /// queue pays one timer insert and one clear. A stray retry timer on an
    /// empty queue reloads nothing. The fire consumes it, and the handler
    /// deletes the key.
    async fn dequeue<C>(
        &self,
        context: &C,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<(), DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let result = self
            .store
            .complete_retry_success(key, time)
            .await
            .map_err(DeferError::Store)?;

        if matches!(result, TimerRetryCompletionResult::Completed) {
            context
                .clear_scheduled(TimerType::DeferredTimer)
                .await
                .map_err(|e| DeferError::Timer(Box::new(e)))?;
        }

        Ok(())
    }
}
