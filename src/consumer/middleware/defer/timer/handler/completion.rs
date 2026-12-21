//! The removal of a finished timer from the deferred queue.

use tracing::warn;

use super::super::store::TimerDeferStore;
use super::TimerDeferHandler;
use crate::Key;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::timers::{Trigger, datetime::CompactDateTime};

/// The queue entry of a deferred timer whose reload succeeded. It waits for
/// the commit of the reload.
///
/// **Invariant:** the queue keeps the entry of a successful reload until the
/// source of that reload commits. Only a successful reload makes a
/// `Completion`, and only `after_commit` spends it. An attempt that ends
/// without a commit drops it, and the entry runs again.
#[derive(Debug)]
pub struct Completion {
    key: Key,
    time: CompactDateTime,
    tag: i32,
}

impl Completion {
    /// Only the original tag can complete the row.
    pub(super) fn new(trigger: &Trigger) -> Self {
        Self {
            key: trigger.key.clone(),
            time: trigger.time,
            tag: trigger.tag,
        }
    }

    /// Advance the queue once. If the reply is lost, the covering retry
    /// reads the eligible tag again.
    pub(super) async fn finish<T, S, D, C>(
        self,
        handler: &TimerDeferHandler<T, S, D>,
        context: &C,
    ) -> Key
    where
        T: FallibleHandler,
        S: TimerDeferStore,
        D: DeferralDecider,
        C: EventContext<Payload = T::Payload>,
    {
        let Self { key, time, tag } = self;
        if let Err(error) = handler.dequeue(context, &key, time, tag).await {
            warn!(
                key = %key,
                original_time = %time,
                topic = %handler.topic,
                partition = handler.partition,
                "Prosody cannot confirm the completion of a deferred timer. \
                 The retry reads the queue again. Error: {error:#}"
            );
        }
        key
    }
}
