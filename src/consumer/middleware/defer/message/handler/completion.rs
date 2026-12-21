//! The removal of a finished message from the deferred queue.

use tracing::warn;

use super::MessageDeferHandler;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::{DeferError, DeferResult};
use crate::consumer::middleware::defer::message::store::{
    MessageDeferStore, MessageRetryCompletionResult,
};
use crate::loader::MessageLoader;
use crate::timers::TimerType;
use crate::{Key, Offset};

/// The queue entry of a deferred message whose reload succeeded. It waits
/// for the commit of the reload.
///
/// **Invariant:** the queue keeps the entry of a reload until the source of
/// that reload commits. Only a successful reload makes a `Completion`, and
/// only `after_commit` spends it. An attempt that ends without a commit drops
/// it, and the entry runs again.
#[derive(Debug)]
pub struct Completion {
    key: Key,
    offset: Offset,
}

impl Completion {
    /// The entry at `offset` in the queue of `key`.
    pub(super) fn new(key: Key, offset: Offset) -> Self {
        Self { key, offset }
    }
}

impl Completion {
    /// Removes the message from the queue after its source committed. It
    /// makes one attempt. After a failure, the retry timer fires again, and
    /// the dedup filter skips the message.
    pub(super) async fn finish<T, M, L, D, C>(
        self,
        handler: &MessageDeferHandler<T, M, L, D>,
        context: &C,
    ) where
        T: FallibleHandler<Payload = L::Payload>,
        M: MessageDeferStore,
        L: MessageLoader + 'static,
        D: DeferralDecider,
        C: EventContext<Payload = T::Payload>,
    {
        let Self { key, offset } = self;
        if let Err(error) = dequeue(handler, context, &key, offset).await {
            warn!(
                key = %key,
                offset = offset,
                topic = %handler.topic,
                partition = handler.partition,
                "Prosody cannot remove a completed deferred message from its queue: {error:#}. \
                 The retry timer fires again, the dedup filter skips the message, and Prosody \
                 removes it then."
            );
        }
    }
}

/// Removes the message at `offset` from the queue of `message_key`. A
/// covering retry timer exists already. An empty queue clears the timer, so a
/// drained queue pays one timer insert and one clear. A stray retry timer on
/// an empty queue reloads nothing. The fire consumes it, and the handler
/// deletes the key.
pub(super) async fn dequeue<T, M, L, D, C>(
    handler: &MessageDeferHandler<T, M, L, D>,
    context: &C,
    message_key: &Key,
    offset: Offset,
) -> DeferResult<(), M::Error, T::Error, L::Error>
where
    T: FallibleHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    C: EventContext<Payload = T::Payload>,
{
    let result = handler
        .store
        .complete_retry_success(message_key, offset)
        .await
        .map_err(DeferError::Store)?;

    if matches!(result, MessageRetryCompletionResult::Completed) {
        context
            .clear_scheduled(TimerType::DeferredMessage)
            .await
            .map_err(|e| DeferError::Timer(Box::new(e)))?;
    }

    Ok(())
}
