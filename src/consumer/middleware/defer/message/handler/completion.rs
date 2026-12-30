//! The removal of a finished message from the deferred queue.

use tracing::warn;

use super::MessageDeferHandler;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::Covered;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::loader::MessageLoader;
use crate::{Key, Offset};

/// The queue entry of a deferred message that finished.
///
/// **Invariant:** the queue keeps the entry of a successful reload until the
/// source of that reload commits. `after_commit` then spends the `Completion`.
/// An attempt that ends without a commit drops it, and the entry runs again. A
/// permanent failure spends its `Completion` at once.
#[derive(Debug)]
pub struct Completion {
    pub(super) key: Key,
    pub(super) offset: Offset,
}

impl Completion {
    /// The entry at `offset` in the queue of `key`.
    pub(super) fn new(_: Covered, key: Key, offset: Offset) -> Self {
        Self { key, offset }
    }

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
        if let Err(error) = handler.dequeue(context, &self).await {
            warn!(
                key = %self.key,
                offset = self.offset,
                topic = %handler.topic,
                partition = handler.partition,
                "Prosody cannot remove a completed deferred message from its queue: {error:#}. \
                 The retry timer fires again, the dedup filter skips the message, and Prosody \
                 removes it then."
            );
        }
    }
}
