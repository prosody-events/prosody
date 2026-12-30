//! The removal of a finished message from the deferred queue.

use tracing::warn;

use super::MessageDeferHandler;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::loader::MessageLoader;
use crate::{Key, Offset};

/// The prefix to remove when a reload commits. A single call removes
/// it in its commit hook. A run waits for settlement of all its calls.
/// An abandoned attempt leaves every entry in the queue.
#[derive(Debug)]
pub struct Completion {
    key: Key,
    offset: Offset,
    pub(super) last: Offset,
    pub(super) retry: Option<Offset>,
}

impl Completion {
    /// The entry at `offset` in the queue of `key`.
    pub(super) fn new(key: Key, offset: Offset) -> Self {
        Self {
            key,
            offset,
            last: offset,
            retry: None,
        }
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
        let Self {
            key,
            offset,
            last,
            retry,
        } = self;
        if let Err(error) = handler.dequeue(context, &key, offset, last, retry).await {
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
