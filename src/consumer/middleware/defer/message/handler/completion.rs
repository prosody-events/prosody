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

/// A reload removes this prefix after its source commits and before
/// the inner hooks run. An abandoned attempt keeps the entire queue.
#[derive(Debug)]
pub struct Completion {
    pub(super) key: Key,
    pub(super) last: Offset,
    pub(super) retry: Option<Offset>,
}

impl Completion {
    /// The committed prefix through `last`.
    pub(super) fn new(_: Covered, key: Key, last: Offset) -> Self {
        Self {
            key,
            last,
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
        if context.is_shutdown() {
            return;
        }
        let key = &self.key;
        if let Err(error) = handler.dequeue(context, &self).await {
            warn!(%key, offset = self.last, topic = %handler.topic, partition = handler.partition,
                "Prosody cannot remove the deferred prefix. The retry timer covers it. {error:#}");
        }
    }
}
