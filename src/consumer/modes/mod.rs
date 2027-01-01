//! The four ways a consumer is constructed, one submodule per strategy.
//!
//! `direct` dispatches straight to the handler with no middleware. `pipeline`
//! retries and defers. `low_latency` routes exhausted failures to a topic.
//! `best_effort` logs them and moves on.
//!
//! Each constructor is an inherent method on [`ProsodyConsumer`], defined in
//! the module that owns its wiring. `clippy::multiple_inherent_impl` fires on
//! inherent impls sharing a self type across files, so one module-level
//! expectation covers the whole subtree.
//!
//! [`ProsodyConsumer`]: crate::consumer::ProsodyConsumer

#![expect(
    clippy::multiple_inherent_impl,
    reason = "one impl per mode module keeps each constructor beside its wiring"
)]

mod best_effort;
mod direct;
mod low_latency;
mod pipeline;

use crate::Codec;
use crate::batch::{Outbox, Tables};
use crate::consumer::middleware::providers::{FallibleCloneProvider, LeafHandler};
use crate::consumer::middleware::respond::{Answering, RespondHandler, respond};
use crate::consumer::middleware::run::CallHandler;
use crate::consumer::middleware::{FallibleHandler, FallibleHandlerProvider};
use crate::high_level::{ClientHandler, MessageCodec, ResponseCodec};
use crate::loader::KafkaLoader;
use crate::peer::Router;
use crate::query::{self, Subscriptions};
use crate::subsystem::SubsystemName;
use rdkafka::ClientConfig;

/// Disables peer responses for one consumer.
pub(crate) struct NoResponses;

/// Enables peer responses for one subsystem.
pub(crate) struct Responding<'a, R> {
    router: &'a R,
    subsystem: SubsystemName,
}

/// Builds one consumer's response-specific provider around the leaf `L`, and
/// names the subsystem it answers result requests for.
pub(crate) trait ResponsePolicy<L, M: Codec>
where
    L: FallibleHandler + Clone,
{
    type Provider: FallibleHandlerProvider<Handler: CallHandler<Payload = L::Payload>>;

    fn queries(
        &self,
        _leaf: &L,
        _loader: Option<KafkaLoader<M>>,
        _kafka: &ClientConfig,
    ) -> Option<Subscriptions> {
        None
    }
    fn request_subsystem(&self) -> Option<&SubsystemName>;
    fn into_provider(self, leaf: L) -> Self::Provider;
}

impl<L, M: Codec> ResponsePolicy<L, M> for NoResponses
where
    L: CallHandler + Clone,
{
    type Provider = FallibleCloneProvider<L>;

    fn request_subsystem(&self) -> Option<&SubsystemName> {
        None
    }

    fn into_provider(self, leaf: L) -> Self::Provider {
        FallibleCloneProvider::new(leaf)
    }
}

impl<'a, R> Responding<'a, R> {
    pub(crate) const fn new(router: &'a R, subsystem: SubsystemName) -> Self {
        Self { router, subsystem }
    }
}

/// The respond layer wraps the user's handler inside the leaf, so each answer
/// goes out with the held work of its call.
impl<R, H, T, O> ResponsePolicy<LeafHandler<H, T, O>, MessageCodec<H>> for Responding<'_, R>
where
    R: Router,
    H: ClientHandler + Clone,
    H::Payload: Clone,
    H::Output: Sync + 'static,
    H::Error: Sync + 'static,
    T: Tables,
    O: Outbox<H::Payload>,
{
    type Provider = FallibleCloneProvider<
        LeafHandler<RespondHandler<H, ResponseCodec<H>, R::Response>, T, Answering<O, R::Response>>,
    >;

    fn queries(
        &self,
        leaf: &LeafHandler<H, T, O>,
        loader: Option<KafkaLoader<MessageCodec<H>>>,
        kafka: &ClientConfig,
    ) -> Option<Subscriptions> {
        let routes = self.router.producer().queries?;
        Some(query::subscribe(
            leaf.handler.clone(),
            kafka.clone(),
            loader?,
            routes,
            self.subsystem.clone(),
        ))
    }

    fn request_subsystem(&self) -> Option<&SubsystemName> {
        Some(&self.subsystem)
    }

    fn into_provider(self, leaf: LeafHandler<H, T, O>) -> Self::Provider {
        FallibleCloneProvider::new(respond(leaf, self.router.response(), self.subsystem))
    }
}
