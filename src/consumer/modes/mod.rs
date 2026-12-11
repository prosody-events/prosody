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
use crate::peer::Router;
use crate::subsystem::SubsystemName;
use std::marker::PhantomData;

/// Disables peer responses for one consumer.
pub(crate) struct NoResponses;

/// Enables peer responses for one subsystem.
pub(crate) struct Responding<'a, C, R> {
    router: &'a R,
    subsystem: SubsystemName,
    codec: PhantomData<fn() -> C>,
}

/// Builds one consumer's response-specific provider around the leaf `L`, and
/// names the subsystem it answers result requests for.
pub(crate) trait ResponsePolicy<L>
where
    L: FallibleHandler + Clone,
{
    type Provider: FallibleHandlerProvider<Handler: CallHandler<Payload = L::Payload>>;

    fn request_subsystem(&self) -> Option<&SubsystemName>;
    fn into_provider(self, leaf: L) -> Self::Provider;
}

impl<L> ResponsePolicy<L> for NoResponses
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

impl<'a, C, R> Responding<'a, C, R> {
    pub(crate) const fn new(router: &'a R, subsystem: SubsystemName) -> Self {
        Self {
            router,
            subsystem,
            codec: PhantomData,
        }
    }
}

/// The respond layer wraps the user's handler inside the leaf, so each answer
/// goes out with the held work of its call.
impl<C, R, H, T, O> ResponsePolicy<LeafHandler<H, T, O>> for Responding<'_, C, R>
where
    C: Codec<Payload = H::Output>,
    R: Router,
    H: FallibleHandler + Clone,
    H::Output: Sync + 'static,
    H::Error: Sync + 'static,
    T: Tables,
    O: Outbox<H::Payload>,
{
    type Provider = FallibleCloneProvider<
        LeafHandler<RespondHandler<H, C, R::Response>, T, Answering<O, R::Response>>,
    >;

    fn request_subsystem(&self) -> Option<&SubsystemName> {
        Some(&self.subsystem)
    }

    fn into_provider(self, leaf: LeafHandler<H, T, O>) -> Self::Provider {
        FallibleCloneProvider::new(respond(leaf, self.router.response(), self.subsystem))
    }
}
