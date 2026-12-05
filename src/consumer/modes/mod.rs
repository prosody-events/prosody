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
use crate::batch::Flushed;
use crate::consumer::decode::{IgnoreRequests, ResultRequestReader};
use crate::consumer::middleware::providers::FallibleCloneProvider;
use crate::consumer::middleware::respond::{RespondHandler, Responder};
use crate::consumer::middleware::run::RunCall;
use crate::consumer::middleware::{FallibleHandler, FallibleHandlerProvider, SettlementHandler};
use crate::peer::Router;
use crate::subsystem::SubsystemName;
use std::marker::PhantomData;
use std::sync::Arc;

/// Disables peer responses for one consumer.
pub(crate) struct NoResponses;

/// Enables peer responses for one subsystem.
pub(crate) struct Responding<'a, C, R> {
    router: &'a R,
    subsystem: SubsystemName,
    codec: PhantomData<fn() -> C>,
}

/// Builds one consumer's response-specific provider and result-request reader
/// around the leaf `L`.
pub(crate) trait ResponsePolicy<L>
where
    L: FallibleHandler + Clone,
{
    type Provider: FallibleHandlerProvider<
        Handler: FallibleHandler<Payload = L::Payload> + SettlementHandler + RunCall,
    >;
    type Requests: ResultRequestReader + 'static;

    fn request_subsystem(&self) -> Option<&SubsystemName>;
    fn into_parts(self, leaf: L) -> (Self::Provider, Self::Requests);
}

impl<L> ResponsePolicy<L> for NoResponses
where
    L: RunCall + Clone,
{
    type Provider = FallibleCloneProvider<L>;
    type Requests = IgnoreRequests;

    fn request_subsystem(&self) -> Option<&SubsystemName> {
        None
    }

    fn into_parts(self, leaf: L) -> (Self::Provider, Self::Requests) {
        (FallibleCloneProvider::new(leaf), IgnoreRequests)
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

impl<C, R, L, O, P> ResponsePolicy<L> for Responding<'_, C, R>
where
    C: Codec<Payload = O>,
    R: Router,
    L: RunCall<Output = Flushed<O, P>> + Clone,
    L::Error: Sync + 'static,
    O: Send + Sync + 'static,
    P: Send,
{
    type Provider = FallibleCloneProvider<RespondHandler<L, C, R::Response>>;
    type Requests = SubsystemName;

    fn request_subsystem(&self) -> Option<&SubsystemName> {
        Some(&self.subsystem)
    }

    fn into_parts(self, leaf: L) -> (Self::Provider, Self::Requests) {
        let responder = Arc::new(Responder::new(
            self.router.response(),
            self.subsystem.clone(),
        ));
        (
            FallibleCloneProvider::new(RespondHandler::new(leaf, responder)),
            self.subsystem,
        )
    }
}
