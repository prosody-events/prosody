//! Peer responses and queries carry W3C trace context and baggage in gRPC
//! metadata.

use crate::propagator::new_propagator;
use opentelemetry::Context;
use opentelemetry::propagation::{
    Extractor, Injector, TextMapCompositePropagator, TextMapPropagator,
};
use std::sync::LazyLock;
use tonic::metadata::{Ascii, KeyRef, MetadataKey, MetadataMap, MetadataValue};
use tracing::debug;

static PROPAGATOR: LazyLock<TextMapCompositePropagator> = LazyLock::new(new_propagator);

struct MetadataInjector<'a>(&'a mut MetadataMap);
struct MetadataExtractor<'a>(&'a MetadataMap);

impl Injector for MetadataInjector<'_> {
    /// A propagator's key and value are always printable ASCII, so neither
    /// conversion fails for a well-formed context. A broken trace must never
    /// fail a delivery, so a rejected pair is logged and left out.
    fn set(&mut self, key: &str, value: String) {
        let Ok(name) = MetadataKey::<Ascii>::from_bytes(key.as_bytes()) else {
            debug!(key, "a propagation key is not valid gRPC metadata");
            return;
        };
        let Ok(value) = MetadataValue::try_from(value) else {
            debug!(key, "a propagation value is not valid gRPC metadata");
            return;
        };
        drop(self.0.insert(name, value));
    }
}

impl Extractor for MetadataExtractor<'_> {
    /// A value that is not printable ASCII carries no context this build can
    /// read. Dropping it silently would lose a peer's trace with no sign of
    /// why, so the rejection is logged, mirroring [`MetadataInjector::set`].
    fn get(&self, key: &str) -> Option<&str> {
        let Ok(value) = self.0.get(key)?.to_str() else {
            debug!(key, "a propagation value is not readable gRPC metadata");
            return None;
        };
        Some(value)
    }

    /// Binary metadata carries no propagation, so only the ASCII keys are
    /// offered.
    fn keys(&self) -> Vec<&str> {
        self.0
            .keys()
            .filter_map(|key| match key {
                KeyRef::Ascii(name) => Some(name.as_str()),
                KeyRef::Binary(_) => None,
            })
            .collect()
    }
}

pub(super) fn inject(metadata: &mut MetadataMap, context: &Context) {
    PROPAGATOR.inject_context(context, &mut MetadataInjector(metadata));
}

pub(super) fn extract(metadata: &MetadataMap) -> Context {
    PROPAGATOR.extract(&MetadataExtractor(metadata))
}
