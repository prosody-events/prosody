//! The bytes of the headers that the producer adds to a record.

use crate::SOURCE_SYSTEM_HEADER;
use crate::propagator::new_propagator;
use crate::record::{RECORD_ID_HEADER, RecordId};
use opentelemetry::Context;
use opentelemetry::propagation::{Injector, TextMapCompositePropagator, TextMapPropagator};
use std::sync::LazyLock;

const TRACEPARENT: &str = "traceparent";
/// The length of a W3C trace parent value.
const TRACEPARENT_VALUE: usize = 55;
const TRACESTATE: &str = "tracestate";

static PROPAGATOR: LazyLock<TextMapCompositePropagator> = LazyLock::new(new_propagator);

/// Counts the bytes of each header that a propagator sets.
#[derive(Default)]
struct Count {
    bytes: usize,
    parent: bool,
}

impl Injector for Count {
    fn set(&mut self, key: &str, value: String) {
        self.bytes += key.len() + value.len();
        self.parent |= key == TRACEPARENT;
    }
}

/// The bytes of the headers that the producer adds to one record: the name
/// and value of the source system, the record id, and the trace headers of
/// `context`. Each record and each allowance for these headers uses it.
///
/// It never undercounts. When `context` has no trace parent, it still counts
/// a trace parent and an empty trace state, because the send span can start
/// a trace. The baggage and the trace state of `context` have no fixed
/// length, so no bound holds without `context` and `id`.
pub(crate) fn header_bytes(source_system: &str, id: &RecordId, context: &Context) -> usize {
    let mut trace = Count::default();
    PROPAGATOR.inject_context(context, &mut trace);
    if !trace.parent {
        trace.bytes += TRACEPARENT.len() + TRACEPARENT_VALUE + TRACESTATE.len();
    }
    SOURCE_SYSTEM_HEADER.len()
        + source_system.len()
        + RECORD_ID_HEADER.len()
        + id.as_str().len()
        + trace.bytes
}
