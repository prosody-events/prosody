//! The bytes of the headers that the producer adds to a record.

use crate::SOURCE_SYSTEM_HEADER;
use crate::propagator::new_propagator;
use crate::record::{RECORD_ID_HEADER, RecordId};
use opentelemetry::Context;
use opentelemetry::propagation::{Injector, TextMapCompositePropagator, TextMapPropagator};
use std::sync::LazyLock;
use uuid::fmt::Hyphenated;

const TRACEPARENT: &str = "traceparent";
/// The length of a W3C trace parent value.
const TRACEPARENT_VALUE: usize = 55;
const TRACESTATE: &str = "tracestate";
const TRACE: usize = TRACEPARENT.len() + TRACEPARENT_VALUE + TRACESTATE.len();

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
        trace.bytes += TRACE;
    }
    total(source_system, id.as_str().len(), trace.bytes)
}

/// The same headers as [`header_bytes`] for known W3C header values.
pub(super) fn allowance(
    source_system: &str,
    event_id: Option<&str>,
    tracestate: &str,
    baggage: &str,
) -> usize {
    let id = event_id.map_or(Hyphenated::LENGTH, str::len);
    let mut trace = TRACE + tracestate.len();
    if !baggage.is_empty() {
        trace += "baggage".len() + baggage.len();
    }
    total(source_system, id, trace)
}

fn total(source_system: &str, id: usize, trace: usize) -> usize {
    SOURCE_SYSTEM_HEADER.len() + source_system.len() + RECORD_ID_HEADER.len() + id + trace
}
