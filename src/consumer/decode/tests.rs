//! Unit tests proving [`RecordMeta::receive_span`] wires the "receive" span to
//! the producer-propagated context exactly as [`crate::related_span`]
//! dictates, for both [`SpanRelation`] modes.

use super::*;
use crate::test_util::{assert_span_relation, captured_spans, sampled_remote_context};
use color_eyre::Result;
use opentelemetry::Context;
use opentelemetry::trace::TraceContextExt as _;
use std::sync::Arc;

/// A decoded record carrying `context` as its producer context, the same shape
/// `decode_record` produces after extracting headers via the propagator.
fn decoded_record(context: Context) -> DecodedRecord<serde_json::Value> {
    DecodedRecord::Message(Arc::new(ConsumerMessageValue {
        parent_context: context,
        ..ConsumerMessageValue::default()
    }))
}

/// The "receive" span parents on the producer-propagated context under child-of
/// and links back to it under follows-from.
#[test]
fn receive_span_connects_to_producer_context() -> Result<()> {
    let context = sampled_remote_context();
    let target = context.span().span_context().clone();

    for relation in [SpanRelation::Child, SpanRelation::FollowsFrom] {
        let decoded = decoded_record(context.clone());
        let spans = captured_spans(move || {
            let _span = decoded.meta().receive_span(relation);
        });
        assert_span_relation(&spans, "receive", relation, &target)?;
    }
    Ok(())
}
