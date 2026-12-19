//! Unit tests proving [`RecordMeta::receive_span`] wires the "receive" span to
//! the producer-propagated context exactly as [`crate::related_span`]
//! dictates, for both [`SpanRelation`] modes, and that only a responder counts
//! an unusable request header.

use super::*;
use crate::peer::response::headers::RESPONSE_REQUEST_ID_HEADER;
use crate::test_util::{
    GlobalMetrics, assert_span_relation, captured_spans, label, sampled_remote_context,
};
use color_eyre::Result;
use opentelemetry::Context;
use opentelemetry::trace::TraceContextExt as _;
use rdkafka::message::{Header, OwnedHeaders};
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

/// A consumer that answers no subsystem counts no unusable request header.
/// A responder counts each one.
#[test]
fn only_a_responder_counts_a_header_rejection() -> Result<()> {
    const REJECTED: &str = "prosody.response.request_headers_rejected";
    let metrics = GlobalMetrics::install_global();
    let headers = OwnedHeaders::new().insert(Header {
        key: RESPONSE_REQUEST_ID_HEADER,
        value: Some("not-a-uuid"),
    });

    assert!(read_request(Some(&headers), None).is_none());
    assert_eq!(metrics.points(REJECTED)?, []);

    let responder = SubsystemName::try_new("billing")?;
    assert!(read_request(Some(&headers), Some(&responder)).is_none());
    assert_eq!(
        metrics.points(REJECTED)?,
        [(label("reason", "malformed_id"), 1)]
    );
    Ok(())
}
