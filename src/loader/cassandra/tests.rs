use super::row::{MAX_PAYLOAD_BYTES, MessageRow};
use super::{CassandraTier, CassandraTierError};
use crate::Topic;
use crate::cassandra::encoding::{EncodedBlob, Encoding};
use crate::codec::JsonCodec;
use crate::consumer::decode::DecodedRecord;
use crate::consumer::message::ConsumerMessageValue;
use crate::loader::tiered::tests::{Trace, run_trace};
use crate::peer::response::RequestId;
use crate::peer::response::headers::{RequestDeadline, RequestHeaders, ResultRequest};
use crate::peer::router::PeerId;
use crate::propagator::new_propagator;
use crate::subsystem::SubsystemName;
use crate::test_util::{
    ModelProperty, TEST_RUNTIME, integration_test_count, sampled_remote_context,
    test_cassandra_store,
};
use bytes::Bytes;
use chrono::DateTime;
use color_eyre::Result;
use color_eyre::eyre::eyre;
use quickcheck::{Gen, QuickCheck};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

/// Sixty-four symbols, so each generated character carries six bits.
const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// The row of a fixed record. The table outlives every process that writes
/// it, so a change to any column value breaks rows already stored.
#[test]
fn a_record_row_is_frozen() -> Result<()> {
    let request = ResultRequest::new(
        RequestId::from_bytes([1; 16]),
        PeerId::from_bytes([2; 16]),
        RequestDeadline::from_unix_micros(1_700_000_000_000_000),
    );
    let awaited = [
        SubsystemName::try_new("billing")?,
        SubsystemName::try_new("ledger")?,
    ];
    let record = DecodedRecord::Message(Arc::new(ConsumerMessageValue {
        source_system: Some("orders-service".into()),
        topic: Topic::from("orders"),
        partition: 3,
        offset: 42,
        key: Arc::from("customer-7"),
        timestamp: DateTime::from_timestamp_millis(1_700_000_000_123)
            .ok_or_else(|| eyre!("time"))?,
        payload: json!({"id": 1_i32}),
        request: RequestHeaders::new(request, awaited.into_iter().collect()),
        parent_context: sampled_remote_context(),
    }));

    let row = MessageRow::encode::<JsonCodec>(&record, &new_propagator())?;
    let expected = MessageRow {
        key: "customer-7".to_owned(),
        timestamp: DateTime::from_timestamp_millis(1_700_000_000_123)
            .ok_or_else(|| eyre!("time"))?,
        source_system: Some("orders-service".to_owned()),
        payload: Some(EncodedBlob::new(
            Bytes::from_static(br#"{"id":1}"#),
            Encoding::Raw,
        )),
        request: Some((
            vec!["billing".to_owned(), "ledger".to_owned()],
            Uuid::from_bytes([1; 16]),
            Uuid::from_bytes([2; 16]),
            1_700_000_000_000_000,
        )),
        span: Some(HashMap::from([
            (
                "traceparent".to_owned(),
                "00-0102030405060708090a0b0c0d0e0f10-1122334455667788-01".to_owned(),
            ),
            ("tracestate".to_owned(), String::new()),
        ])),
    };
    assert_eq!(row, expected);
    Ok(())
}

/// A payload whose encoded size exceeds [`MAX_PAYLOAD_BYTES`] does not
/// encode, so the tier never sends a mutation that Cassandra rejects. Zstd
/// cannot shrink random [`ALPHABET`] text below three quarters of its size.
#[test]
fn an_oversize_payload_does_not_encode() {
    let mut g = Gen::new(64);
    let text: String = (0..MAX_PAYLOAD_BYTES * 2)
        .map(|_| char::from(*g.choose(ALPHABET).unwrap_or(&b'a')))
        .collect();
    let record = DecodedRecord::Message(Arc::new(ConsumerMessageValue {
        payload: Value::String(text),
        ..ConsumerMessageValue::default()
    }));

    let row = MessageRow::encode::<JsonCodec>(&record, &new_propagator());
    assert!(matches!(row, Err(CassandraTierError::Oversize(size)) if size > MAX_PAYLOAD_BYTES));
}

/// The Cassandra tier satisfies every invariant of the tiered loader trace.
/// Each case writes under its own topic, so cases never share a row.
#[test]
fn cassandra_tier_loads_match_the_oracle() {
    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(ModelProperty(|trace: Trace| {
            TEST_RUNTIME.block_on(async {
                let tier = CassandraTier::<JsonCodec>::new(
                    test_cassandra_store().await?.clone(),
                    Duration::from_hours(1),
                )
                .await?;
                let topic = Topic::from(format!("loader-{}", Uuid::new_v4()).as_str());
                run_trace(tier, topic, &trace).await
            })
        }));
}
