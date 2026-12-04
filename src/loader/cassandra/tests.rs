use super::CassandraTier;
use super::row::{MAX_PAYLOAD_BYTES, MessageRow, StoredRequest};
use crate::Topic;
use crate::cassandra::encoding::Encoding;
use crate::cassandra::{TABLE_MESSAGE_CACHE, Ttl};
use crate::codec::{Codec, JsonCodec};
use crate::consumer::decode::DecodedRecord;
use crate::consumer::message::ConsumerMessageValue;
use crate::loader::tiered::RecordTier;
use crate::loader::tiered::tests::{Trace, run_trace};
use crate::peer::response::RequestId;
use crate::peer::response::headers::{RequestDeadline, RequestHeaders, ResultRequest};
use crate::peer::router::PeerId;
use crate::propagator::new_propagator;
use crate::subsystem::SubsystemName;
use crate::test_util::{
    ModelProperty, TEST_KEYSPACE, TEST_RUNTIME, integration_test_count, sampled_remote_context,
    test_cassandra_store,
};
use bytes::Bytes;
use chrono::DateTime;
use color_eyre::Result;
use color_eyre::eyre::{ensure, eyre};
use quickcheck::{Gen, QuickCheck};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

/// A fixed UUID literal for seeded CQL rows.
const SEED_ID: &str = "00000000-0000-0000-0000-000000000001";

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
        payload: Some((Encoding::Raw, Bytes::from_static(br#"{"id":1}"#))),
        request: Some(StoredRequest {
            awaited: vec!["billing".to_owned(), "ledger".to_owned()],
            id: Uuid::from_bytes([1; 16]),
            peer: Uuid::from_bytes([2; 16]),
            deadline: 1_700_000_000_000_000,
        }),
        span: Some(HashMap::from([
            (
                "traceparent".to_owned(),
                "00-0102030405060708090a0b0c0d0e0f10-1122334455667788-01".to_owned(),
            ),
            ("tracestate".to_owned(), String::new()),
        ])),
    };
    assert_eq!(row, Some(expected));
    Ok(())
}

/// A payload whose encoded size exceeds [`MAX_PAYLOAD_BYTES`] has no row, so
/// the tier never sends a mutation that Cassandra rejects. Zstd cannot shrink
/// random [`ALPHABET`] text below three quarters of its size.
#[test]
fn an_oversize_payload_has_no_row() -> Result<()> {
    let mut g = Gen::new(64);
    let text: String = (0..MAX_PAYLOAD_BYTES * 2)
        .map(|_| char::from(*g.choose(ALPHABET).unwrap_or(&b'a')))
        .collect();
    let record = DecodedRecord::Message(Arc::new(ConsumerMessageValue {
        payload: Value::String(text),
        ..ConsumerMessageValue::default()
    }));

    assert_eq!(
        MessageRow::encode::<JsonCodec>(&record, &new_propagator())?,
        None
    );
    Ok(())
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
                    Ttl::try_from(Duration::from_hours(1))?,
                )
                .await?;
                let topic = Topic::from(format!("loader-{}", Uuid::new_v4()).as_str());
                run_trace(tier, topic, &trace).await
            })
        }));
}

/// A written row expires within the configured TTL.
#[test]
fn a_written_row_carries_the_ttl() -> Result<()> {
    let ttl = Duration::from_hours(1);
    TEST_RUNTIME.block_on(async {
        let store = test_cassandra_store().await?;
        let tier = CassandraTier::<JsonCodec>::new(store.clone(), Ttl::try_from(ttl)?).await?;
        let topic = Topic::from(format!("loader-{}", Uuid::new_v4()).as_str());
        let record = DecodedRecord::Message(Arc::new(ConsumerMessageValue {
            topic,
            payload: json!({"id": 1_i32}),
            ..ConsumerMessageValue::default()
        }));
        ensure!(tier.put(&record).await?, "the tier skipped the record");

        let (remaining,) = store
            .session()
            .query_unpaged(
                format!(
                    "SELECT TTL(key) FROM {TEST_KEYSPACE}.{TABLE_MESSAGE_CACHE} WHERE topic = ? \
                     AND partition = ? AND offset = ? AND format = ?"
                ),
                (topic.as_ref(), 0_i32, 0_i64, JsonCodec::FORMAT_ID),
            )
            .await?
            .into_rows_result()?
            .single_row::<(Option<i32>,)>()?;
        let remaining = remaining.ok_or_else(|| eyre!("the row has no TTL"))?;
        ensure!(
            remaining > 0_i32 && u64::try_from(remaining)? <= ttl.as_secs(),
            "the row has {remaining} s left of a {ttl:?} TTL"
        );
        Ok(())
    })
}

/// A write leaves each absent column unset, so it writes no tombstone. A cell
/// that an earlier write left in the column survives the write.
#[test]
fn an_absent_column_writes_no_tombstone() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        let store = test_cassandra_store().await?;
        let tier =
            CassandraTier::<JsonCodec>::new(store.clone(), Ttl::try_from(Duration::from_hours(1))?)
                .await?;
        let topic = Topic::from(format!("loader-{}", Uuid::new_v4()).as_str());
        store
            .session()
            .query_unpaged(
                format!(
                    "UPDATE {TEST_KEYSPACE}.{TABLE_MESSAGE_CACHE} USING TTL 3600 SET \
                     source_system = 'seed', payload = (1, 0x00), request = {{awaited: [], id: \
                     {SEED_ID}, peer: {SEED_ID}, deadline: 0}}, span = {{'traceparent': 'seed'}} \
                     WHERE topic = ? AND partition = ? AND offset = ? AND format = ?"
                ),
                (topic.as_ref(), 0_i32, 0_i64, JsonCodec::FORMAT_ID),
            )
            .await?;

        let record = DecodedRecord::Excise(Arc::new(ConsumerMessageValue {
            topic,
            ..ConsumerMessageValue::default()
        }));
        ensure!(tier.put(&record).await?, "the tier skipped the record");

        let (_, _, source_system, payload, request, span) = tier
            .read((topic, 0_i32, 0_i64))
            .await?
            .ok_or_else(|| eyre!("the row is missing"))?;
        ensure!(
            source_system.is_some() && payload.is_some() && request.is_some() && span.is_some(),
            "the write deleted a seeded cell"
        );
        Ok(())
    })
}
