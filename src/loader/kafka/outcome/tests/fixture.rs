//! A transactional test producer that reports the exact coordinates of each
//! record it writes.
//!
//! Each [`TestTransaction`] has its own transactional id, so no test fences
//! another. Its records carry a `record-id` header, as Prosody's own sends
//! do. A transaction that a test neither commits nor aborts stays open, and
//! [`TestTransaction::kill`] drops the producer with the transaction open. The
//! broker then aborts the transaction only when its timeout expires, as after
//! a crash.

use super::super::RawRecord;
use crate::kafka::base_config;
use crate::record::{RECORD_ID_HEADER, RecordId};
use crate::test_util::kafka::BOOTSTRAP;
use crate::{Offset, Partition, Topic};
use color_eyre::Result;
use color_eyre::eyre::eyre;
use futures::future::try_join_all;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use std::time::Duration;
use tokio::task::spawn_blocking;
use uuid::Uuid;

/// The shortest transaction timeout that librdkafka accepts. The broker
/// aborts a transaction that stays open longer.
pub(super) const SHORT_TIMEOUT: Duration = Duration::from_secs(1);

/// A transaction timeout that outlasts each test.
pub(super) const LONG_TIMEOUT: Duration = Duration::from_mins(5);

/// How long one blocking transaction call waits.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// A record that a transaction wrote, at its exact offset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Written {
    /// The record as the broker stores it.
    pub(super) record: RawRecord,
    /// The offset that the broker acknowledged.
    pub(super) offset: Offset,
    /// The identity in the `record-id` header of the record.
    pub(super) id: RecordId,
}

/// One open Kafka transaction of a test producer.
pub(super) struct TestTransaction {
    producer: FutureProducer,
}

impl TestTransaction {
    /// Starts a transaction with a new transactional id. The broker aborts
    /// it when it stays open longer than `timeout`.
    ///
    /// # Errors
    ///
    /// Returns an error when the producer does not start or initialize.
    pub(super) async fn begin(timeout: Duration) -> Result<Self> {
        let producer: FutureProducer = base_config(BOOTSTRAP, None)
            .set(
                "transactional.id",
                format!("outcome-test-{}", Uuid::new_v4()),
            )
            .set("transaction.timeout.ms", timeout.as_millis().to_string())
            .set("message.timeout.ms", timeout.as_millis().to_string())
            .create()?;
        let started = producer.clone();
        spawn_blocking(move || {
            started.init_transactions(CALL_TIMEOUT)?;
            started.begin_transaction()
        })
        .await??;
        Ok(Self { producer })
    }

    /// Writes `records` in order, and returns each with its offset. Each
    /// record gets a new identity in its `record-id` header, after its own
    /// headers.
    ///
    /// # Errors
    ///
    /// Returns an error when the broker rejects a record.
    pub(super) async fn send(&self, records: Vec<RawRecord>) -> Result<Vec<Written>> {
        try_join_all(records.into_iter().map(|record| self.write(record, true))).await
    }

    /// Writes `record` with no `record-id` header. The identity in the
    /// returned [`Written`] is one that the record does not carry.
    ///
    /// # Errors
    ///
    /// Returns an error when the broker rejects the record.
    pub(super) async fn send_without_id(&self, record: RawRecord) -> Result<Written> {
        self.write(record, false).await
    }

    /// Commits the transaction.
    ///
    /// # Errors
    ///
    /// Returns an error when the commit fails.
    pub(super) async fn commit(self) -> Result<()> {
        let producer = self.producer;
        spawn_blocking(move || producer.commit_transaction(CALL_TIMEOUT)).await??;
        Ok(())
    }

    /// Aborts the transaction.
    ///
    /// # Errors
    ///
    /// Returns an error when the abort fails.
    pub(super) async fn abort(self) -> Result<()> {
        let producer = self.producer;
        spawn_blocking(move || producer.abort_transaction(CALL_TIMEOUT)).await??;
        Ok(())
    }

    /// Drops the producer with the transaction open. The producer sends no
    /// end, so the broker aborts the transaction after its timeout.
    ///
    /// # Errors
    ///
    /// Returns an error when the drop task fails.
    pub(super) async fn kill(self) -> Result<()> {
        let producer = self.producer;
        spawn_blocking(move || drop(producer)).await?;
        Ok(())
    }

    /// Writes one record, and returns it with its offset. The record carries
    /// its new identity in a `record-id` header when `identify` is true.
    async fn write(&self, record: RawRecord, identify: bool) -> Result<Written> {
        let id = RecordId::fresh();
        let mut stored = record;
        if identify {
            stored
                .headers
                .push((RECORD_ID_HEADER.into(), Some(id.as_str().as_bytes().into())));
        }

        let headers = stored
            .headers
            .iter()
            .fold(OwnedHeaders::new(), |headers, (key, value)| {
                headers.insert(Header {
                    key,
                    value: value.as_deref(),
                })
            });
        let mut future = FutureRecord::<[u8], [u8]>::to(stored.topic.as_ref())
            .partition(stored.partition)
            .headers(headers);
        if let Some(key) = &stored.key {
            future = future.key(key);
        }
        if let Some(payload) = &stored.payload {
            future = future.payload(payload);
        }

        let delivery = self
            .producer
            .send(future, CALL_TIMEOUT)
            .await
            .map_err(|(error, _)| eyre!("the broker rejected a record: {error:#}"))?;
        Ok(Written {
            record: stored,
            offset: delivery.offset,
            id,
        })
    }
}

/// A record for `partition` of `topic` with the given key, payload, and one
/// extra header. `None` writes a null key or a tombstone.
pub(super) fn raw(
    topic: Topic,
    partition: Partition,
    key: Option<&[u8]>,
    payload: Option<&[u8]>,
) -> RawRecord {
    RawRecord {
        topic,
        partition,
        key: key.map(Into::into),
        payload: payload.map(Into::into),
        headers: vec![("trace".into(), None)],
    }
}
