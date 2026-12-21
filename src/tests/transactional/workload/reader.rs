//! Readers of the broker that share no code with the coordinator: a
//! `read_committed` reader of one partition, and the ordinary records that
//! measure the delay behind an open transaction.

use super::super::fixture::GUARD;
use crate::Offset;
use crate::kafka::base_config;
use crate::record::RECORD_ID_HEADER;
use crate::test_util::kafka::BOOTSTRAP;
use color_eyre::eyre::{Result, eyre};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::{Headers, Message};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Offset as Position, TopicPartitionList};
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use uuid::Uuid;

/// The key of the ordinary record that measures the delay.
pub(super) const ORDINARY: &str = "ordinary";

/// The key of the record that starts a reader before the measured call.
pub(super) const WARM: &str = "warm";

/// A `read_committed` reader of partition 0 of one topic, from its start.
pub(super) struct Reader(StreamConsumer);

/// A record that the reader returned.
#[derive(Clone, Debug)]
pub(super) struct Seen {
    pub(super) key: String,
    pub(super) offset: Offset,
    /// The record id header, which the decision fingerprints.
    pub(super) id: Option<String>,
    /// When the reader returned the record.
    pub(super) at: Instant,
}

/// The producer of the ordinary records.
pub(super) struct Ordinary(FutureProducer);

impl Reader {
    /// A reader of `topic` that sees only committed records.
    pub(super) fn open(topic: &str) -> Result<Self> {
        let consumer: StreamConsumer = base_config(BOOTSTRAP.to_owned(), None)
            .set("group.id", Uuid::new_v4().to_string())
            .set("enable.auto.commit", "false")
            .set("isolation.level", "read_committed")
            .create()?;
        let mut assignment = TopicPartitionList::with_capacity(1);
        assignment.add_partition_offset(topic, 0, Position::Beginning)?;
        consumer.assign(&assignment)?;
        Ok(Self(consumer))
    }

    /// The next committed record. Each wait has the hang-guard.
    pub(super) async fn next(&self) -> Result<Seen> {
        let message = timeout(GUARD, self.0.recv())
            .await
            .map_err(|_| eyre!("no committed record arrived"))??;
        let at = Instant::now();
        let key = String::from_utf8(message.key().unwrap_or_default().to_vec())?;
        let id = message.headers().and_then(|headers| {
            headers
                .iter()
                .find(|header| header.key == RECORD_ID_HEADER)
                .and_then(|header| header.value)
                .map(|value| String::from_utf8_lossy(value).into_owned())
        });
        Ok(Seen {
            key,
            offset: message.offset(),
            id,
            at,
        })
    }

    /// Reads the next `count` records, in offset order.
    pub(super) async fn take(&self, count: usize) -> Result<Vec<Seen>> {
        let mut read = Vec::with_capacity(count);
        while read.len() < count {
            read.push(self.next().await?);
        }
        Ok(read)
    }

    /// Reads up to and including the first record with key `last`. Returns
    /// each record that it read, in offset order.
    pub(super) async fn until(&self, last: &str, capacity: usize) -> Result<Vec<Seen>> {
        let mut read = Vec::with_capacity(capacity);
        loop {
            let seen = self.next().await?;
            let done = seen.key == last;
            read.push(seen);
            if done {
                return Ok(read);
            }
        }
    }
}

impl Ordinary {
    /// A producer outside any transaction.
    pub(super) fn new() -> Result<Self> {
        Ok(Self(base_config(BOOTSTRAP.to_owned(), None).create()?))
    }

    /// Sends one ordinary record with `key` to partition 0 of `topic`.
    /// Returns when the broker acknowledged it.
    pub(super) async fn send(&self, topic: &str, key: &str) -> Result<Instant> {
        let record = FutureRecord::to(topic).partition(0).key(key).payload("{}");
        self.0
            .send(record, GUARD)
            .await
            .map_err(|(error, _)| error)?;
        Ok(Instant::now())
    }
}

/// The records of a reader task, under the hang-guard.
pub(super) async fn joined(read: JoinHandle<Result<Vec<Seen>>>) -> Result<Vec<Seen>> {
    timeout(GUARD, read)
        .await
        .map_err(|_| eyre!("a reader never saw its last record"))??
}

/// The delay from `sent` to the arrival of the ordinary record in `read`.
pub(super) fn delay(read: &[Seen], sent: Instant) -> Result<Duration> {
    read.iter()
        .find(|seen| seen.key == ORDINARY)
        .map(|seen| seen.at.saturating_duration_since(sent))
        .ok_or_else(|| eyre!("the reader never saw the ordinary record"))
}
