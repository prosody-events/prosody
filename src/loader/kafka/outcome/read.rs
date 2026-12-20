//! The Kafka reads of a proof.
//!
//! One blocking task runs every read of a proof. Each read uses its own
//! consumer with manual assignment and no offset reset. It reads the raw
//! record before any decode. Offsets come from a fresh broker request each
//! time, never from the local cache. A consumer close waits for librdkafka,
//! so the task also drops both consumers, even after the caller stops
//! waiting.

use super::super::request::{assign_partition, unassign_partition};
use super::pass::{Pass, Received, conclude};
use super::targets::{PartitionTargets, Targets};
use super::{Outcome, OutcomeError, RawRecord, Reason};
use crate::kafka::{LogContext, log_error};
use crate::record::RECORD_ID_HEADER;
use crate::{Offset, Topic};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{BorrowedMessage, Headers};
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::util::Timeout;
use rdkafka::{Message, Offset as KafkaOffset, TopicPartitionList};
use std::sync::Arc;
use std::thread::sleep;
use std::time::{Duration, Instant};
use tokio::task::spawn_blocking;

/// The longest wait of one poll. The read checks its deadline and its
/// positions after each poll.
const POLL: Duration = Duration::from_millis(100);

/// The most partitions that one read assigns at a time. The consumer fetches
/// them concurrently, and the read takes the next group after them.
const PARTITIONS: usize = 32;

/// A consumer of one isolation level.
type Reader = BaseConsumer<LogContext>;

/// Proves the outcome of `targets` by the deadline, on a blocking thread.
/// Returns [`Outcome::Unresolved`] only when the deadline passes first.
pub(super) async fn outcome(
    client: &ClientConfig,
    targets: &Arc<Targets>,
    deadline: Instant,
) -> Result<Outcome, OutcomeError> {
    let client = client.clone();
    let targets = Arc::clone(targets);
    spawn_blocking(move || prove(&client, &targets, deadline)).await?
}

/// Reads every partition with `read_committed` first, and with
/// `read_uncommitted` only after the first read passed every output.
fn prove(
    client: &ClientConfig,
    targets: &Arc<Targets>,
    deadline: Instant,
) -> Result<Outcome, OutcomeError> {
    let log = reader(client, "read_uncommitted")?;
    let visible = reader(client, "read_committed")?;

    // The full log must still hold every saved offset.
    let Some(starts) = offsets(&log, targets, KafkaOffset::Beginning, deadline)? else {
        return Ok(Outcome::Unresolved);
    };
    let Some(ends) = offsets(&log, targets, KafkaOffset::End, deadline)? else {
        return Ok(Outcome::Unresolved);
    };
    for ((partition, start), end) in targets.partitions().iter().zip(starts).zip(ends) {
        if start > partition.first.offset {
            return Err(targets.stop(Reason::Truncated, partition.first));
        }
        if end <= partition.last.offset {
            return Err(targets.stop(Reason::Truncated, partition.last));
        }
    }

    if !committed_end_passes(&visible, targets, deadline)? {
        return Ok(Outcome::Unresolved);
    }
    conclude(
        targets,
        |pass| read(&visible, targets, pass, deadline),
        |pass| read(&log, targets, pass, deadline),
    )
}

/// Creates a consumer with the isolation level `isolation`.
fn reader(client: &ClientConfig, isolation: &str) -> Result<Reader, OutcomeError> {
    let mut client = client.clone();
    client.set("isolation.level", isolation);
    Ok(client.create_with_context(LogContext)?)
}

/// Waits until the fresh committed end of each partition of `targets` passes
/// its last saved offset. Returns `false` when the deadline passes first.
///
/// The committed end passes a saved offset only after its transaction ended.
/// Kafka gives no signal when the end moves, so the wait asks again after
/// each poll interval.
fn committed_end_passes(
    visible: &Reader,
    targets: &Targets,
    deadline: Instant,
) -> Result<bool, OutcomeError> {
    loop {
        let Some(ends) = offsets(visible, targets, KafkaOffset::End, deadline)? else {
            return Ok(false);
        };
        let passed = targets
            .partitions()
            .iter()
            .zip(ends)
            .all(|(partition, end)| end > partition.last.offset);
        if passed {
            return Ok(true);
        }
        let Some(left) = left(deadline) else {
            return Ok(false);
        };
        sleep(left.min(POLL));
    }
}

/// Asks the leaders for the `which` offset of each partition of `targets`,
/// in partition order. `which` is [`KafkaOffset::Beginning`] for the log
/// start, or [`KafkaOffset::End`] for the end at the isolation level of
/// `reader`. Returns `None` when the deadline passes first.
///
/// One request goes to each leader, for all of its partitions at once.
fn offsets(
    reader: &Reader,
    targets: &Targets,
    which: KafkaOffset,
    deadline: Instant,
) -> Result<Option<Vec<Offset>>, OutcomeError> {
    let Some(left) = left(deadline) else {
        return Ok(None);
    };
    let mut query = TopicPartitionList::with_capacity(targets.partitions().len());
    for partition in targets.partitions() {
        query.add_partition_offset(partition.topic.as_ref(), partition.partition, which)?;
    }

    // A request that times out proves nothing, as the deadline does.
    let answer = match reader.offsets_for_times(query, left) {
        Err(KafkaError::MetadataFetch(RDKafkaErrorCode::OperationTimedOut)) => return Ok(None),
        answer => answer?,
    };
    let offsets = targets
        .partitions()
        .iter()
        .map(|partition| {
            let element = answer
                .find_partition(partition.topic.as_ref(), partition.partition)
                .ok_or(KafkaError::OffsetFetch(RDKafkaErrorCode::Fail))?;
            element.error()?;
            match element.offset() {
                KafkaOffset::Offset(offset) => Ok(offset),
                // librdkafka reports the same code when a watermark query
                // returns no offset.
                _ => Err(KafkaError::OffsetFetch(RDKafkaErrorCode::Fail)),
            }
        })
        .collect::<Result<_, KafkaError>>()?;
    Ok(Some(offsets))
}

/// Reads each group of partitions of `targets` from their first saved
/// offsets into `pass`. Returns the pass after each output has evidence, or
/// `None` when the deadline passes first.
fn read<P: Pass>(
    reader: &Reader,
    targets: &Targets,
    mut pass: P,
    deadline: Instant,
) -> Result<Option<P>, OutcomeError> {
    for (group, partitions) in targets.partitions().chunks(PARTITIONS).enumerate() {
        if !read_group(reader, partitions, group * PARTITIONS, &mut pass, deadline)? {
            return Ok(None);
        }
    }
    Ok(Some(pass))
}

/// Reads `partitions` from their first saved offsets. `first` is the index
/// of the first of `partitions` in the batch. Returns whether each output of
/// the group has evidence before the deadline.
fn read_group(
    reader: &Reader,
    partitions: &[PartitionTargets],
    first: usize,
    pass: &mut impl Pass,
    deadline: Instant,
) -> Result<bool, OutcomeError> {
    for partition in partitions {
        assign_partition(
            reader,
            partition.topic,
            partition.partition,
            partition.first.offset,
        )?;
    }

    let done = poll(reader, partitions, first, pass, deadline);

    for partition in partitions {
        unassign_partition(reader, partition.topic, partition.partition)?;
    }
    done
}

/// Polls until each output of `partitions` has evidence or the deadline
/// passes. `first` is the index of the first of `partitions` in the batch.
fn poll(
    reader: &Reader,
    partitions: &[PartitionTargets],
    first: usize,
    pass: &mut impl Pass,
    deadline: Instant,
) -> Result<bool, OutcomeError> {
    let indexes = first..first + partitions.len();
    loop {
        if indexes.clone().all(|index| pass.done(index)) {
            return Ok(true);
        }
        let Some(left) = left(deadline) else {
            return Ok(false);
        };

        match reader.poll(Timeout::After(left.min(POLL))) {
            Some(Ok(message)) => {
                let topic = Topic::from(message.topic());
                if let Some(index) = partitions
                    .iter()
                    .position(|p| p.topic == topic && p.partition == message.partition())
                {
                    pass.record(first + index, &message)?;
                }
            }
            Some(Err(error)) => log_error(&error, "a recovery read failed to poll Kafka"),
            None => {}
        }

        // A position counts only after a poll, and only as a valid offset.
        let positions = reader.position()?;
        for (index, partition) in indexes.clone().zip(partitions) {
            let position = positions
                .find_partition(partition.topic.as_ref(), partition.partition)
                .map(|element| element.offset());
            if let Some(KafkaOffset::Offset(position)) = position {
                pass.position(index, position)?;
            }
        }
    }
}

/// The time left until `deadline`, or `None` when it passed.
fn left(deadline: Instant) -> Option<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
}

impl Received for BorrowedMessage<'_> {
    fn offset(&self) -> Offset {
        Message::offset(self)
    }

    fn id(&self) -> Option<&[u8]> {
        self.headers()?
            .iter()
            .find(|header| header.key == RECORD_ID_HEADER)?
            .value
    }

    fn raw(&self) -> RawRecord {
        RawRecord {
            topic: Topic::from(self.topic()),
            partition: self.partition(),
            key: self.key().map(Into::into),
            payload: self.payload().map(Into::into),
            headers: self.headers().map_or_else(Vec::new, |headers| {
                headers
                    .iter()
                    .map(|header| (header.key.into(), header.value.map(Into::into)))
                    .collect()
            }),
        }
    }
}
