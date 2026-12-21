//! The Kafka reads of a proof.
//!
//! One thread runs every read of a proof. Each read uses its own consumer
//! with manual assignment and no offset reset. It reads the raw record before
//! any decode. Offsets come from a fresh broker request each time, never from
//! the local cache. A consumer close waits for librdkafka, so the thread also
//! closes both consumers. The reads stop at the deadline, or soon after the
//! caller stops waiting.

use super::super::request::{assign_partition, unassign_partition};
use super::pass::{Pass, Proof, Received, conclude, record_bytes};
use super::targets::{PartitionTargets, Targets};
use super::{Outcome, OutcomeError, RawRecord, Reason, Replay};
use crate::kafka::{LogContext, is_connection_failure};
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
use std::thread::{self, sleep};
use std::time::{Duration, Instant};
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::oneshot::{self, Sender};
use tracing::warn;

/// The longest wait of one poll. The read checks its deadline and its
/// positions after each poll.
pub(super) const POLL: Duration = Duration::from_millis(100);

/// The longest wait of one offsets request. librdkafka also uses it as the
/// request timeout, so a shorter value can starve a slow leader. The read
/// asks again after a timeout, so it sees a stop between requests.
const REQUEST: Duration = Duration::from_secs(5);

/// The most partitions that one read assigns at a time. The consumer fetches
/// them concurrently, and the read takes the next group after them.
const PARTITIONS: usize = 32;

/// A consumer of one isolation level.
type Reader = BaseConsumer<LogContext>;

/// The time that the reads of one proof have. It ends at the deadline, or
/// when the caller drops the receiver of the answer.
pub(super) struct Window<'a> {
    pub(super) deadline: Instant,
    pub(super) answer: &'a Sender<Result<Outcome, OutcomeError>>,
}

/// Proves the outcome of `targets` by the deadline, on a thread of its own.
/// Returns [`Outcome::Unresolved`] only when the deadline passes first. The
/// thread holds `permit` until it closes its consumers, and an
/// [`Outcome::Aborted`] replay holds it after that. The proof copies at most
/// `max_bytes` of raw records.
pub(super) async fn outcome(
    client: &ClientConfig,
    targets: &Arc<Targets>,
    max_bytes: usize,
    permit: OwnedSemaphorePermit,
    deadline: Instant,
) -> Result<Outcome, OutcomeError> {
    let (answer, result) = oneshot::channel();
    let (client, targets) = (client.clone(), Arc::clone(targets));
    // Do not use `spawn_blocking`: a runtime drop waits for each blocking task.
    thread::Builder::new()
        .name("prosody-outcome".to_owned())
        .spawn(move || {
            let proof = prove(
                &client,
                &targets,
                max_bytes,
                &Window {
                    deadline,
                    answer: &answer,
                },
            );
            // A replay keeps the permit. Any other result releases it here.
            let _ = answer.send(proof.map(|proof| match proof {
                Proof::Committed => Outcome::Committed,
                Proof::Aborted(records) => Outcome::Aborted(Replay {
                    records,
                    _permit: permit,
                }),
                Proof::Unresolved => Outcome::Unresolved,
            }));
        })
        .map_err(|error| OutcomeError::Thread(Arc::new(error)))?;
    result.await.map_err(|_| OutcomeError::Closed)?
}

/// Reads every partition with `read_committed` first, and with
/// `read_uncommitted` only after the first read passed every output.
fn prove(
    client: &ClientConfig,
    targets: &Arc<Targets>,
    max_bytes: usize,
    window: &Window,
) -> Result<Proof, OutcomeError> {
    let log = reader(client, "read_uncommitted")?;
    let visible = reader(client, "read_committed")?;

    // The full log must still hold every saved offset.
    let Some(starts) = offsets(&log, targets, KafkaOffset::Beginning, window)? else {
        return Ok(Proof::Unresolved);
    };
    let Some(ends) = offsets(&log, targets, KafkaOffset::End, window)? else {
        return Ok(Proof::Unresolved);
    };
    for ((partition, start), end) in targets.partitions().iter().zip(starts).zip(ends) {
        if start > partition.first.offset {
            return Err(targets.stop(Reason::Truncated, partition.first));
        }
        if end <= partition.last.offset {
            return Err(targets.stop(Reason::Truncated, partition.last));
        }
    }

    if !committed_end_passes(&visible, targets, window)? {
        return Ok(Proof::Unresolved);
    }
    conclude(
        targets,
        max_bytes,
        |pass| read(&visible, targets, pass, window),
        |pass| read(&log, targets, pass, window),
    )
}

/// Creates a consumer with the isolation level `isolation`.
fn reader(client: &ClientConfig, isolation: &str) -> Result<Reader, OutcomeError> {
    let mut client = client.clone();
    client.set("isolation.level", isolation);
    Ok(client.create_with_context(LogContext)?)
}

/// Waits until the fresh committed end of each partition of `targets` passes
/// its last saved offset. Returns `false` when the window ends first.
///
/// The committed end passes a saved offset only after its transaction ended.
/// Kafka gives no signal when the end moves, so the wait asks again after
/// each poll interval.
fn committed_end_passes(
    visible: &Reader,
    targets: &Targets,
    window: &Window,
) -> Result<bool, OutcomeError> {
    loop {
        let Some(ends) = offsets(visible, targets, KafkaOffset::End, window)? else {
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
        let Some(left) = window.left() else {
            return Ok(false);
        };
        sleep(left.min(POLL));
    }
}

/// Asks the leaders for the `which` offset of each partition of `targets`,
/// in partition order. `which` is [`KafkaOffset::Beginning`] for the log
/// start, or [`KafkaOffset::End`] for the end at the isolation level of
/// `reader`. Returns `None` when the window ends first.
///
/// One request goes to each leader, for all of its partitions at once. The
/// read asks again as [`ask_again`] says.
fn offsets(
    reader: &Reader,
    targets: &Targets,
    which: KafkaOffset,
    window: &Window,
) -> Result<Option<Vec<Offset>>, OutcomeError> {
    let mut query = TopicPartitionList::with_capacity(targets.partitions().len());
    for partition in targets.partitions() {
        query.add_partition_offset(partition.topic.as_ref(), partition.partition, which)?;
    }

    let Some(answer) = ask_again(
        window,
        |timeout| reader.offsets_for_times(query.clone(), timeout),
        sleep,
    )?
    else {
        return Ok(None);
    };
    Ok(Some(answered(targets, &answer)?))
}

/// Calls `request` with the time that it may wait, until it answers or the
/// window ends. Returns `None` when the window ends first.
///
/// A request that fails for a [`retried`] error proves nothing. Such an error
/// can return at once, so `wait` runs for one poll interval before the next
/// request.
pub(super) fn ask_again<T>(
    window: &Window,
    mut request: impl FnMut(Duration) -> Result<T, KafkaError>,
    wait: impl Fn(Duration),
) -> Result<Option<T>, KafkaError> {
    loop {
        let Some(left) = window.left() else {
            return Ok(None);
        };
        match request(left.min(REQUEST)) {
            Err(error) if retried(&error) => {
                warn!(%error, "An outcome read asks Kafka for its offsets again.");
                wait(left.min(POLL));
            }
            answer => return answer.map(Some),
        }
    }
}

/// The offset of each partition of `targets` in `answer`, in partition
/// order.
fn answered(targets: &Targets, answer: &TopicPartitionList) -> Result<Vec<Offset>, KafkaError> {
    targets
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
        .collect()
}

/// Reads each group of partitions of `targets` from their first saved
/// offsets into `pass`. Returns the pass after each output has evidence, or
/// `None` when the window ends first.
fn read<P: Pass>(
    reader: &Reader,
    targets: &Targets,
    mut pass: P,
    window: &Window,
) -> Result<Option<P>, OutcomeError> {
    for (group, partitions) in targets.partitions().chunks(PARTITIONS).enumerate() {
        if !read_group(reader, partitions, group * PARTITIONS, &mut pass, window)? {
            return Ok(None);
        }
    }
    Ok(Some(pass))
}

/// Reads `partitions` from their first saved offsets. `first` is the index
/// of the first of `partitions` in the batch. Returns whether each output of
/// the group has evidence before the window ends.
fn read_group(
    reader: &Reader,
    partitions: &[PartitionTargets],
    first: usize,
    pass: &mut impl Pass,
    window: &Window,
) -> Result<bool, OutcomeError> {
    for partition in partitions {
        assign_partition(
            reader,
            partition.topic,
            partition.partition,
            partition.first.offset,
        )?;
    }

    let done = poll(reader, partitions, first, pass, window)?;

    for partition in partitions {
        unassign_partition(reader, partition.topic, partition.partition)?;
    }
    Ok(done)
}

/// Polls until each output of `partitions` has evidence or the window
/// ends. `first` is the index of the first of `partitions` in the batch.
fn poll(
    reader: &Reader,
    partitions: &[PartitionTargets],
    first: usize,
    pass: &mut impl Pass,
    window: &Window,
) -> Result<bool, OutcomeError> {
    let indexes = first..first + partitions.len();
    loop {
        if indexes.clone().all(|index| pass.done(index)) {
            return Ok(true);
        }
        let Some(left) = window.left() else {
            return Ok(false);
        };

        match reader.poll(Timeout::After(left.min(POLL))) {
            Some(Ok(message)) => {
                let position = partitions.iter().position(|p| {
                    p.topic.as_ref() == message.topic() && p.partition == message.partition()
                });
                if let Some(index) = position {
                    pass.record(first + index, &message)?;
                }
            }
            Some(Err(error)) if retried(&error) => {
                warn!(%error, "An outcome read polls Kafka again.");
            }
            // A failed fetch can hide a record, so no later evidence counts.
            Some(Err(error)) => return Err(error.into()),
            None => {}
        }

        // A position counts only after a poll, and only as a valid offset.
        // Read it after each poll, not only after an empty poll: the records
        // of a busy partition can prevent every empty poll.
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

/// Whether a read asks Kafka again after `error`. A failed broker connection,
/// a timeout, or no reachable broker proves nothing about the outcome, and
/// librdkafka connects again by itself. Every other error ends the proof.
pub(super) fn retried(error: &KafkaError) -> bool {
    is_connection_failure(error)
        || error.rdkafka_error_code() == Some(RDKafkaErrorCode::AllBrokersDown)
}

impl Window<'_> {
    /// The time left, or `None` when the deadline passed or the caller
    /// stopped waiting.
    fn left(&self) -> Option<Duration> {
        if self.answer.is_closed() {
            return None;
        }
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|left| !left.is_zero())
    }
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

    fn bytes(&self) -> Option<usize> {
        let headers = self
            .headers()
            .into_iter()
            .flat_map(|headers| headers.iter().map(|header| (header.key, header.value)));
        record_bytes(self.key(), self.payload(), headers)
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
