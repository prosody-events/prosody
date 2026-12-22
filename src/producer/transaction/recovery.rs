//! Resolve Kafka visibility before a replacement transaction starts.

use super::{
    LogContext, MAX_BYTES, Offsets, Output, Pool, ShutdownPhase, StateAccessError, WAIT, failed,
    header_bytes,
};
use crate::{Key, Topic};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::BorrowedHeaders;
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use std::collections::BTreeMap;
use std::str::from_utf8;
use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::task::spawn_blocking;

/// Keep capacity from the first raw copy through the final replacement.
pub(crate) struct Replay {
    pub(crate) records: Vec<Output>,
    _capacity: OwnedSemaphorePermit,
}

pub(crate) async fn inspect(
    pool: &Pool,
    outputs: Offsets,
    shutdown: &watch::Receiver<ShutdownPhase>,
) -> Result<Option<Replay>, StateAccessError> {
    let mut phase = shutdown.clone();
    let capacity = tokio::select! {
        biased;
        _ = phase.wait_for(|p| *p >= ShutdownPhase::Cancelling) => return Err(StateAccessError::Terminated),
        permit = pool.recoveries.clone().acquire_owned() => permit.map_err(failed)?,
    };
    let config = pool.config.clone();
    spawn_blocking(move || {
        recover(config, &outputs).map(|batch| {
            batch.map(|records| Replay {
                records,
                _capacity: capacity,
            })
        })
    })
    .await
    .map_err(failed)?
    .map_err(failed)
}

/// A single visible record proves that Kafka committed the whole transaction.
/// Wait until the last stable offset passes each surviving record.
fn recover(mut config: ClientConfig, outputs: &Offsets) -> KafkaResult<Option<Vec<Output>>> {
    let (topics, outputs) = outputs;
    let mut groups: BTreeMap<_, BTreeMap<_, _>> = BTreeMap::new();
    for (i, (topic, p, o)) in outputs.iter().enumerate() {
        let name = topics
            .get(usize::from(*topic))
            .ok_or(KafkaError::Canceled)?;
        let partition = (name.as_str(), *p);
        if *p < 0_i32 || *o < 0 || groups.entry(partition).or_default().insert(*o, i).is_some() {
            return Err(KafkaError::Canceled);
        }
    }
    let mut remaining = MAX_BYTES;
    let mut records: Vec<_> = (0..outputs.len()).map(|_| None).collect();
    config
        .set("group.id", "prosody-recovery")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .set("auto.offset.reset", "error");
    for mode in ["read_uncommitted", "read_committed"] {
        if mode == "read_committed" {
            for (at, record) in outputs.iter().zip(&records) {
                if record.is_none() {
                    tracing::error!(?at, "Prosody skips a missing Kafka record.");
                }
            }
        }
        let reader: BaseConsumer<LogContext> = config
            .set("isolation.level", mode)
            .create_with_context(LogContext)?;
        for (&(topic, p), slots) in &groups {
            let (low, high) = reader.fetch_watermarks(topic, p, WAIT)?;
            let committed = mode == "read_committed";
            if committed && slots.range(high..).any(|(_, &i)| records[i].is_some()) {
                return Err(KafkaError::NoMessageReceived);
            }
            let mut offsets = slots.range(low..high);
            let Some((&first, _)) = offsets.next() else {
                continue;
            };
            let last = offsets.next_back().map_or(first, |(&n, _)| n);
            let mut start = TopicPartitionList::new();
            start.add_partition_offset(topic, p, Offset::Offset(first))?;
            reader.assign(&start)?;
            loop {
                match reader.poll(WAIT).ok_or(KafkaError::NoMessageReceived)? {
                    Ok(m) => {
                        if let Some(&slot) = slots.get(&m.offset()) {
                            if committed {
                                return Ok(None);
                            }
                            remaining = remaining
                                .checked_sub(
                                    m.key().map_or(0, <[u8]>::len)
                                        + m.payload().map_or(0, <[u8]>::len)
                                        + header_bytes(m.headers()),
                                )
                                .ok_or(KafkaError::Canceled)?;
                            records[slot] = Some(Output {
                                topic: Topic::from(topic),
                                key: Key::from(
                                    from_utf8(m.key().unwrap_or_default())
                                        .map_err(|_| KafkaError::Canceled)?,
                                ),
                                value: m.payload().map(Into::into),
                                headers: m.headers().map(BorrowedHeaders::detach),
                                partition: Some(p),
                            });
                        }
                        if m.offset() >= last {
                            break;
                        }
                    }
                    Err(KafkaError::PartitionEOF(_)) => {
                        let position = reader.position()?;
                        if !matches!(position.find_partition(topic,p).map(|entry|entry.offset()), Some(Offset::Offset(n)) if n > last)
                        {
                            return Err(KafkaError::NoMessageReceived);
                        }
                        break;
                    }
                    Err(e) => return Err(e),
                }
            }
        }
    }
    Ok(Some(records.into_iter().flatten().collect()))
}
