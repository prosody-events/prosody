//! One worker owns the pending decision for each selected source partition.

use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::partition::ShutdownPhase;
use crate::error::ErrorCategory;
use crate::kafka::LogContext;
use crate::state::{EventRef, StateAccessError, marker::StageId};
use crate::{Key, SegmentId, Topic};
use futures::future::try_join_all;
use parking_lot::Mutex;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::{BorrowedHeaders, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use smallvec::{SmallVec, smallvec};
use std::collections::BTreeMap;
use std::error::Error;
use std::str::from_utf8;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::spawn_blocking;
use tokio::time::sleep;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(60);
pub(crate) type Prepared<'a> = FutureRecord<'a, str, [u8]>;
type Sender = FutureProducer<LogContext>;
type Origin = (Key, Option<StageId>, Vec<EventRef>);
type Offsets = Vec<(String, i32, i64)>;
pub(crate) type Decision = (Vec<Origin>, Offsets);
type Promoted = oneshot::Sender<oneshot::Sender<()>>;
type Member = (Origin, Vec<Output>, oneshot::Sender<Promoted>);
pub(crate) type Publisher = mpsc::Sender<Member>;

pub(crate) struct Output {
    pub(crate) topic: Topic,
    pub(crate) key: Key,
    pub(crate) value: Option<Box<[u8]>>,
    pub(crate) headers: Option<OwnedHeaders>,
    pub(crate) partition: Option<i32>,
}

pub(crate) enum Transaction {
    Held(Vec<Output>),
    Decided(Promoted),
}

pub(crate) struct Pool {
    config: ClientConfig,
    permits: Arc<Semaphore>,
    idle: Mutex<Vec<Sender>>,
}

impl Pool {
    pub(crate) fn new(config: ClientConfig, limit: usize) -> Arc<Self> {
        Arc::new(Self {
            config,
            permits: Arc::new(Semaphore::new(limit)),
            idle: Mutex::new(Vec::with_capacity(limit)),
        })
    }

    pub(crate) fn start<D: DeduplicationStore>(
        self: &Arc<Self>,
        db: D,
        segment: SegmentId,
        mut shutdown: watch::Receiver<ShutdownPhase>,
    ) -> Publisher {
        let (queue, receiver) = mpsc::channel(64);
        let pool = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = shutdown.wait_for(|phase| *phase >= ShutdownPhase::Cancelling) => {},
                () = pool.run(db, segment, receiver) => {},
            }
        });
        queue
    }

    async fn run<D: DeduplicationStore>(
        self: &Arc<Self>,
        db: D,
        segment: SegmentId,
        mut queue: mpsc::Receiver<Member>,
    ) {
        let mut next = queue.recv().await;
        while let Some((origin, mut records, reply)) = next.take() {
            let mut origins: SmallVec<[_; 1]> = smallvec![origin];
            let mut replies: SmallVec<[_; 1]> = smallvec![reply];
            let mut size = weight(&records);
            while origins.len() < 64
                && let Ok((origin, more, reply)) = queue.try_recv()
            {
                size += weight(&more);
                if records.len() + more.len() > 1024 || size > 8 * 1024 * 1024 {
                    next = Some((origin, more, reply));
                    break;
                }
                origins.push(origin);
                records.extend(more);
                replies.push(reply);
            }
            let publish = loop {
                match self.prepare(&db, segment, &origins, &records).await {
                    Ok(publish) => break publish,
                    Err(e) => backoff(e).await,
                }
            };
            drop(records);
            // Release every key for promotion before we wait for any key.
            let promotions = replies.into_iter().map(|reply| {
                let (promoted, wait) = oneshot::channel();
                let _ = reply.send(promoted);
                wait
            });
            let Ok(acks) = try_join_all(promotions).await else {
                return;
            };
            if let Err(e) = publish.await {
                tracing::warn!(%e, "Prosody checks the unconfirmed transaction.");
                while let Err(e) = self.resume(&db, segment, None).await {
                    backoff(e).await;
                }
            }
            if next.is_none() && queue.is_empty() {
                save(&db, segment, &[]).await;
            }
            for ack in acks {
                let _ = ack.send(());
            }
            if next.is_none() {
                next = queue.recv().await;
            }
        }
    }

    pub(crate) async fn resume<D: DeduplicationStore>(
        self: &Arc<Self>,
        db: &D,
        segment: SegmentId,
        decision: Option<Decision>,
    ) -> Result<(), StateAccessError> {
        let (origins, outputs) = if let Some(saved) = decision {
            saved
        } else {
            let bytes = db.pending(segment, None).await.map_err(failed)?;
            rmp_serde::from_slice(&bytes.unwrap_or_default()).map_err(failed)?
        };
        let config = self.config.clone();
        let records = spawn_blocking(move || recover(config, &outputs))
            .await
            .map_err(failed)?
            .map_err(failed)?;
        if !records.is_empty() {
            let publish = self.prepare(db, segment, &origins, &records).await?;
            publish.await.map_err(failed)?;
        }
        Ok(())
    }

    async fn prepare<D: DeduplicationStore>(
        self: &Arc<Self>,
        db: &D,
        segment: SegmentId,
        origins: &[Origin],
        records: &[Output],
    ) -> Result<impl Future<Output = KafkaResult<()>> + use<D>, StateAccessError> {
        let permits = self.permits.clone();
        let permit = permits.acquire_owned().await.map_err(failed)?;
        let sender = self.begin().await.map_err(failed)?;
        let mut waits = Vec::with_capacity(records.len());
        for m in records {
            let mut send = FutureRecord::to(&m.topic).key(m.key.as_ref());
            (send.payload, send.headers, send.partition) =
                (m.value.as_deref(), m.headers.clone(), m.partition);
            let wait = sender.send_result(send).map_err(|(e, _)| failed(e))?;
            waits.push((m.topic, wait));
        }
        let mut offsets = Vec::with_capacity(records.len());
        for (topic, wait) in waits {
            let sent = wait.await.map_err(failed)?.map_err(|(e, _)| failed(e))?;
            offsets.push((topic.as_ref(), sent.partition, sent.offset));
        }
        let bytes = rmp_serde::to_vec(&(origins, offsets)).map_err(failed)?;
        save(db, segment, &bytes).await;
        let pool = self.clone();
        // Only a confirmed commit returns a producer to the pool.
        Ok(async move {
            spawn_blocking(move || {
                let _permit = permit;
                sender.commit_transaction(WAIT)?;
                pool.idle.lock().push(sender);
                Ok(())
            })
            .await
            .map_err(|_| KafkaError::Canceled)?
        })
    }

    async fn begin(&self) -> KafkaResult<Sender> {
        let idle = self.idle.lock().pop();
        let sender = if let Some(sender) = idle {
            sender
        } else {
            let mut config = self.config.clone();
            config
                .set("transactional.id", Uuid::new_v4().to_string())
                .set("partitioner", "consistent_random")
                .set("compression.codec", "lz4");
            spawn_blocking(move || {
                let sender: Sender = config.create_with_context(LogContext)?;
                sender.init_transactions(WAIT)?;
                Ok::<_, KafkaError>(sender)
            })
            .await
            .map_err(|_| KafkaError::Canceled)??
        };
        sender.begin_transaction()?;
        Ok(sender)
    }
}

fn weight(records: &[Output]) -> usize {
    records
        .iter()
        .map(|r| r.key.len() + r.value.as_ref().map_or(0, |v| v.len()))
        .sum()
}

pub(crate) fn failed(e: impl Error) -> StateAccessError {
    StateAccessError::store_as(&e, ErrorCategory::Transient)
}

async fn backoff(e: impl Error) {
    tracing::warn!(%e, "Prosody retries the transaction.");
    sleep(Duration::from_secs(1)).await;
}

async fn save<D: DeduplicationStore>(db: &D, segment: SegmentId, bytes: &[u8]) {
    while let Err(e) = db.pending(segment, Some(bytes)).await {
        backoff(e).await;
    }
}

/// A single visible record proves that Kafka committed the whole transaction.
/// Wait until the last stable offset passes each surviving record.
fn recover(mut config: ClientConfig, outputs: &Offsets) -> KafkaResult<Vec<Output>> {
    let mut groups: BTreeMap<_, BTreeMap<_, _>> = BTreeMap::new();
    for (i, (topic, p, o)) in outputs.iter().enumerate() {
        let partition = (topic.as_str(), *p);
        groups.entry(partition).or_default().insert(*o, i);
    }
    let mut records: Vec<_> = (0..outputs.len()).map(|_| None).collect();
    config
        .set("group.id", "prosody-recovery")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .set("auto.offset.reset", "error");
    for mode in ["read_uncommitted", "read_committed"] {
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
                                return Ok(Vec::new());
                            }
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
                    Err(KafkaError::PartitionEOF(_)) => break,
                    Err(e) => return Err(e),
                }
            }
        }
    }
    for (at, record) in outputs.iter().zip(&records) {
        if record.is_none() {
            tracing::error!(?at, "Prosody skips a missing Kafka record.");
        }
    }
    Ok(records.into_iter().flatten().collect())
}

#[cfg(test)]
mod tests;
