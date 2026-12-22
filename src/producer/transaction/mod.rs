//! One worker owns the pending decision for each selected source partition.

use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::partition::ShutdownPhase;
use crate::error::{ClassifyError, ErrorCategory};
use crate::kafka::LogContext;
use crate::state::{EventRef, StateAccessError, StateName, StateType, marker::StageId};
use crate::{Key, SegmentId, Topic};
use futures::future::try_join_all;
use parking_lot::Mutex;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::{BorrowedHeaders, Headers, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use smallvec::{SmallVec, smallvec};
use std::collections::BTreeMap;
use std::error::Error;
use std::str::from_utf8;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::sleep;
use uuid::Uuid;

pub(crate) const MAX_BYTES: usize = 8 * 1024 * 1024;
const WAIT: Duration = Duration::from_secs(60);
pub(crate) type Prepared<'a> = FutureRecord<'a, str, [u8]>;
type Sender = FutureProducer<LogContext>;
type Stage = (StageId, Arc<[(StateType, StateName)]>);
type Origin = (Key, Option<Stage>, Vec<EventRef>);
type Offsets = (Vec<String>, Vec<(u8, i32, i64)>);
pub(crate) type Decision = (Vec<Origin>, Offsets);
type Published = oneshot::Sender<oneshot::Sender<()>>;
type Promoted = oneshot::Sender<Published>;
type Member = (Origin, Vec<Output>, oneshot::Sender<Promoted>);
#[derive(Clone)]
pub(crate) struct Publisher {
    pub(crate) pool: Arc<Pool>,
    queue: mpsc::Sender<Member>,
}

impl Publisher {
    pub(crate) async fn decide(
        &self,
        origin: Origin,
        records: Vec<Output>,
    ) -> Result<Promoted, StateAccessError> {
        let bytes = weight(&records);
        if records.len() > self.pool.limit || bytes > MAX_BYTES {
            return Err(StateAccessError::Terminated);
        }
        let pool = &self.pool;
        let _slots = pool
            .slots
            .acquire_many(records.len() as u32)
            .await
            .map_err(failed)?;
        let _bytes = pool
            .bytes
            .acquire_many(bytes as u32)
            .await
            .map_err(failed)?;
        let (reply, wait) = oneshot::channel();
        self.queue
            .send((origin, records, reply))
            .await
            .map_err(|_| StateAccessError::Terminated)?;
        wait.await.map_err(|_| StateAccessError::Terminated)
    }
}

pub(crate) struct Output {
    pub(crate) topic: Topic,
    pub(crate) key: Key,
    pub(crate) value: Option<Box<[u8]>>,
    pub(crate) headers: Option<OwnedHeaders>,
    pub(crate) partition: Option<i32>,
}

pub(crate) enum Transaction {
    Failed,
    Held(Vec<Output>),
    Decided(Promoted),
    Published(oneshot::Sender<()>),
}

pub(crate) struct Pool {
    config: ClientConfig,
    pub(crate) limit: usize,
    slots: Semaphore,
    bytes: Semaphore,
    permits: Arc<Semaphore>,
    idle: Mutex<Vec<Sender>>,
}

impl Pool {
    pub(crate) fn new(config: ClientConfig, concurrency: usize, limit: usize) -> Arc<Self> {
        Arc::new(Self {
            config,
            limit,
            slots: Semaphore::new(limit.max(8192)),
            bytes: Semaphore::new(8 * MAX_BYTES),
            permits: Arc::new(Semaphore::new(concurrency)),
            idle: Mutex::new(Vec::with_capacity(concurrency)),
        })
    }

    pub(crate) fn start<D: DeduplicationStore>(
        self: &Arc<Self>,
        db: D,
        segment: SegmentId,
        mut shutdown: watch::Receiver<ShutdownPhase>,
    ) -> (Publisher, JoinHandle<()>) {
        let (queue, receiver) = mpsc::channel(64);
        let pool = self.clone();
        let worker = tokio::spawn(async move {
            pool.run(db, segment, receiver, &mut shutdown).await;
        });
        (
            Publisher {
                pool: self.clone(),
                queue,
            },
            worker,
        )
    }

    async fn run<D: DeduplicationStore>(
        self: &Arc<Self>,
        db: D,
        segment: SegmentId,
        mut queue: mpsc::Receiver<Member>,
        shutdown: &mut watch::Receiver<ShutdownPhase>,
    ) {
        let mut phase = shutdown.clone();
        let cancelled = phase.wait_for(|phase| *phase >= ShutdownPhase::Cancelling);
        tokio::pin!(cancelled);
        let mut next = None;
        let mut separate = Vec::new();
        'work: loop {
            let isolated = !separate.is_empty();
            let member = if let Some(member) = separate.pop().or_else(|| next.take()) {
                member
            } else {
                tokio::select! {
                    biased;
                    _ = &mut cancelled => return,
                    item = queue.recv() => match item { Some(m) => m, None => return },
                }
            };
            let (origin, mut records, reply) = member;
            let mut origins: SmallVec<[_; 1]> = smallvec![origin];
            let mut replies: SmallVec<[_; 1]> = smallvec![(reply, 0)];
            let mut size = weight(&records);
            while !isolated
                && origins.len() < 64
                && let Ok((origin, more, reply)) = queue.try_recv()
            {
                size += weight(&more);
                if records.len() + more.len() > 1024 || size > MAX_BYTES {
                    next = Some((origin, more, reply));
                    break;
                }
                origins.push(origin);
                replies.push((reply, records.len()));
                records.extend(more);
            }
            let publish = loop {
                if *shutdown.borrow() >= ShutdownPhase::Cancelling
                    || replies.iter().any(|(reply, _)| reply.is_closed())
                {
                    return;
                }
                match self.prepare(&db, segment, &origins, &records).await {
                    Ok(publish) => break publish,
                    Err(e) if e.classify_error() == ErrorCategory::Permanent => {
                        tracing::error!(%e, "Kafka rejected a batch before the decision.");
                        if origins.len() > 1 {
                            for (origin, (reply, start)) in origins.into_iter().zip(replies).rev() {
                                separate.push((origin, records.split_off(start), reply));
                            }
                        }
                        continue 'work;
                    }
                    Err(e) => tokio::select! {
                        _ = &mut cancelled => return,
                        () = backoff(e) => {}
                    },
                }
            };
            drop(records);
            // Release every key for promotion before we wait for any key.
            let promotions = replies.into_iter().map(|(reply, _)| {
                let (promoted, wait) = oneshot::channel();
                let _ = reply.send(promoted);
                wait
            });
            let acks = tokio::select! {
                _ = &mut cancelled => return,
                result = try_join_all(promotions) => match result { Ok(a) => a, Err(_) => return },
            };
            if let Err(e) = publish.await {
                tracing::warn!(%e, "Prosody checks the unconfirmed transaction.");
                while let Err(e) = self.resume(&db, segment).await {
                    tokio::select! { _ = &mut cancelled => return, () = backoff(e) => {} }
                }
            }
            // A clean timer has no other evidence until its trigger retires.
            let retired = acks.into_iter().map(|ack| {
                let (done, wait) = oneshot::channel();
                let _ = ack.send(done);
                wait
            });
            tokio::select! {
                _ = &mut cancelled => return,
                result = try_join_all(retired) => if result.is_err() {return;},
            }
            if separate.is_empty() && next.is_none() && queue.is_empty() {
                save(&db, segment, &[]).await;
            }
        }
    }

    pub(crate) async fn resume<D: DeduplicationStore>(
        self: &Arc<Self>,
        db: &D,
        segment: SegmentId,
    ) -> Result<(), StateAccessError> {
        let bytes = db.pending(segment, None).await.map_err(failed)?;
        let (origins, outputs): Decision =
            rmp_serde::from_slice(&bytes.unwrap_or_default()).map_err(failed)?;
        if let Some(records) = self.inspect(outputs).await? {
            self.resend(db, segment, &origins, &records).await?;
        }
        Ok(())
    }

    pub(crate) async fn inspect(
        &self,
        outputs: Offsets,
    ) -> Result<Option<Vec<Output>>, StateAccessError> {
        let config = self.config.clone();
        spawn_blocking(move || recover(config, &outputs))
            .await
            .map_err(failed)?
            .map_err(failed)
    }

    pub(crate) async fn resend<D: DeduplicationStore>(
        self: &Arc<Self>,
        db: &D,
        segment: SegmentId,
        origins: &[Origin],
        records: &[Output],
    ) -> Result<(), StateAccessError> {
        if !records.is_empty() {
            let publish = self.prepare(db, segment, origins, records).await?;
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
        let mut topics = SmallVec::<[&str; 2]>::new();
        let mut offsets = Vec::with_capacity(records.len());
        for m in records {
            let index = topics
                .iter()
                .position(|t| *t == m.topic.as_ref())
                .unwrap_or_else(|| {
                    topics.push(m.topic.as_ref());
                    topics.len() - 1
                });
            if index >= 32 {
                return Err(too_large());
            }
            offsets.push((index as u8, 0_i32, 0_i64));
        }
        // Replace the final MessagePack nil with the offsets array. Its header
        // needs at most three bytes. Each slot needs at most 16 on every
        // replay.
        let mut bytes = rmp_serde::to_vec(&(origins, (topics.as_slice(), ()))).map_err(failed)?;
        bytes.pop();
        if bytes.len() + 3 + 16 * records.len().min(1024) > 128 * 1024 {
            return Err(too_large());
        }
        bytes.reserve(3 + 16 * records.len());
        let permits = self.permits.clone();
        let permit = permits.acquire_owned().await.map_err(failed)?;
        let sender = self.begin().await.map_err(failed)?;
        let decision = async {
            let mut waits = Vec::with_capacity(records.len());
            for m in records {
                let mut send = FutureRecord::to(&m.topic).key(m.key.as_ref());
                (send.payload, send.headers, send.partition) =
                    (m.value.as_deref(), m.headers.clone(), m.partition);
                let wait = sender
                    .send_result(send)
                    .map_err(|(e, _)| StateAccessError::store(&e))?;
                waits.push(wait);
            }
            for ((_, partition, offset), wait) in offsets.iter_mut().zip(waits) {
                let sent = wait
                    .await
                    .map_err(failed)?
                    .map_err(|(e, _)| StateAccessError::store(&e))?;
                if sent.offset < 0 || sent.partition < 0_i32 {
                    return Err(failed(KafkaError::NoMessageReceived));
                }
                (*partition, *offset) = (sent.partition, sent.offset);
            }
            rmp_serde::encode::write(&mut bytes, &offsets).map_err(failed)?;
            Ok(bytes)
        }
        .await;
        let bytes = match decision {
            Ok(bytes) => bytes,
            Err(error) => {
                spawn_blocking(move || sender.abort_transaction(WAIT))
                    .await
                    .map_err(failed)?
                    .map_err(failed)?;
                return Err(error);
            }
        };
        save(db, segment, &bytes).await;
        let pool = self.clone();
        // Only a confirmed commit returns a producer to the pool.
        Ok(async move {
            spawn_blocking(move || {
                let _permit = permit;
                loop {
                    match sender.commit_transaction(WAIT) {
                        Err(KafkaError::Transaction(e)) if e.is_retriable() => {}
                        result => break result?,
                    }
                }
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
                .set("linger.ms", "0")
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

fn too_large() -> StateAccessError {
    StateAccessError::Store {
        message: "Send decision exceeds capacity".into(),
        category: ErrorCategory::Permanent,
    }
}

fn weight(records: &[Output]) -> usize {
    records
        .iter()
        .map(|r| {
            let headers = r
                .headers
                .iter()
                .flat_map(Headers::iter)
                .map(|h| h.key.len() + h.value.map_or(0, <[u8]>::len))
                .sum::<usize>();
            r.key.len() + r.value.as_ref().map_or(0, |v| v.len()) + headers
        })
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

#[cfg(test)]
mod tests;
