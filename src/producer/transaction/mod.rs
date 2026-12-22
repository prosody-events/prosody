//! One worker owns the pending decision for each selected source partition.

use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::partition::ShutdownPhase;
use crate::error::{ClassifyError, ErrorCategory};
use crate::kafka::LogContext;
use crate::state::{EventRef, StateAccessError, StateName, StateType, marker::StageId};
use crate::{Key, SegmentId, Topic};
use futures::future::try_join_all;
use parking_lot::Mutex;
use rdkafka::ClientConfig;
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::{Headers, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use recovery::recover;
use rmp_serde::encode;
use smallvec::{SmallVec, smallvec};
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::sleep;
use uuid::Uuid;

mod recovery;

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
    pub(crate) fn stopped(&self) -> bool {
        self.queue.is_closed()
    }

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
                let delivery = tokio::select! {
                    biased;
                    _ = &mut cancelled => return,
                    result = self.deliver(&origins, &records) => result,
                };
                match delivery {
                    Ok((bytes, publish)) => {
                        if replies.iter().any(|(reply, _)| reply.is_closed())
                            || !save(&db, segment, &bytes, shutdown).await
                        {
                            return;
                        }
                        break publish;
                    }
                    Err(e) if e.classify_error() == ErrorCategory::Permanent => {
                        tracing::error!(%e, "Kafka rejected a batch before the decision.");
                        if origins.len() > 1 {
                            for (origin, (reply, start)) in origins.into_iter().zip(replies).rev() {
                                separate.push((origin, records.split_off(start), reply));
                            }
                        } else {
                            // A rejected source cannot release later work on
                            // its key.
                            queue.close();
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
                while let Err(e) = self.resume(&db, segment, shutdown).await {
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
            let idle = separate.is_empty() && next.is_none() && queue.is_empty();
            if idle && !save(&db, segment, &[], shutdown).await {
                return;
            }
        }
    }

    pub(crate) async fn resume<D: DeduplicationStore>(
        self: &Arc<Self>,
        db: &D,
        segment: SegmentId,
        shutdown: &watch::Receiver<ShutdownPhase>,
    ) -> Result<(), StateAccessError> {
        let bytes = db.pending(segment, None).await.map_err(failed)?;
        let (origins, outputs): Decision =
            rmp_serde::from_slice(&bytes.unwrap_or_default()).map_err(failed)?;
        if let Some(records) = self.inspect(outputs).await? {
            self.resend(db, segment, &origins, &records, shutdown)
                .await?;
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
        shutdown: &watch::Receiver<ShutdownPhase>,
    ) -> Result<(), StateAccessError> {
        if !records.is_empty() {
            let publish = self
                .prepare(db, segment, origins, records, shutdown)
                .await?;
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
        shutdown: &watch::Receiver<ShutdownPhase>,
    ) -> Result<impl Future<Output = KafkaResult<()>> + use<D>, StateAccessError> {
        let mut phase = shutdown.clone();
        let (bytes, publish) = tokio::select! {
            biased;
            _ = phase.wait_for(|p| *p >= ShutdownPhase::Cancelling) => return Err(StateAccessError::Terminated),
            result = self.deliver(origins,records) => result?,
        };
        db.pending(segment, Some(&bytes))
            .await
            .map_err(failed)?
            .ok_or(StateAccessError::Unavailable)?;
        Ok(publish)
    }

    async fn deliver(
        self: &Arc<Self>,
        origins: &[Origin],
        records: &[Output],
    ) -> Result<(Vec<u8>, impl Future<Output = KafkaResult<()>> + use<>), StateAccessError> {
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
            encode::write(&mut bytes, &offsets).map_err(failed)?;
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
        let pool = self.clone();
        // Only a confirmed commit returns a producer to the pool.
        Ok((bytes, async move {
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
        }))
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

pub(crate) fn too_large() -> StateAccessError {
    StateAccessError::Store {
        message: "Send decision exceeds capacity".into(),
        category: ErrorCategory::Permanent,
    }
}

pub(crate) fn weight(records: &[Output]) -> usize {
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

/// Finish each issued write before handoff. Never start a retry after
/// revocation.
async fn save<D: DeduplicationStore>(
    db: &D,
    segment: SegmentId,
    bytes: &[u8],
    shutdown: &watch::Receiver<ShutdownPhase>,
) -> bool {
    while *shutdown.borrow() < ShutdownPhase::Cancelling && shutdown.has_changed().is_ok() {
        match db.pending(segment, Some(bytes)).await {
            Ok(Some(_)) => return true,
            Ok(None) => return false,
            Err(e) => backoff(e).await,
        }
    }
    false
}

#[cfg(test)]
mod tests;
