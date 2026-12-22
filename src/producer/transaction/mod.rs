//! One worker owns the pending decision for each selected source partition.

use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::partition::ShutdownPhase;
use crate::error::{ClassifyError, ErrorCategory};
use crate::kafka::LogContext;
use crate::state::{EventRef, StateAccessError, StateName, StateType, marker::StageId};
use crate::{Key, SegmentId, Topic};
use futures::future::{join_all, try_join_all};
use parking_lot::Mutex;
use rdkafka::ClientConfig;
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::{Headers, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};

use rmp_serde::encode;
use smallvec::{SmallVec, smallvec};
use std::error::Error;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::Instant;
use uuid::Uuid;

mod idle;
mod recovery;
pub(crate) use recovery::inspect;
mod vote;
use vote::{Delivery, Request, Vote};
use vote::{backoff, save};

mod limits;
pub(crate) use limits::{MAX_BYTES, check_call, metadata_budget};
const WAIT: Duration = Duration::from_secs(60);
pub(crate) type Prepared<'a> = FutureRecord<'a, str, [u8]>;
type Sender = FutureProducer<LogContext>;
type Stage = (StageId, Arc<[(StateType, StateName)]>);
pub(crate) type Origin = (Key, Option<Stage>, Vec<EventRef>);
type Offsets = (Vec<String>, Vec<(u8, i32, i64)>);
pub(crate) type Decision = (Vec<Origin>, Offsets);
type Published = oneshot::Sender<oneshot::Sender<()>>;
type Promoted = oneshot::Sender<Published>;
type Member = (Origin, Vec<Output>, Request);
#[derive(Clone)]
pub(crate) struct Publisher {
    pub(crate) pool: Arc<Pool>,
    queue: mpsc::Sender<Member>,
}

impl Publisher {
    pub(crate) fn stopped(&self) -> bool {
        self.queue.is_closed()
    }

    pub(crate) async fn offer(
        &self,
        origin: Origin,
        records: Vec<Output>,
    ) -> Result<Vote, StateAccessError> {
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
            .send((origin, records, Request::Offer(reply)))
            .await
            .map_err(|_| StateAccessError::Terminated)?;
        wait.await.map_err(|_| StateAccessError::Terminated)?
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
    Prepared(Vote),
    Rejected,
    Decided(Promoted),
    Published(oneshot::Sender<()>),
}

pub(crate) struct Pool {
    config: ClientConfig,
    pub(crate) limit: usize,
    slots: Semaphore,
    bytes: Semaphore,
    permits: Arc<Semaphore>,
    recoveries: Arc<Semaphore>,
    idle: Mutex<Vec<(Instant, Sender)>>,
    sweep: OnceLock<JoinHandle<()>>,
}

impl Pool {
    pub(crate) fn new(config: ClientConfig, concurrency: usize, limit: usize) -> Arc<Self> {
        Arc::new(Self {
            config,
            limit,
            slots: Semaphore::new(limit.max(8192)),
            bytes: Semaphore::new(8 * MAX_BYTES),
            permits: Arc::new(Semaphore::new(concurrency)),
            recoveries: Arc::new(Semaphore::new(concurrency.min(8))),
            sweep: OnceLock::new(),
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
        let mut retired = false;
        'work: loop {
            let isolated = !separate.is_empty();
            // Rejection or withdrawal can also end a run of decisions.
            if retired && !isolated && next.is_none() && queue.is_empty() {
                if !save(&db, segment, &[], shutdown).await {
                    return;
                }
                retired = false;
            }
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
            let (bytes, delivery) = loop {
                let delivery = tokio::select! {
                    biased;
                    _ = &mut cancelled => return,
                    result = self.deliver(&origins, &records) => result,
                };
                match delivery {
                    Ok(result) => break result,
                    Err(e) if e.classify_error() == ErrorCategory::Permanent => {
                        if origins.len() > 1 {
                            for (origin, (reply, start)) in origins.into_iter().zip(replies).rev() {
                                separate.push((origin, records.split_off(start), reply));
                            }
                        } else if let Some((Request::Offer(reply), _)) = replies.pop() {
                            let _ = reply.send(Err(e));
                        } else {
                            return;
                        }
                        continue 'work;
                    }
                    Err(e) => tokio::select! {
                        _ = &mut cancelled => return,
                        () = backoff(e) => {}
                    },
                }
            };
            // Middleware can still fail after Kafka accepts the records.
            // Only settlement authorizes a durable decision.
            let approvals = tokio::select! {
                _ = &mut cancelled => return,
                approvals=join_all(replies.into_iter().map(|(request,start)| async move{(request.approve().await,start)}))=>approvals,
            };
            if approvals
                .iter()
                .any(|(reply, _)| reply.as_ref().is_none_or(oneshot::Sender::is_closed))
            {
                if let Err(error) = delivery.abort().await {
                    tracing::warn!(%error,"Kafka did not confirm the abort.");
                }
                for (origin, (reply, start)) in origins.into_iter().zip(approvals).rev() {
                    let outputs = records.split_off(start);
                    if let Some(reply) = reply.filter(|r| !r.is_closed()) {
                        separate.push((origin, outputs, Request::Ready(reply)));
                    }
                }
                continue 'work;
            }
            if !save(&db, segment, &bytes, shutdown).await {
                return;
            }
            drop(records);
            if !self
                .publish(&db, segment, shutdown, delivery, approvals)
                .await
            {
                return;
            }
            retired = true;
        }
    }

    async fn publish<D: DeduplicationStore>(
        self: &Arc<Self>,
        db: &D,
        segment: SegmentId,
        shutdown: &watch::Receiver<ShutdownPhase>,
        delivery: Delivery,
        approvals: Vec<(Option<oneshot::Sender<Promoted>>, usize)>,
    ) -> bool {
        let mut phase = shutdown.clone();
        let cancelled = phase.wait_for(|p| *p >= ShutdownPhase::Cancelling);
        tokio::pin!(cancelled);
        // Release every key for promotion before we wait for any key.
        let promotions = approvals
            .into_iter()
            .filter_map(|(reply, _)| reply)
            .map(|reply| {
                let (promoted, wait) = oneshot::channel();
                let _ = reply.send(promoted);
                wait
            });
        let acks = tokio::select! {
            _ = &mut cancelled => return false,
            result = try_join_all(promotions) => match result { Ok(a) => a, Err(_) => return false },
        };
        if let Err(e) = delivery.commit().await {
            tracing::warn!(%e, "Prosody checks the unconfirmed transaction.");
            while let Err(e) = self.resume(db, segment, shutdown).await {
                tokio::select! { _ = &mut cancelled => return false, () = backoff(e) => {} }
            }
        }
        // A clean timer has no other evidence until its trigger retires.
        let retired = acks.into_iter().map(|ack| {
            let (done, wait) = oneshot::channel();
            let _ = ack.send(done);
            wait
        });
        tokio::select! {
            _ = &mut cancelled => return false,
            result = try_join_all(retired) => if result.is_err() {return false;},
        }
        true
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
        if let Some(replay) = inspect(self, outputs, shutdown).await? {
            self.resend(db, segment, &origins, &replay.records, shutdown)
                .await?;
        }
        Ok(())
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
        Ok(publish.commit())
    }

    async fn deliver(
        self: &Arc<Self>,
        origins: &[Origin],
        records: &[Output],
    ) -> Result<(Vec<u8>, Delivery), StateAccessError> {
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
        if bytes.len() > metadata_budget(records.len()) {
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
        Ok((
            bytes,
            Delivery {
                pool: self.clone(),
                sender,
                _permit: permit,
            },
        ))
    }

    async fn begin(&self) -> KafkaResult<Sender> {
        let idle = self.idle.lock().pop();
        let sender = if let Some((_, sender)) = idle {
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

pub(crate) fn header_bytes(headers: Option<&impl Headers>) -> usize {
    headers
        .into_iter()
        .flat_map(Headers::iter)
        .map(|h| h.key.len() + h.value.map_or(0, <[u8]>::len))
        .sum()
}

fn weight(records: &[Output]) -> usize {
    records
        .iter()
        .map(|r| {
            r.key.len() + r.value.as_ref().map_or(0, |v| v.len()) + header_bytes(r.headers.as_ref())
        })
        .sum()
}

fn too_large() -> StateAccessError {
    StateAccessError::Store {
        message: "Send decision exceeds capacity".into(),
        category: ErrorCategory::Permanent,
    }
}

pub(crate) fn failed(e: impl Error) -> StateAccessError {
    StateAccessError::store_as(&e, ErrorCategory::Transient)
}

#[cfg(test)]
mod tests;
