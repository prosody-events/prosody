//! A producer of the broker and its transactions.

use super::{Broker, State};
use crate::batch::{EnqueueError, Record};
use crate::loader::RawRecord;
use crate::producer::transaction::{Failure, Member, SendError};
use crate::record::RECORD_ID_HEADER;
use crate::timers::datetime::CompactDateTime;
use crate::{Offset, Partition, SOURCE_SYSTEM_HEADER};
use parking_lot::Mutex;
use rdkafka::error::{KafkaError, KafkaResult};
use std::future::Future;
use std::mem::take;
use std::sync::atomic::Ordering;
use tokio::time::sleep;
use tracing::Span;

/// A producer of the broker. It holds the entries of its open transaction.
pub(crate) struct Producer {
    pub(super) broker: Broker,
    pub(super) open: Mutex<Vec<usize>>,
}

impl Producer {
    /// Ends the open transaction with `state`, unless the producer is dead.
    fn end(&self, state: State) -> Result<(), Failure> {
        if self.broker.dead() {
            return Err(Failure::Unknown(KafkaError::Canceled));
        }
        let log = &self.broker.log;
        let open = take(&mut *self.open.lock());
        if open.is_empty() {
            log.empty.fetch_add(1, Ordering::SeqCst);
        }
        {
            let mut entries = log.entries.lock();
            for &index in &open {
                if let Some(entry) = entries.get_mut(index) {
                    entry.state = state;
                }
            }
        }
        if state == State::Committed {
            log.visible.lock().extend(open);
        }
        log.changes.send_modify(|changes| *changes += 1);
        Ok(())
    }

    /// The future of the delivery of an entry at `offset` of `partition`.
    fn delivery(
        &self,
        partition: Partition,
        offset: Offset,
    ) -> impl Future<Output = Result<(Partition, Offset), SendError>> + Send + use<> {
        let log = self.broker.log.clone();
        async move {
            sleep(log.delay).await;
            log.deliveries.park().await;
            if let Some(error) = log.failing_delivery.lock().take() {
                return Err(error.into());
            }
            Ok((partition, offset))
        }
    }
}

impl Member for Producer {
    fn begin(&self) -> KafkaResult<()> {
        let log = &self.broker.log;
        log.begins.fetch_add(1, Ordering::SeqCst);
        log.beginning.notify_one();
        drop(log.hold_begins.blocking_read());
        Ok(())
    }

    fn commit(&self) -> Result<(), Failure> {
        let log = &self.broker.log;
        log.commits.fetch_add(1, Ordering::SeqCst);
        if log.forbidden.load(Ordering::SeqCst) {
            log.early.fetch_add(1, Ordering::SeqCst);
        }
        log.committing.notify_one();
        if log.failing.load(Ordering::SeqCst) {
            return Err(Failure::Unknown(KafkaError::Canceled));
        }
        drop(log.hold_commits.blocking_read());
        self.end(State::Committed)?;
        log.committed.notify_one();
        drop(log.hold_returns.blocking_read());
        Ok(())
    }

    fn abort(&self) -> Result<(), Failure> {
        let log = &self.broker.log;
        log.aborting.notify_waiters();
        drop(log.hold.blocking_read());
        self.end(State::Aborted)?;
        log.aborts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        _span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        if self.broker.dead() {
            return Err(EnqueueError::Failed(KafkaError::Canceled.into()));
        }
        if let Some(error) = self.broker.log.failing_send.lock().take() {
            return Err(EnqueueError::Failed(error.into()));
        }
        let broker = &self.broker;
        let mut first = broker.log.first.lock();
        if first.is_none()
            && let Ok(now) = CompactDateTime::now()
        {
            *first = Some(now);
        }
        drop(first);
        let partition = broker.partition_of(&record.key);
        let raw = RawRecord {
            topic: record.topic,
            partition,
            key: Some(record.key.as_bytes().into()),
            payload: record.payload.clone(),
            headers: vec![
                (
                    SOURCE_SYSTEM_HEADER.into(),
                    Some(broker.source.as_bytes().into()),
                ),
                (
                    RECORD_ID_HEADER.into(),
                    Some(record.id.as_str().as_bytes().into()),
                ),
            ],
        };
        let (_, offset) = broker.append(self, raw);
        broker.log.enqueued.notify_waiters();
        Ok(self.delivery(partition, offset))
    }

    fn resend<'a>(
        &'a self,
        record: &'a RawRecord,
        _span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        if self.broker.dead() {
            return Err(EnqueueError::Failed(KafkaError::Canceled.into()));
        }
        let (_, offset) = self.broker.append(self, record.clone());
        Ok(self.delivery(record.partition, offset))
    }
}
