//! The producers of the broker: the members that the transaction pool of
//! the test leases. Each producer appends to the log of its broker, and ends
//! its open transaction with a commit or an abort.

use super::{Broker, State};
use crate::batch::{EnqueueError, Record};
use crate::loader::RawRecord;
use crate::producer::transaction::{Factory, Failure, Member, SendError};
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
    broker: Broker,
    /// The log entries of the open transaction.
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
        let delay = self.broker.log.delay;
        async move {
            sleep(delay).await;
            Ok((partition, offset))
        }
    }
}

impl Factory for Broker {
    type Member = Producer;

    fn create(&self, _n: usize) -> KafkaResult<Producer> {
        Ok(Producer {
            broker: self.clone(),
            open: Mutex::default(),
        })
    }

    fn source_system(&self) -> &str {
        &self.source
    }
}

impl Member for Producer {
    fn begin(&self) -> KafkaResult<()> {
        self.broker.log.begins.fetch_add(1, Ordering::SeqCst);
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
