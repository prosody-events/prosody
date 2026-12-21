//! A model broker with one partition, as the outbox of the handlers.

use crate::batch::{
    Answer, BatchAccessError, CancelSignal, EnqueueError, Outbox, Record, SendError,
};
use crate::error::{ClassifyError, ErrorCategory};
use crate::record::{RecordId, Sender};
use crate::{JsonCodec, Key, Topic};
use parking_lot::Mutex;
use serde_json::Value;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::Span;

/// A model broker with one partition. It confirms a budget of records, and
/// each later delivery fails.
#[derive(Clone, Default)]
pub(super) struct Broker(Arc<Mutex<Partition>>);

#[derive(Default)]
struct Partition {
    budget: Option<usize>,
    /// The confirmed records in offset order: the key, the payload, and the
    /// identity header.
    log: Vec<(Key, Option<Value>, RecordId)>,
}

impl Broker {
    /// Confirms the next `budget` records, or each record with `None`.
    pub(super) fn confirm(&self, budget: Option<u8>) {
        self.0.lock().budget = budget.map(usize::from);
    }

    pub(super) fn log(&self) -> Vec<(Key, Option<Value>, RecordId)> {
        self.0.lock().log.clone()
    }
}

impl Outbox<Value> for Broker {
    type Error = Lost;
    type SendError = SendError<Lost>;

    fn hold(
        &self,
        topic: Topic,
        key: &str,
        sender: Sender,
        payload: Value,
    ) -> Result<Record, Self::SendError> {
        let mut bytes = Vec::new();
        let id = RecordId::of::<JsonCodec>(payload, &mut bytes, |content| {
            RecordId::derived(sender, topic, key, Some(content))
        })
        .map_err(|_| SendError::Serialization(Lost::Payload))?;
        Ok(Record::new(topic, key, Some(bytes.into()), id))
    }

    fn excise(&self, topic: Topic, key: &str, sender: Sender) -> Result<Record, BatchAccessError> {
        let id = RecordId::derived(sender, topic, key, None);
        Ok(Record::new(topic, key, None, id))
    }

    fn bytes(&self, record: &Record) -> usize {
        record.bytes("")
    }

    fn send_timeout(&self) -> Option<Duration> {
        None
    }

    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        _span: &Span,
    ) -> Result<impl Future<Output = Result<(), Lost>> + Send + 'a, EnqueueError<Lost>> {
        let mut partition = self.0.lock();
        if let Some(budget) = &mut partition.budget {
            let Some(left) = budget.checked_sub(1) else {
                return Ok(ready(Err(Lost::Delivery)));
            };
            *budget = left;
        }
        let payload = record.payload.as_deref().map(serde_json::from_slice);
        let payload = payload
            .transpose()
            .map_err(|_| EnqueueError::Failed(Lost::Payload))?;
        let entry = (record.key.clone(), payload, record.id.clone());
        partition.log.push(entry);
        Ok(ready(Ok(())))
    }

    fn stopped(&self) -> Lost {
        Lost::Delivery
    }

    fn answer(
        &self,
        _answer: Answer,
        _cancel: CancelSignal<'_>,
    ) -> impl Future<Output = ()> + Send {
        ready(())
    }
}

impl ClassifyError for Lost {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Delivery => ErrorCategory::Transient,
            Self::Payload => ErrorCategory::Permanent,
        }
    }
}

/// A record that the broker did not confirm.
#[derive(Debug, Error)]
pub(super) enum Lost {
    #[error("the broker lost the record")]
    Delivery,
    #[error("the payload did not serialize")]
    Payload,
}
