//! The loader observes the exact bytes before the codec can change them.

use super::pass::{Pass, Received, record_bytes};
use super::{OutcomeError, RawRecord};
use crate::record::RECORD_ID_HEADER;
use crate::{Offset, Topic};
use parking_lot::Mutex;
use rdkafka::Message;
use rdkafka::message::{BorrowedMessage, Headers};
use std::sync::Arc;
use tokio::sync::oneshot;

/// One partition of a proof. Only its next saved offset waits in the loader.
pub(in crate::loader::kafka) struct Inspection {
    pub(super) pass: Arc<Mutex<Pass>>,
    pub(super) index: usize,
    pub(in crate::loader::kafka) tx: oneshot::Sender<Result<(), OutcomeError>>,
}

impl Inspection {
    pub(in crate::loader::kafka) fn visible(&self) -> bool {
        self.pass.lock().visible()
    }

    /// Consume all gaps before the position and the record there, if any.
    pub(in crate::loader::kafka) fn advance(
        self,
        position: Offset,
        message: Option<&BorrowedMessage<'_>>,
    ) -> Option<(Offset, Self)> {
        let mut pass = self.pass.lock();
        if let Some(message) = message {
            if let Err(error) = pass.record(self.index, message) {
                let _ = self.tx.send(Err(error));
                return None;
            }
        } else {
            pass.position(self.index, position);
        }
        let next = pass.next(self.index);
        drop(pass);
        if let Some(offset) = next {
            return Some((offset, self));
        }
        let _ = self.tx.send(Ok(()));
        None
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
