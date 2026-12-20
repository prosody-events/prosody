//! The records that a transaction sends: the held records of an attempt, and
//! the aborted records of a decided batch that recovery sends again.

use super::{Member, SendError};
use crate::batch::{EnqueueError, Record};
#[cfg(test)]
use crate::loader::RawRecord;
use crate::{Offset, Partition, Topic};
use tracing::Span;
#[cfg(test)]
use tracing::info_span;

/// A record that a [`Lease`](super::Lease) can send.
pub(crate) trait Outgoing: Sync {
    /// The topic of the record.
    fn topic(&self) -> Topic;

    /// The span of the enqueue and the delivery of the record.
    fn span(&self) -> Span;

    /// The bytes of the record that count against the client capacity. Each
    /// record of the client carries the header `source_system`.
    fn bytes(&self, source_system: &str) -> usize;

    /// Enqueues the record on `member`, as [`Member::enqueue`] does.
    ///
    /// # Errors
    ///
    /// Returns [`EnqueueError::Full`] when the producer queue has no room.
    fn enqueue<'a, M: Member>(
        &'a self,
        member: &'a M,
        span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    >;
}

impl Outgoing for Record {
    fn topic(&self) -> Topic {
        self.topic
    }

    fn span(&self) -> Span {
        Record::span(self)
    }

    fn bytes(&self, source_system: &str) -> usize {
        Record::bytes(self, source_system)
    }

    fn enqueue<'a, M: Member>(
        &'a self,
        member: &'a M,
        span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        member.enqueue(self, span)
    }
}

/// A raw record already holds every header, so its bytes never depend on the
/// client.
#[cfg(test)]
impl Outgoing for RawRecord {
    fn topic(&self) -> Topic {
        self.topic
    }

    fn span(&self) -> Span {
        info_span!(
            "resend",
            otel.kind = "producer",
            messaging.system = "kafka",
            topic = %self.topic,
            partition = self.partition,
        )
    }

    fn bytes(&self, _source_system: &str) -> usize {
        let headers = self.headers.iter();
        let headers =
            headers.map(|(name, value)| name.len() + value.as_ref().map_or(0, |v| v.len()));
        self.key.as_ref().map_or(0, |key| key.len())
            + self.payload.as_ref().map_or(0, |payload| payload.len())
            + headers.sum::<usize>()
    }

    fn enqueue<'a, M: Member>(
        &'a self,
        member: &'a M,
        span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        member.resend(self, span)
    }
}
