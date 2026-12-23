//! Recovery checks saved offsets before it sends any record again.
//! The loader checks visibility first. Only a gap needs the full log.
//! Recovery skips records that Kafka removed from both views.

use super::{KafkaFetcher, Request, Waiter};
use crate::decision::limits::Limits;
use crate::recovery::Prove;
use crate::{Codec, JsonCodec, Partition, Topic};
use educe::Educe;
use futures::{TryStreamExt, stream};
use pass::{Proof, conclude, record_bytes};
pub(super) use read::Inspection;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

mod error;
mod pass;
mod read;
mod targets;
#[cfg(test)]
mod tests;

pub(crate) use error::{At, OutcomeError, Reason};
pub(crate) use targets::Targets;

/// A permit bounds both the concurrent reads and the retained replay bytes.
const PROOFS: usize = 8;
const PARTITIONS: usize = 32;
pub(super) const REQUESTS: usize = PROOFS * PARTITIONS;

/// The result of one proof.
#[derive(Debug)]
pub(crate) enum Outcome {
    /// Kafka committed the transaction. Every surviving output is visible.
    Committed,
    /// No output is visible. Only the surviving records can be sent again.
    Replay(Replay),
}

/// The records of an aborted batch, in the order of the outputs in the
/// decision.
///
/// A replay holds one of the [`PROOFS`] permits of its reader until it
/// drops. Keep it until the last resend of its records ends. The copies of
/// one reader then stay within [`PROOFS`] batches of the call byte limit.
#[derive(Debug)]
pub(crate) struct Replay {
    records: Vec<RawRecord>,
    /// Original output positions in ascending order.
    pub(crate) slots: Vec<usize>,
    _permit: OwnedSemaphorePermit,
}

/// One header of a record: its key, and its value or `None` for a null
/// value.
pub(crate) type Header = (Box<str>, Option<Box<[u8]>>);

/// One record as the broker stores it, before any decode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RawRecord {
    /// The topic of the record.
    pub(crate) topic: Topic,
    /// The partition of the record.
    pub(crate) partition: Partition,
    /// The key bytes, or `None` for a null key.
    pub(crate) key: Option<Box<[u8]>>,
    /// The value bytes, or `None` for a tombstone.
    pub(crate) payload: Option<Box<[u8]>>,
    /// Each header in order.
    pub(crate) headers: Vec<Header>,
}

impl Replay {
    /// The records, in the order of the outputs in the decision.
    pub(crate) fn records(&self) -> &[RawRecord] {
        &self.records
    }

    /// A replay of `records` that holds `permit`, for a test prover.
    #[cfg(test)]
    pub(crate) fn new(
        records: Vec<RawRecord>,
        slots: Vec<usize>,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            slots,
            records,
            _permit: permit,
        }
    }
}

impl RawRecord {
    /// The bytes of the record, as [`Budget`](crate::decision::limits::Budget)
    /// counts them. Returns `None` when the sum overflows.
    pub(crate) fn bytes(&self) -> Option<usize> {
        let headers = self
            .headers
            .iter()
            .map(|(name, value)| (&**name, value.as_deref()));
        record_bytes(self.key.as_deref(), self.payload.as_deref(), headers)
    }
}

/// Recovery shares the loader and its poll thread with ordinary lookups.
/// Each proof can hold at most one batch of raw records.
#[derive(Educe)]
#[educe(Clone(bound()))]
pub(crate) struct KafkaProof<C: Codec = JsonCodec> {
    loader: KafkaFetcher<C>,
    proofs: Arc<Semaphore>,
    max_bytes: usize,
}

impl<C: Codec> KafkaProof<C> {
    pub(crate) fn new(loader: KafkaFetcher<C>, limits: Limits) -> Self {
        Self {
            loader,
            proofs: Arc::new(Semaphore::new(PROOFS)),
            max_bytes: limits.call().bytes,
        }
    }
}

impl<C: Codec> Prove for KafkaProof<C> {
    async fn prove(&self, targets: &Arc<Targets>) -> Result<Outcome, OutcomeError> {
        let permit = self
            .proofs
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| OutcomeError::Closed)?;
        let proof = conclude(targets, self.max_bytes, |pass| async move {
            let pass = &pass;
            let partitions = targets.partitions().iter().enumerate();
            stream::iter(partitions.map(Ok))
                .try_for_each_concurrent(PARTITIONS, |(index, partition)| async move {
                    let (tx, rx) = oneshot::channel();
                    self.loader.lifecycle.lock().load(Request {
                        topic: partition.topic,
                        partition: partition.partition,
                        offset: partition.first.offset,
                        waiter: Waiter::Inspect(Inspection {
                            pass: pass.clone(),
                            index,
                            tx,
                        }),
                    })?;
                    rx.await.map_err(|_| OutcomeError::Closed)?
                })
                .await
        })
        .await?;
        Ok(match proof {
            Proof::Committed => Outcome::Committed,
            Proof::Replay(records, slots) => Outcome::Replay(Replay {
                records,
                slots,
                _permit: permit,
            }),
        })
    }
}
