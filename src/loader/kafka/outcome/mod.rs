//! Proof of the Kafka outcome of a decided transactional batch.
//!
//! A new owner of a source partition can find a saved [`Decision`]. The
//! transaction of that batch committed, aborted, or is still open. Elapsed
//! time proves none of these. [`OutcomeReader::prove`] reads the saved offsets
//! and returns an [`Outcome`] only from evidence that the broker gives now:
//!
//! - **Committed.** A `read_committed` reader finds the exact record of each
//!   output at its saved offset, after a fresh committed end passed it.
//! - **Aborted.** A `read_committed` reader moves past each saved offset with
//!   no record there. A `read_uncommitted` reader then finds the exact record
//!   of each output at its offset, while retention and topic identity hold. The
//!   aborted records come back in their original slots, so recovery can send
//!   them again.
//!
//! A timeout, an end of partition, or a cached watermark proves neither, so
//! the reader returns [`Outcome::Unresolved`] and the caller tries again.
//! Evidence that no transaction can give stops recovery with a
//! [`OutcomeError::Stopped`] error.
//!
//! The reader uses its own consumers, with no offset reset and no cache. It
//! creates them only for a batch with outputs, and it never uses a producer.

use super::{LoaderConfiguration, client_config};
use crate::decision::TopicId;
use crate::decision::limits::Limits;
use crate::{Partition, Topic};
use pass::record_bytes;
use rdkafka::config::ClientConfig;
use rdkafka::error::KafkaError;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::error;
use whoami::hostname;

mod error;
mod pass;
mod read;
mod targets;
#[cfg(test)]
mod tests;

pub(crate) use error::{At, OutcomeError, Reason};
pub(crate) use targets::Targets;

/// The most proofs that one reader and its clones run at a time. Each proof
/// holds a thread and two consumers until its reads stop. Later proofs wait
/// for a permit.
const PROOFS: usize = 8;

/// The result of one proof.
#[derive(Debug)]
pub(crate) enum Outcome {
    /// Kafka committed the transaction. Every output is visible.
    Committed,
    /// Kafka aborted the transaction. The replay holds the record of each
    /// output.
    Aborted(Replay),
    /// The evidence is not complete. The transaction can still be open, or a
    /// read did not finish in time.
    Unresolved,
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

/// The current Kafka id of each topic.
pub(crate) trait TopicIds {
    /// The id of `topic` now, or `None` when the topic does not exist.
    fn current(
        &self,
        topic: Topic,
    ) -> impl Future<Output = Result<Option<TopicId>, KafkaError>> + Send;
}

/// Proves the outcome of decided batches. It holds no consumer between
/// proofs.
///
/// A client makes one reader and gives a clone to each partition. The clones
/// share one limit of [`PROOFS`] concurrent proofs.
#[derive(Clone, Debug)]
pub(crate) struct OutcomeReader {
    client: ClientConfig,
    proofs: Arc<Semaphore>,
    max_bytes: usize,
}

impl OutcomeReader {
    /// A reader for the brokers of `config`. Each proof copies at most the
    /// call bytes of `limits` in raw records. No batch of the client holds
    /// more.
    ///
    /// # Errors
    ///
    /// Returns an error when the hostname for the client id is unavailable,
    /// or when librdkafka rejects the configuration.
    pub(crate) fn new(config: &LoaderConfiguration, limits: Limits) -> Result<Self, OutcomeError> {
        let client_id = hostname().map_err(|error| OutcomeError::Hostname(Arc::new(error)))?;
        let mut client = client_config(config, &client_id);
        client
            .set("auto.offset.reset", "error")
            .set("enable.partition.eof", "false");
        client.create_native_config()?;
        Ok(Self {
            client,
            proofs: Arc::new(Semaphore::new(PROOFS)),
            max_bytes: limits.call().bytes,
        })
    }

    /// Proves the outcome of the transaction of `targets`. The proof waits
    /// for a permit, and then reads for up to `wait`. It returns
    /// [`Outcome::Unresolved`] only after `wait` passes with no complete
    /// evidence, so the caller can try again at once.
    ///
    /// The proof checks the recovery deadline and the id of each destination
    /// before and after its reads. Its reads run on a thread of their own. If
    /// the caller drops the proof, the reads stop within about five seconds.
    ///
    /// # Errors
    ///
    /// Returns [`OutcomeError::Stopped`] for evidence that no transaction can
    /// give, [`OutcomeError::Oversized`] for records over the byte limit, and
    /// a Kafka error when a broker request fails.
    pub(crate) async fn prove<I: TopicIds>(
        &self,
        targets: &Arc<Targets>,
        ids: &I,
        wait: Duration,
    ) -> Result<Outcome, OutcomeError> {
        let permit = Arc::clone(&self.proofs)
            .acquire_owned()
            .await
            // Nothing closes the semaphore, so this error cannot occur.
            .map_err(|_| OutcomeError::Closed)?;
        let deadline = Instant::now() + wait;
        targets.check(ids).await?;
        let outcome = read::outcome(&self.client, targets, self.max_bytes, permit, deadline)
            .await
            .inspect_err(|error| {
                if matches!(error, OutcomeError::Oversized { .. }) {
                    error!(
                        %error,
                        "Raise max_transactional_bytes_per_call, or move the partition to a \
                         client with a higher limit."
                    );
                }
            })?;
        targets.check(ids).await?;
        Ok(outcome)
    }
}
