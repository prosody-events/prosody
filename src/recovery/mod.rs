//! Recovery of a decided transactional batch before a partition dispatches.
//!
//! A decision in the segment row means that an earlier owner decided a
//! batch and did not finish it. The new owner must finish that batch before
//! admission, deduplication or dispatch of any event of the partition. It
//! never runs a handler for the batch again, and never restores a decided
//! stage.
//!
//! [`Recovery::recover`] reads the row once. For a decision, it proves the
//! Kafka outcome of the batch from the brokers, and acts only on proof:
//!
//! - **Committed.** Every promotion finished before the commit request, so
//!   recovery only retires the sources of each run.
//! - **Aborted.** Recovery finishes each decided stage, and sends the aborted
//!   records again, with their bytes, in a fresh transaction. It saves the new
//!   offsets in one update before it requests the commit. The batch keeps its
//!   identity and its original deadline. It then retires the sources.
//! - **Unresolved.** The transaction can still be open. Recovery proves again.
//!   Elapsed time never proves an abort.
//!
//! The clear of the row comes last. Only then can the partition decide its
//! next batch. Evidence that no transaction can give stops recovery, keeps
//! the decision, and stops the partition.

use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::coordinator::Settings;
use crate::decision::limits::Limits;
use crate::decision::store::{
    DecisionStore, DecisionWriter, OpenError, Pending, Unresolved, Update,
};
use crate::decision::{Decision, InvalidDecision, SegmentKey};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::loader::{Outcome, OutcomeError, RawRecord, Targets};
use crate::producer::transaction::{
    CapacityError, Coordinates, Factory, Lease, LeaseError, Ownership, SendError, Transactions,
};
use crate::state::resume::ResumeError;
use crate::state::retry::{Step, StepOutcome, retry_step, retry_until_done};
use crate::state::store::CellStore;
use crate::timers::store::{SegmentVersion, TriggerStore};
use std::error::Error;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::{debug, warn};

pub(crate) mod deferred;
mod keyed;
mod partition;

pub(crate) use keyed::Keyed;
pub(crate) use partition::{Recovering, Sending};

/// The longest read of one proof. A proof without complete evidence then
/// returns, and recovery proves again.
const WAIT: Duration = Duration::from_secs(5);

/// The step that checks a destination of a decided batch again.
const VERIFY: Step<'static> = Step {
    action: "check a destination topic of a decided batch",
    key: None,
    collection: None,
    on_rejection: "Prosody keeps the decision, sends nothing, and checks again.",
};

/// The step that raises the segment version after the row exists.
const RAISE: Step<'static> = Step {
    action: "raise the timer segment version of a partition to version 6",
    key: None,
    collection: None,
    on_rejection: "Prosody tries again.",
};

/// The step that reads the segment row.
const OPEN: Step<'static> = Step {
    action: "read the pending batch of a partition",
    key: None,
    collection: None,
    on_rejection: "The partition processes no events. Check its row in the pending_sends table.",
};

/// The step that proves the Kafka outcome of a decided batch.
const PROVE: Step<'static> = Step {
    action: "prove the Kafka outcome of a decided batch",
    key: None,
    collection: None,
    on_rejection: "Recovery stops and keeps the decision. The partition processes no events. \
                   Inspect the batch.",
};

/// The step that sends the aborted records of a decided batch again.
const RESEND: Step<'static> = Step {
    action: "send the records of an aborted batch again",
    key: None,
    collection: None,
    on_rejection: "Recovery stops and keeps the decision. The partition processes no events.",
};

/// Proves the Kafka outcome of a decision from the brokers.
pub(crate) trait Prove: Send + Sync {
    /// Proves the outcome of the transaction of `targets`, the outputs of a
    /// decision. The proof uses no producer, and reads for up to `wait`.
    ///
    /// `targets` is never empty. A valid decision always has an output, so a
    /// decision without one is corrupt data. Recovery then stops before any
    /// proof and keeps the row. It never takes such a decision as aborted.
    ///
    /// [`Outcome::Aborted`] holds one record for each output, in run order
    /// and then call order. Its replay keeps a proof permit until it drops.
    ///
    /// # Errors
    ///
    /// Returns [`OutcomeError::Stopped`] for evidence that no transaction can
    /// give, and [`OutcomeError::Oversized`] for records over the call byte
    /// limit.
    fn prove(
        &self,
        targets: &Arc<Targets>,
        wait: Duration,
    ) -> impl Future<Output = Result<Outcome, OutcomeError>> + Send;
}

/// The recovery of one source partition.
pub(crate) struct Recovery<'a, F: Factory, O, P, C, D, T: TriggerStore> {
    /// The transactional producers of the client. A resend leases one.
    /// `None` when the client has no producer: recovery then finishes only
    /// an idle row, and stops on a decided batch.
    pub(crate) transactions: Option<&'a Transactions<F>>,
    /// The ownership of the partition. Recovery stops when the client loses
    /// it.
    pub(crate) owner: O,
    /// The proof of Kafka outcomes.
    pub(crate) prover: &'a P,
    /// The settings of the partition. A decision of another dedup version
    /// names dedup ids that the consumer does not derive, and a decision over
    /// the limits cannot be read.
    pub(crate) settings: &'a Settings,
    /// The segment version: the one that the assignment read, or V6 after
    /// an earlier recovery of the assignment raised it.
    pub(crate) version: SegmentVersion,
    /// The keyed state of the partition.
    pub(crate) keyed: Keyed<'a, C, D, T>,
}

/// The records of a resend, and the transaction that holds them.
type Resent<F> = (Lease<F>, Vec<Coordinates>);

impl<F, O, P, C, D, T> Recovery<'_, F, O, P, C, D, T>
where
    F: Factory,
    O: Ownership + Clone + 'static,
    P: Prove,
    C: CellStore,
    D: DeduplicationStore,
    T: TriggerStore,
{
    /// Reads the row of `segment` from `store`, and finishes its decided
    /// batch. Returns the writer of the idle row, so the partition can decide
    /// its next batch.
    ///
    /// The read is also the upgrade to V6. Before V6, a missing row is new:
    /// recovery writes it idle, and keeps any row that exists. It then raises
    /// the segment to V6, and repeats until the write succeeds. On V6, a
    /// missing row stops recovery.
    ///
    /// # Errors
    ///
    /// Returns a [`RecoveryError`] when the row is missing or unreadable, the
    /// evidence contradicts the decision, a write stops with an unknown
    /// outcome, or the client loses the partition. The decision stays, and
    /// the partition must process no events.
    pub(crate) async fn recover<S: DecisionStore + Clone>(
        &self,
        store: S,
        segment: SegmentKey,
    ) -> Result<DecisionWriter<S>, RecoveryError<S::Error, C::Error>> {
        let alert = RetryAlert::default();
        let lost = || !self.owner.owned();
        let limits = self.settings.limits;
        // A segment before V6 has never decided a batch. Its missing row is
        // new, so recovery writes it idle. Any row that exists stays.
        let upgrade = self.version < SegmentVersion::V6;
        // Only a store failure retries. Missing or unreadable evidence stays
        // so on a retry, so it stops recovery at once.
        let open = || async {
            let opened = if upgrade {
                DecisionWriter::initialize(store.clone(), segment, limits, &alert, lost).await
            } else {
                DecisionWriter::open(store.clone(), segment, limits).await
            };
            match opened {
                Err(OpenError::Store(error)) => Err(error),
                opened => Ok(opened),
            }
        };
        let (mut writer, pending) = match retry_step(&alert, lost, OPEN, open).await {
            StepOutcome::Done(opened) => opened.map_err(RecoveryError::Open)?,
            StepOutcome::Skip(error) => return Err(RecoveryError::Open(OpenError::Store(error))),
            StepOutcome::Abandon => return Err(RecoveryError::Revoked),
        };
        // The row exists now, so the segment can name V6. A V6 segment
        // whose row is missing stopped above.
        if upgrade {
            let raise = || self.keyed.timers.raise_version(SegmentVersion::V6);
            if !retry_until_done(&alert, lost, RAISE, raise).await {
                return Err(RecoveryError::Revoked);
            }
        }
        let Pending::Decided(decision) = pending else {
            return Ok(writer);
        };
        let mut decision = *decision;
        if *decision.version() != self.settings.version {
            return Err(RecoveryError::Version(decision.version().clone()));
        }
        let transactions = self.transactions.ok_or(RecoveryError::NoProducer)?;

        loop {
            // A valid decision has an output, so absent targets are corrupt
            // data. Recovery never infers an abort from them.
            let targets = Targets::new(segment, &decision).ok_or(InvalidDecision::Outputs)?;
            let replay = match self
                .prove(segment, &Arc::new(targets), &decision, &alert)
                .await?
            {
                Outcome::Committed => break,
                Outcome::Unresolved => continue,
                Outcome::Aborted(replay) => replay,
            };
            self.keyed.finish(decision.runs(), &alert, lost).await?;

            // Each destination must keep the records of the resend for the
            // recovery window. The check bypasses the cache of the client.
            let window = self.settings.window.into();
            for destination in decision.destinations() {
                let check = || transactions.verify(destination.name, window);
                if !retry_until_done(&alert, lost, VERIFY, check).await {
                    return Err(RecoveryError::Revoked);
                }
            }

            // The replay keeps its proof permit until the resend commits or
            // fails, so the copies of its records stay within the bound.
            let records = replay.records();
            let (lease, coordinates) = self.resend(transactions, records, &alert).await?;
            let replacement = replaced(&decision, &coordinates, limits)?;
            writer = writer
                .write(Update::decide(&replacement), &alert, lost)
                .await?;
            decision = replacement;
            match lease.commit().await {
                Ok(()) => break,
                // The saved offsets name the records of this transaction, so
                // the next proof shows its outcome.
                Err(failure) => warn!(
                    ?segment,
                    %failure,
                    "Kafka did not commit the records that recovery sent again. Prosody proves \
                     the outcome and sends them again if Kafka aborted them."
                ),
            }
        }

        self.keyed.retire(decision.runs(), &alert, lost).await?;
        Ok(writer.write(Update::CLEAR, &alert, lost).await?)
    }

    /// Proves the outcome of `decision` until the proof succeeds or stops.
    async fn prove<E: Error + 'static>(
        &self,
        segment: SegmentKey,
        targets: &Arc<Targets>,
        decision: &Decision,
        alert: &RetryAlert,
    ) -> Result<Outcome, RecoveryError<E, C::Error>> {
        let lost = || !self.owner.owned();
        let prove = || self.prover.prove(targets, WAIT);
        match retry_step(alert, lost, PROVE, prove).await {
            StepOutcome::Done(Outcome::Unresolved) => {
                debug!(
                    ?segment,
                    batch = ?decision.batch(),
                    "The transaction of a decided batch has no proven outcome yet. Prosody proves \
                     it again."
                );
                Ok(Outcome::Unresolved)
            }
            StepOutcome::Done(outcome) => Ok(outcome),
            StepOutcome::Skip(error) => Err(RecoveryError::Outcome(error)),
            StepOutcome::Abandon => Err(RecoveryError::Revoked),
        }
    }

    /// Sends `records` again in a fresh transaction. Returns the open
    /// transaction and the coordinates of each record, in the order of
    /// `records`.
    async fn resend<E: Error + 'static>(
        &self,
        transactions: &Transactions<F>,
        records: &[RawRecord],
        alert: &RetryAlert,
    ) -> Result<Resent<F>, RecoveryError<E, C::Error>> {
        let lost = || !self.owner.owned();
        let requester = transactions.requester(self.owner.clone());
        let attempt = || async {
            let reservation = transactions.reserve_raw(records).await?;
            let lease = requester.begin(reservation).await?;
            let mut coordinates = Vec::with_capacity(records.len());
            match lease.send(records, |placed| coordinates.push(placed)).await {
                Ok(lease) => Ok((lease, coordinates)),
                Err(failed) => {
                    let (error, aborted) = failed.abort().await;
                    if let Err(abort) = aborted {
                        warn!(%abort, "Kafka did not confirm the abort of a resend.");
                    }
                    Err(ResendError::Send(error))
                }
            }
        };
        match retry_step(alert, lost, RESEND, attempt).await {
            StepOutcome::Done(resent) => Ok(resent),
            StepOutcome::Skip(error) => Err(RecoveryError::Resend(error)),
            StepOutcome::Abandon => Err(RecoveryError::Revoked),
        }
    }
}

/// The decision of `decision` with the offsets of its resent records. It
/// keeps the batch, the version and the deadline.
fn replaced(
    decision: &Decision,
    coordinates: &[Coordinates],
    limits: Limits,
) -> Result<Decision, InvalidDecision> {
    let mut runs = decision.runs().to_vec();
    let outputs = runs.iter_mut().flat_map(|run| &mut run.outputs);
    for (output, placed) in outputs.zip(coordinates) {
        output.partition = placed.partition();
        output.offset = placed.offset();
    }
    Decision::new(
        decision.batch(),
        decision.version().clone(),
        decision.deadline(),
        runs.into(),
        limits,
    )
}

/// A recovery that stopped. The decision stays in the row, and the partition
/// must process no events.
#[derive(Debug, Error)]
pub(crate) enum RecoveryError<E: Error + 'static, C: Error + 'static> {
    /// The segment row is missing, unreadable, or in an unsupported format.
    #[error(transparent)]
    Open(OpenError<E>),

    /// The decision names dedup ids of another dedup version.
    #[error("the decided batch uses dedup version {0}, which the consumer does not use")]
    Version(Arc<str>),

    /// The Kafka evidence contradicts the decision.
    #[error(transparent)]
    Outcome(OutcomeError),

    /// The keyed state contradicts the decided stage of a run.
    #[error(transparent)]
    Stage(ResumeError<C>),

    /// The records of an aborted batch cannot be sent again.
    #[error(transparent)]
    Resend(ResendError),

    /// The resent offsets do not form a valid decision.
    #[error(transparent)]
    Invalid(#[from] InvalidDecision),

    /// A write of the segment row stopped with an unknown outcome.
    #[error(transparent)]
    Unresolved(#[from] Unresolved),

    /// The deferred queue or retry slot contradicts the decision.
    #[error("cannot confirm completion of a decided deferred timer")]
    Deferred,

    /// The client lost the partition.
    #[error("the client lost the partition during recovery")]
    Revoked,

    /// The coordinator stopped the partition after a batch gave up.
    #[error("a transactional batch of this assignment stopped before it finished")]
    Stopped,

    /// The row holds a decided batch, and the client has no producer to
    /// prove or send it.
    #[error(
        "the partition has a decided batch, and the client has no producer. Run a client with a \
         producer to finish this batch"
    )]
    NoProducer,
}

/// A failed resend of the records of an aborted batch.
#[derive(Debug, Error)]
pub(crate) enum ResendError {
    /// The records do not fit in the client capacity. A valid decision fits
    /// the limits of the client that decided it, so the limits of this
    /// client are smaller.
    #[error(
        "{0}. Prosody keeps the decision and tries again. Set the transactional limits of the \
         client to at least the limits of the client that decided the batch."
    )]
    Capacity(#[from] CapacityError),

    /// No producer began the transaction.
    #[error(transparent)]
    Lease(#[from] LeaseError),

    /// A record failed.
    #[error(transparent)]
    Send(SendError),
}

impl ClassifyError for ResendError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Send(SendError::Unreserved) => ErrorCategory::Permanent,
            Self::Capacity(CapacityError::Closed(_)) | Self::Lease(LeaseError::Revoked) => {
                ErrorCategory::Terminal
            }
            Self::Capacity(CapacityError::Exceeded)
            | Self::Lease(LeaseError::Pool(_) | LeaseError::Begin(_))
            | Self::Send(SendError::Clock(_) | SendError::Invalid { .. }) => {
                ErrorCategory::Transient
            }
            Self::Send(SendError::Kafka(error)) => error.classify_error(),
        }
    }
}
