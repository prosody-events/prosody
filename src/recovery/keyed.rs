//! The keyed-state steps of recovery: finish the decided stage of each run,
//! and retire the sources of each run.

use super::RecoveryError;
use crate::SegmentId;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::decision::{Run, Source};
use crate::error::RetryAlert;
use crate::state::STATE_FANOUT_CONCURRENCY;
use crate::state::fanout::CollectionBudget;
use crate::state::registry::CollectionDefRegistry;
use crate::state::resume::{DecidedStage, ResumeError};
use crate::state::retry::{Step, StepOutcome, retry_step, retry_until_done};
use crate::state::session::sealed::{MessageMarker, Reload};
use crate::state::store::CellStore;
use crate::timers::TimerManager;
use crate::timers::store::TriggerStore;
use futures::stream::{self, StreamExt, TryStreamExt};
use std::error::Error;
use std::future::Future;
use tokio::task::coop::cooperative;

/// The step that finishes a decided stage.
const FINISH: Step<'static> = Step {
    action: "finish a decided stage",
    key: None,
    collection: None,
    on_rejection: "Recovery stops and keeps the decision. The partition processes no events.",
};

/// The step that records a dedup id of a decided run.
const RECORD: Step<'static> = Step {
    action: "record a dedup id of a decided batch",
    key: None,
    collection: None,
    on_rejection: "Prosody retries every second.",
};

/// The step that retires a timer of a decided run.
const TIMER: Step<'static> = Step {
    action: "retire a timer of a decided batch",
    key: None,
    collection: None,
    on_rejection: "Prosody retries every second.",
};

/// The keyed state of one source partition, as recovery uses it.
pub(crate) struct Keyed<'a, C, D, T: TriggerStore> {
    /// The cell store of the partition.
    pub(crate) cell: &'a C,
    /// The collections of the consumer.
    pub(crate) registry: &'a CollectionDefRegistry,
    /// The segment of the partition.
    pub(crate) segment: SegmentId,
    /// The message dedup store.
    pub(crate) dedup: &'a D,
    /// The timers of the partition.
    pub(crate) timers: &'a TimerManager<T>,
}

impl<C, D, T> Keyed<'_, C, D, T>
where
    C: CellStore,
    D: DeduplicationStore,
    T: TriggerStore,
{
    /// Finishes the decided stage of each run of `runs`, concurrently across
    /// runs.
    ///
    /// Each try inspects the stage again, so a collection that finished in an
    /// earlier try is never written again.
    ///
    /// # Errors
    ///
    /// Returns [`RecoveryError::Stage`] when the durable state contradicts
    /// the decision or the store rejects a step, and
    /// [`RecoveryError::Revoked`] when the client loses the partition.
    pub(crate) fn finish<'r, E: Error + Send + 'static>(
        &'r self,
        runs: &'r [Run],
        alert: &'r RetryAlert,
        lost: impl Fn() -> bool + Copy + Send + Sync + 'r,
    ) -> impl Future<Output = Result<(), RecoveryError<E, C::Error>>> + Send + 'r {
        // The future names `Send` here, where its lifetimes have names. A
        // caller that proves `Send` for a larger future then needs no proof
        // over the closures of the stream.
        let budget = CollectionBudget::shared();
        stream::iter(runs)
            .map(move |run: &'r Run| {
                let budget = budget.clone();
                cooperative(async move {
                    let step = Step {
                        key: Some(&run.key),
                        ..FINISH
                    };
                    let finish = || async {
                        let stage = DecidedStage::inspect(
                            self.cell,
                            self.registry,
                            self.segment,
                            run,
                            budget.clone(),
                        )
                        .await?;
                        stage.finish(self.cell).await.map_err(ResumeError::Store)
                    };
                    match retry_step(alert, lost, step, finish).await {
                        StepOutcome::Done(()) => Ok(()),
                        StepOutcome::Skip(error) => Err(RecoveryError::Stage(error)),
                        StepOutcome::Abandon => Err(RecoveryError::Revoked),
                    }
                })
            })
            .buffer_unordered(STATE_FANOUT_CONCURRENCY)
            .try_collect()
    }

    /// Retires the sources of each run of `runs`, concurrently across runs.
    ///
    /// A run of messages records each dedup id in offset order, so an
    /// interruption leaves a prefix. A timer run retires the timer only while
    /// it keeps the tag that fired, and records the dedup id of its reload.
    /// Each step repeats until it succeeds, and a repeat is safe.
    ///
    /// # Errors
    ///
    /// Returns [`RecoveryError::Revoked`] when the client loses the partition.
    pub(super) fn retire<'r, E: Error + Send + 'static>(
        &'r self,
        runs: &'r [Run],
        alert: &'r RetryAlert,
        lost: impl Fn() -> bool + Copy + Send + Sync + 'r,
    ) -> impl Future<Output = Result<(), RecoveryError<E, C::Error>>> + Send + 'r {
        stream::iter(runs)
            .map(move |run: &'r Run| cooperative(self.retire_run(run, alert, lost)))
            .buffer_unordered(STATE_FANOUT_CONCURRENCY)
            .try_collect()
    }

    /// Retires the sources only after publication.
    async fn retire_run<E: Error + 'static>(
        &self,
        run: &Run,
        alert: &RetryAlert,
        lost: impl Fn() -> bool + Copy,
    ) -> Result<(), RecoveryError<E, C::Error>> {
        let record = |marker: MessageMarker| {
            let step = Step {
                key: Some(&run.key),
                ..RECORD
            };
            retry_until_done(alert, lost, step, move || {
                self.dedup.insert(marker.into_uuid())
            })
        };
        match &run.source {
            Source::Messages(markers) => {
                for &marker in markers {
                    if !record(marker).await {
                        return Err(RecoveryError::Revoked);
                    }
                }
                Ok(())
            }
            Source::Timer {
                fired,
                reload: Some(Reload::Timer(original)),
            } => {
                if lost() {
                    return Err(RecoveryError::Revoked);
                }
                super::deferred::kafka(self.timers, &run.key, *fired, *original)
                    .await
                    .then_some(())
                    .ok_or(RecoveryError::Deferred)
            }
            Source::Timer { fired, reload } => {
                let step = Step {
                    key: Some(&run.key),
                    ..TIMER
                };
                let retire = || self.timers.retire_committed(&run.key, *fired);
                if !retry_until_done(alert, lost, step, retire).await {
                    return Err(RecoveryError::Revoked);
                }
                if let Some(Reload::Message(marker)) = reload
                    && !record(*marker).await
                {
                    return Err(RecoveryError::Revoked);
                }
                Ok(())
            }
        }
    }
}
