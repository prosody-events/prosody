//! The transactional sends of a source partition, by its selection.

use super::{Completes, Decide, SessionStage, Transactional};
use crate::SegmentId;
use crate::batch::{CancelSignal, Sends};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::decision::SegmentKey;
use crate::decision::store::{DecisionStore, DecisionWriter, Unresolved};
use crate::error::RetryAlert;
use crate::producer::transaction::Ownership;
use crate::state::manager::Recover;
use crate::state::retry::{Step, StepOutcome, retry_step};
use crate::state::session::sealed::{MarkerIdentity, Persisted, StateLifecycle};
use crate::state::store::CellStore;
use crate::timers::TimerManager;
use crate::timers::store::{SegmentVersion, TriggerStore};
use std::error::Error;
use std::future::Future;
use thiserror::Error;

/// The step that raises the segment version of a partition that starts to
/// send transactionally.
const RAISE: Step<'static> = Step {
    action: "raise the timer segment of a transactional partition to version 6",
    key: None,
    collection: None,
    on_rejection: "The partition processes no events. Check its row in the timer_segments table.",
};

/// The transactional state of one source partition.
///
/// Only [`Self::Selected`] prepares, so only it receives a transaction or a
/// batch. A segment at [`SegmentVersion::V6`] has a `pending_sends` row, so
/// both [`Self::Selected`] and [`Self::Draining`] recover its pending batch.
/// [`Self::Draining`] then sends nothing transactionally.
#[derive(Clone)]
pub(crate) enum Selection<T, U> {
    /// The client sends nothing transactionally.
    Off,
    /// The input is not selected. A V6 segment finishes its pending batch.
    Draining(T),
    /// The input is selected. `U` starts a segment below V6.
    Selected(T, U),
}

/// Starts the transactional sends of a segment below V6. It writes the idle
/// `pending_sends` row of the segment, and then raises the segment to V6.
///
/// **Invariant:** only a segment below V6 writes its row here, so a start
/// never overwrites a decision. A segment never returns below V6, because
/// acquisition never lowers a version.
#[derive(Clone)]
pub(crate) struct Start<S, D, O> {
    /// The trigger store of the partition, which holds its segment version.
    pub(crate) triggers: S,
    /// The store of the `pending_sends` rows.
    pub(crate) decisions: D,
    /// The key of the row of the partition.
    pub(crate) segment: SegmentKey,
    /// The ownership of the partition. A start stops when the client loses
    /// it.
    pub(crate) owner: O,
}

impl<T, U> Selection<T, U> {
    /// The coordinator of a partition whose segment, at `version`, has a
    /// `pending_sends` row.
    fn pending(&self, version: SegmentVersion) -> Option<&T> {
        match self {
            Self::Draining(inner) | Self::Selected(inner, _) if version >= SegmentVersion::V6 => {
                Some(inner)
            }
            Self::Off | Self::Draining(_) | Self::Selected(..) => None,
        }
    }

    /// The coordinator of a partition that can hold a batch.
    fn active(&self) -> Option<&T> {
        match self {
            Self::Off => None,
            Self::Draining(inner) | Self::Selected(inner, _) => Some(inner),
        }
    }
}

impl<S, D, O> Start<S, D, O>
where
    S: TriggerStore,
    D: DecisionStore + Clone,
    O: Ownership,
{
    /// Writes the idle row, and then raises the segment to V6. Each write
    /// retries until it succeeds or the client loses the partition.
    async fn run(&self) -> Result<(), StartError<S::Error>> {
        let alert = RetryAlert::default();
        let lost = || !self.owner.owned();
        DecisionWriter::initialize(self.decisions.clone(), self.segment, &alert, lost).await?;
        let raise = || self.triggers.update_segment_version(SegmentVersion::V6);
        match retry_step(&alert, lost, RAISE, raise).await {
            StepOutcome::Done(()) => Ok(()),
            StepOutcome::Skip(error) => Err(StartError::Raise(error)),
            StepOutcome::Abandon => Err(StartError::Revoked),
        }
    }
}

impl<T, U> Transactional for Selection<T, U>
where
    T: Transactional,
    U: Clone + Send + Sync + 'static,
{
    type Committed = T::Committed;
    type Decided = T::Decided;
    type Error = T::Error;
    type Prepared = T::Prepared;

    fn selected(&self) -> bool {
        matches!(self, Self::Selected(inner, _) if inner.selected())
    }

    fn prepare<'a>(
        &'a self,
        sends: Sends,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<T::Prepared, T::Error>> + Send + 'a, Sends> {
        match self {
            Self::Selected(inner, _) => inner.prepare(sends, cancel),
            Self::Off | Self::Draining(_) => Err(sends),
        }
    }

    async fn abort(&self, prepared: T::Prepared) {
        if let Some(inner) = self.active() {
            inner.abort(prepared).await;
        }
    }

    async fn decide<'a, L>(
        &'a self,
        prepared: T::Prepared,
        session: &'a L,
        stage: SessionStage<L>,
        completes: Completes<'a>,
    ) -> Decide<T::Decided, L>
    where
        L: StateLifecycle + MarkerIdentity,
    {
        match self.active() {
            Some(inner) => inner.decide(prepared, session, stage, completes).await,
            None => Err(Some(stage)),
        }
    }

    async fn commit<'a>(
        &'a self,
        decided: T::Decided,
        promoted: &'a Persisted,
    ) -> Option<T::Committed> {
        match self.active() {
            Some(inner) => inner.commit(decided, promoted).await,
            None => None,
        }
    }

    async fn retire(&self, committed: T::Committed) {
        if let Some(inner) = self.active() {
            inner.retire(committed).await;
        }
    }
}

/// A selected segment below V6 starts first. Only a segment at V6 has a
/// batch to finish.
impl<T, S, D, O, C, Q> Recover<C, Q> for Selection<T, Start<S, D, O>>
where
    T: Recover<C, Q>,
    S: TriggerStore,
    D: DecisionStore + Clone,
    O: Ownership + Send + Sync,
    C: CellStore,
    Q: DeduplicationStore,
{
    type Error = SelectionError<T::Error, S::Error>;

    async fn recover<'a, R: TriggerStore>(
        &'a self,
        cell: &'a C,
        segment: SegmentId,
        dedup: &'a Q,
        timers: &'a TimerManager<R>,
    ) -> Result<(), Self::Error> {
        let mut version = timers.version();
        if let Self::Selected(_, start) = self
            && version < SegmentVersion::V6
        {
            start.run().await.map_err(SelectionError::Start)?;
            version = SegmentVersion::V6;
        }
        match self.pending(version) {
            Some(inner) => {
                (inner.recover(cell, segment, dedup, timers).await).map_err(SelectionError::Recover)
            }
            None => Ok(()),
        }
    }
}

/// A failed start of the transactional sends of a segment.
#[derive(Debug, Error)]
pub(crate) enum StartError<E: Error + 'static> {
    /// Shutdown stopped the write of the idle row.
    #[error(transparent)]
    Initialize(#[from] Unresolved),
    /// The trigger store rejected the new segment version.
    #[error("Prosody cannot raise the timer segment to version 6: {0:#}")]
    Raise(E),
    /// The client lost the partition.
    #[error("the client lost the partition before its segment reached version 6")]
    Revoked,
}

/// A failed recovery of a partition.
#[derive(Debug, Error)]
pub(crate) enum SelectionError<R: Error + 'static, E: Error + 'static> {
    /// The segment cannot start to send transactionally.
    #[error(transparent)]
    Start(StartError<E>),
    /// The pending batch cannot finish.
    #[error(transparent)]
    Recover(R),
}

#[cfg(test)]
mod tests;
