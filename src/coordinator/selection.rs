//! The transactional sends of a source partition, by its selection.

use super::{Completes, Decide, SessionStage, Transactional};
use crate::SegmentId;
use crate::batch::{CancelSignal, Sends};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::state::manager::Recover;
use crate::state::session::sealed::{MarkerIdentity, Persisted, StateLifecycle};
use crate::state::store::CellStore;
use crate::timers::TimerManager;
use crate::timers::store::TriggerStore;
use std::future::Future;

/// The transactional state of one source partition.
///
/// Only [`Self::Selected`] prepares, so only it receives a transaction or a
/// batch. [`Self::Draining`] finishes the pending batch of an input that left
/// the selection, and then sends nothing transactionally.
#[derive(Clone)]
pub(crate) enum Selection<T> {
    /// The input is not selected, and its segment has no `pending_sends` row.
    Off,
    /// The input left the selection, but its segment has a `pending_sends`
    /// row. Recovery finishes its pending batch.
    Draining(T),
    /// The input is selected.
    Selected(T),
}

impl<T> Selection<T> {
    /// The coordinator of a partition with a `pending_sends` row.
    fn active(&self) -> Option<&T> {
        match self {
            Self::Off => None,
            Self::Draining(inner) | Self::Selected(inner) => Some(inner),
        }
    }
}

impl<T: Transactional> Transactional for Selection<T> {
    type Committed = T::Committed;
    type Decided = T::Decided;
    type Error = T::Error;
    type Prepared = T::Prepared;

    fn selected(&self) -> bool {
        matches!(self, Self::Selected(inner) if inner.selected())
    }

    fn prepare<'a>(
        &'a self,
        sends: Sends,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<T::Prepared, T::Error>> + Send + 'a, Sends> {
        match self {
            Self::Selected(inner) => inner.prepare(sends, cancel),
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

/// Only a partition with a `pending_sends` row can have a batch to finish.
impl<T, C, D> Recover<C, D> for Selection<T>
where
    T: Recover<C, D>,
    C: CellStore,
    D: DeduplicationStore,
{
    type Error = T::Error;

    async fn recover<'a, S: TriggerStore>(
        &'a self,
        cell: &'a C,
        segment: SegmentId,
        dedup: &'a D,
        timers: &'a TimerManager<S>,
    ) -> Result<(), T::Error> {
        match self.active() {
            Some(inner) => inner.recover(cell, segment, dedup, timers).await,
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests;
