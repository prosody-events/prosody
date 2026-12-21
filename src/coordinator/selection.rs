//! The transactional sends of a source partition that the consumer may or may
//! not select.
//!
//! The backend of each partition holds an `Option`. A selected input holds
//! `Some` coordinator, and every other input holds `None`. `None` behaves as
//! `()` does. Only `Some` prepares, so only `Some` receives a transaction or a
//! batch.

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

impl<T: Transactional> Transactional for Option<T> {
    type Committed = T::Committed;
    type Decided = T::Decided;
    type Error = T::Error;
    type Prepared = T::Prepared;

    fn selected(&self) -> bool {
        self.as_ref().is_some_and(T::selected)
    }

    fn prepare<'a>(
        &'a self,
        sends: Sends,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<T::Prepared, T::Error>> + Send + 'a, Sends> {
        match self {
            Some(inner) => inner.prepare(sends, cancel),
            None => Err(sends),
        }
    }

    async fn abort(&self, prepared: T::Prepared) {
        if let Some(inner) = self {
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
        match self {
            Some(inner) => inner.decide(prepared, session, stage, completes).await,
            None => Err(Some(stage)),
        }
    }

    async fn commit<'a>(
        &'a self,
        decided: T::Decided,
        promoted: &'a Persisted,
    ) -> Option<T::Committed> {
        match self {
            Some(inner) => inner.commit(decided, promoted).await,
            None => None,
        }
    }

    async fn retire(&self, committed: T::Committed) {
        if let Some(inner) = self {
            inner.retire(committed).await;
        }
    }
}

/// Only a selected partition has a pending batch to finish.
impl<T, C, D> Recover<C, D> for Option<T>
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
        match self {
            Some(inner) => inner.recover(cell, segment, dedup, timers).await,
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests;
