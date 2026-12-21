//! The transactional sends of a partition, before and after its recovery.

use super::{Keyed, Prove, Recovery, RecoveryError};
use crate::SegmentId;
use crate::batch::{CancelSignal, Sends};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::coordinator::{Weight, Completes, Coordinator, Decide, SessionStage, Settings, Transactional};
use crate::decision::SegmentKey;
use crate::decision::store::DecisionStore;
use crate::error::{ClassifyError, ErrorCategory};
use crate::producer::transaction::{Factory, Ownership, Transactions};
use crate::state::manager::Recover;
use crate::state::registry::CollectionDefRegistry;
use crate::state::session::sealed::{MarkerIdentity, Persisted, StateLifecycle};
use crate::state::store::CellStore;
use crate::timers::TimerManager;
use crate::timers::store::TriggerStore;
use std::error::Error;
use std::convert::Infallible;
use std::future::{Future, ready};
use std::sync::{Arc, OnceLock};
use thiserror::Error;

/// The coordinator of a partition.
type Inner<F, O, S> = Coordinator<F, O, S>;

/// The transactional sends of one source partition. Recovery finishes the
/// pending batch of an earlier owner, and only then creates the coordinator
/// over the writer of the idle row.
///
/// **Invariant:** the coordinator exists only after recovery succeeded. Until
/// then, each prepare fails, so no new decision can replace the pending one.
pub(crate) struct Recovering<F: Factory, O, P, S> {
    parts: Arc<Parts<F, O, P, S>>,
}

/// What recovery and the coordinator share.
struct Parts<F: Factory, O, P, S> {
    transactions: Arc<Transactions<F>>,
    owner: O,
    prover: P,
    store: S,
    segment: SegmentKey,
    settings: Settings,
    registry: Arc<CollectionDefRegistry>,
    coordinator: OnceLock<Inner<F, O, S>>,
}

impl<F: Factory, O, P, S> Clone for Recovering<F, O, P, S> {
    fn clone(&self) -> Self {
        Self {
            parts: self.parts.clone(),
        }
    }
}

impl<F, O, P, S> Recovering<F, O, P, S>
where
    F: Factory,
    O: Ownership + Clone + 'static,
    S: DecisionStore + Clone,
{
    /// The sends of the partition of `segment`, whose row lives in `store`.
    pub(crate) fn new(
        transactions: Arc<Transactions<F>>,
        owner: O,
        prover: P,
        store: S,
        segment: SegmentKey,
        settings: Settings,
        registry: Arc<CollectionDefRegistry>,
    ) -> Self {
        Self {
            parts: Arc::new(Parts {
                transactions,
                owner,
                prover,
                store,
                segment,
                settings,
                registry,
                coordinator: OnceLock::new(),
            }),
        }
    }

    /// The coordinator, after recovery succeeded.
    fn coordinator(&self) -> Option<&Inner<F, O, S>> {
        self.parts.coordinator.get()
    }
}

impl<F, O, P, S, C, D> Recover<C, D> for Recovering<F, O, P, S>
where
    F: Factory,
    O: Ownership + Clone + 'static,
    P: Prove + 'static,
    S: DecisionStore + Clone,
    C: CellStore,
    D: DeduplicationStore,
{
    type Error = RecoveryError<S::Error, C::Error>;

    async fn recover<T: TriggerStore>(
        &self,
        cell: &C,
        segment: SegmentId,
        dedup: &D,
        timers: &TimerManager<T>,
    ) -> Result<(), Self::Error> {
        let parts = &*self.parts;
        if parts.coordinator.get().is_some() {
            return Ok(());
        }
        let recovery = Recovery {
            transactions: &parts.transactions,
            owner: parts.owner.clone(),
            prover: &parts.prover,
            settings: &parts.settings,
            keyed: Keyed {
                cell,
                registry: &parts.registry,
                segment,
                dedup,
                timers,
            },
        };
        let writer = recovery.recover(parts.store.clone(), parts.segment).await?;
        let coordinator = Coordinator::new(
            parts.transactions.clone(),
            parts.owner.clone(),
            writer,
            parts.segment,
            parts.settings.clone(),
        );
        // The partition recovers once for each assignment, and the check
        // above found the cell empty, so the set succeeds.
        drop(parts.coordinator.set(coordinator));
        Ok(())
    }
}

/// A coordinator starts over the writer of an idle row, so it has no batch
/// to recover.
impl<F, O, S, C, D> Recover<C, D> for Coordinator<F, O, S>
where
    F: Factory,
    O: Send + Sync,
    S: DecisionStore,
    C: CellStore,
    D: DeduplicationStore,
{
    type Error = Infallible;

    fn recover<'a, T: TriggerStore>(
        &'a self,
        _cell: &'a C,
        _segment: SegmentId,
        _dedup: &'a D,
        _timers: &'a TimerManager<T>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a {
        ready(Ok(()))
    }
}

/// Each method that takes a transaction or a batch delegates to the
/// coordinator. Only the coordinator creates them, so it exists.
impl<F, O, P, S> Transactional for Recovering<F, O, P, S>
where
    F: Factory,
    O: Ownership + Clone + 'static,
    P: Send + Sync + 'static,
    S: DecisionStore + Clone,
{
    type Committed = <Inner<F, O, S> as Transactional>::Committed;
    type Decided = <Inner<F, O, S> as Transactional>::Decided;
    type Error = Unrecovered<<Inner<F, O, S> as Transactional>::Error>;
    type Prepared = <Inner<F, O, S> as Transactional>::Prepared;

    fn call_limit(&self) -> Option<Weight> {
        self.coordinator()?.call_limit()
    }

    fn prepare<'a>(
        &'a self,
        sends: Sends,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<Self::Prepared, Self::Error>> + Send + 'a, Sends> {
        Ok(async move {
            let coordinator = self.coordinator().ok_or(Unrecovered::Pending)?;
            match coordinator.prepare(sends, cancel) {
                Ok(prepared) => prepared.await.map_err(Unrecovered::Coordinator),
                Err(_) => Err(Unrecovered::Pending),
            }
        })
    }

    async fn abort(&self, prepared: Self::Prepared) {
        if let Some(coordinator) = self.coordinator() {
            coordinator.abort(prepared).await;
        }
    }

    async fn decide<'a, L>(
        &'a self,
        prepared: Self::Prepared,
        session: &'a L,
        stage: SessionStage<L>,
        completes: Completes<'a>,
    ) -> Decide<Self::Decided, L>
    where
        L: StateLifecycle + MarkerIdentity,
    {
        match self.coordinator() {
            Some(coordinator) => {
                coordinator
                    .decide(prepared, session, stage, completes)
                    .await
            }
            None => Err(Some(stage)),
        }
    }

    async fn commit<'a>(
        &'a self,
        decided: Self::Decided,
        promoted: &'a Persisted,
    ) -> Option<Self::Committed> {
        self.coordinator()?.commit(decided, promoted).await
    }

    async fn retire(&self, committed: Self::Committed) {
        if let Some(coordinator) = self.coordinator() {
            coordinator.retire(committed).await;
        }
    }
}

/// The failure of a prepare of a partition.
#[derive(Debug, Error)]
pub(crate) enum Unrecovered<E: Error + 'static> {
    /// The partition did not finish the pending batch of an earlier owner.
    #[error("the partition did not finish the pending batch of an earlier owner")]
    Pending,
    /// The coordinator failed.
    #[error(transparent)]
    Coordinator(E),
}

impl<E: ClassifyError + Error + 'static> ClassifyError for Unrecovered<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Pending => ErrorCategory::Terminal,
            Self::Coordinator(error) => error.classify_error(),
        }
    }
}
