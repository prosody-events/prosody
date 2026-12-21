//! The transactional sends of a partition, before and after its recovery.

use super::{Keyed, Prove, Recovery, RecoveryError};
use crate::SegmentId;
use crate::batch::{CancelSignal, Sends, Weight};
use crate::consumer::middleware::Recorded;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::coordinator::{
    Completes, Coordinator, Plan, Publishable, SessionStage, Settings, Transactional, Undecided,
};
use crate::decision::SegmentKey;
use crate::decision::store::DecisionStore;
use crate::error::{ClassifyError, ErrorCategory};
use crate::producer::transaction::{Factory, Ownership, Transactions};
use crate::state::manager::Recover;
use crate::state::registry::CollectionDefRegistry;
use crate::state::session::sealed::{MarkerIdentity, StateLifecycle};
use crate::state::store::CellStore;
use crate::timers::TimerManager;
use crate::timers::store::{SegmentVersion, TriggerStore};
use std::convert::Infallible;
use std::error::Error;
use std::future::{Future, ready};
use std::sync::{Arc, OnceLock};
use thiserror::Error;

/// The coordinator of a partition.
type Inner<F, O, S> = Coordinator<F, O, S>;

/// The transactional producers of a client, and whether the handlers of
/// one source partition send through them.
pub(crate) enum Sending<F: Factory> {
    /// The client has no producer. Recovery finishes only an idle row, and
    /// stops on a decided batch.
    NoProducer,
    /// The handlers send through the ordinary producer. Recovery finishes a
    /// decided batch of an earlier owner, and the partition then makes no
    /// transaction.
    Unselected(Arc<Transactions<F>>),
    /// The handlers send transactionally.
    Selected(Arc<Transactions<F>>),
}

/// The transactional sends of one source partition. Recovery finishes the
/// pending batch of an earlier owner, and only then creates the coordinator
/// of a selected partition over the writer of the idle row.
///
/// **Invariant:** the coordinator exists only after recovery succeeded. Until
/// then, each prepare fails, so no new decision can replace the pending one.
/// A later recovery runs only when a batch lost the writer, and it refills
/// the writer before the next decide.
pub(crate) struct Recovering<F: Factory, O, P, S> {
    parts: Arc<Parts<F, O, P, S>>,
}

/// What recovery and the coordinator share.
struct Parts<F: Factory, O, P, S> {
    sending: Sending<F>,
    owner: O,
    prover: P,
    store: S,
    segment: SegmentKey,
    settings: Settings,
    registry: Arc<CollectionDefRegistry>,
    /// Set by the first recovery that succeeds: the coordinator of a
    /// selected partition, and `None` for any other partition.
    recovered: OnceLock<Option<Inner<F, O, S>>>,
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
        sending: Sending<F>,
        owner: O,
        prover: P,
        store: S,
        segment: SegmentKey,
        settings: Settings,
        registry: Arc<CollectionDefRegistry>,
    ) -> Self {
        Self {
            parts: Arc::new(Parts {
                sending,
                owner,
                prover,
                store,
                segment,
                settings,
                registry,
                recovered: OnceLock::new(),
            }),
        }
    }

    /// The coordinator of a selected partition, after recovery succeeded.
    fn coordinator(&self) -> Option<&Inner<F, O, S>> {
        self.parts.recovered.get()?.as_ref()
    }
}

/// The first call recovers the partition. A later call costs one load for a
/// partition that is not selected, and one atomic load for a selected one
/// whose writer is in its slot. Only a batch that lost the writer makes it
/// recover again.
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
        let transactions = match &parts.sending {
            Sending::NoProducer => None,
            Sending::Unselected(transactions) | Sending::Selected(transactions) => {
                Some(&**transactions)
            }
        };
        let recovery = Recovery {
            transactions,
            owner: parts.owner.clone(),
            prover: &parts.prover,
            settings: &parts.settings,
            version: match parts.recovered.get() {
                None => timers.version(),
                Some(_) => SegmentVersion::V6,
            },
            keyed: Keyed {
                cell,
                registry: &parts.registry,
                segment,
                dedup,
                timers,
            },
        };
        let recover = || recovery.recover(parts.store.clone(), parts.segment);

        match parts.recovered.get() {
            Some(Some(coordinator)) => return coordinator.refill(recover).await,
            Some(None) => return Ok(()),
            None => {}
        }
        let writer = recover().await?;
        let coordinator = match &parts.sending {
            Sending::Selected(transactions) => Some(Coordinator::new(
                transactions.clone(),
                parts.owner.clone(),
                writer,
                parts.segment,
                parts.settings.clone(),
            )),
            Sending::NoProducer | Sending::Unselected(_) => None,
        };
        // Only the first recovery of an assignment comes here, before any
        // dispatch, and a failed one stops the partition. So the set
        // succeeds.
        drop(parts.recovered.set(coordinator));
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

    fn prepare<'a, L: StateLifecycle>(
        &'a self,
        sends: Sends,
        session: &'a L,
        plan: Plan,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<Self::Prepared, Self::Error>> + Send + 'a, Sends> {
        if !matches!(self.parts.sending, Sending::Selected(_)) {
            return Err(sends);
        }
        Ok(async move {
            let coordinator = self.coordinator().ok_or(Unrecovered::Pending)?;
            match coordinator.prepare(sends, session, plan, cancel) {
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
        stage: &'a SessionStage<L>,
        completes: Completes<'a>,
    ) -> Result<Self::Decided, Undecided>
    where
        L: StateLifecycle + MarkerIdentity,
    {
        match self.coordinator() {
            Some(coordinator) => {
                coordinator
                    .decide(prepared, session, stage, completes)
                    .await
            }
            None => Err(Undecided::Aborted),
        }
    }

    async fn commit(&self, publishable: Publishable<Self::Decided>) -> Option<Self::Committed> {
        self.coordinator()?.commit(publishable).await
    }

    async fn retire<'a>(&'a self, committed: Self::Committed, recorded: &'a Recorded) {
        if let Some(coordinator) = self.coordinator() {
            coordinator.retire(committed, recorded).await;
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
