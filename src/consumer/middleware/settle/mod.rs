//! The event settlement boundary.
//!
//! The leaf stages keyed state at the end of each successful attempt, inside
//! retry, concurrently with the first phase of the attempt's batch objects.
//! The boundary closes the state after the middleware stack returns. Then it
//! takes that stage result.
//!
//! A successful final result promotes the stage, records the dedup ids, and
//! commits the sources. Every other non-terminal result restores the stage
//! before the sources commit. A terminal result abandons the sources and
//! leaves the stage to admission. The blanket `EventHandler` implementation,
//! `RetryHandler`, and the dispatch of a run use this same boundary.
//!
//! One `settle` resolves a single event or a run that ended, through the
//! shapes in [`sources`]. It records the dedup ids that the stage names. A
//! rejected stage records no dedup id. The sources commit only after state
//! resolution.
//!
//! A whole checkpoint in a run also records the dedup ids of the messages
//! that it completed, through [`checkpoint`].

use tracing::{error, instrument};

use super::FallibleHandler;
use crate::consumer::Uncommitted;
use crate::consumer::event_context::EventContext;
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::state::access::StateAccessError;
use crate::state::descriptor::Registered;
use crate::state::marker::LaterIds;
use crate::state::retry::{Step, retry_step, retry_until_done};
use crate::state::session::sealed::{
    MarkerIdentity, MessageMarker, Persisted, StateLifecycle, restore,
};
use crate::state::session::{LifecycleAccess, OpPermit, StageResult, StageStatus, run_to_end};

mod publish;
mod sources;

use crate::coordinator::Transactional;
use crate::coordinator::Unpublished;
use futures::future::join;
use publish::publish;
pub(crate) use sources::{Many, One, RecordedAll};
use sources::{Recorded, Sources, record, record_all, settle_lifecycle};

/// The dedup record of a final success. It repeats every failure, so its
/// rejection text says so.
const RECORD_REQUIRED: Step<'static> = Step {
    action: "record the message ID for deduplication",
    key: None,
    collection: None,
    on_rejection: "The store rejected the record. The event cannot finish until the store accepts \
                   it, so Prosody retries every second. Find why the store rejects this write.",
};

/// The dedup record of a permanent failure. A rejection skips it.
const RECORD_BEST_EFFORT: Step<'static> = Step {
    action: "record the message ID for deduplication",
    key: None,
    collection: None,
    on_rejection: "The store rejected the record, so a redelivery of this message can reach the \
                   handler again.",
};

/// How the settlement boundary treats the stack's final result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Settlement {
    /// The event's final result. Success promotes the stage, records dedup,
    /// and commits the source. A permanent failure records dedup and commits
    /// the source without state changes.
    Final,

    /// Another operation owns the outcome. Settle restores the stage, commits
    /// the source, and discards the dirty overlay. This dispatch records no
    /// dedup id.
    Bypassed,
}

/// How one settle ended.
pub(crate) enum Settled {
    /// Every source committed.
    Committed,
    /// Every source aborted.
    Abandoned,
}

/// Classifies the final result of the stack for the settlement boundary. Only
/// this crate uses it.
///
/// The trait has no default method, so a new middleware must classify its own
/// results. A middleware that swallows an error and reports `Final` records
/// the message marker, and the dedup filter then drops the retry. No blanket
/// impl covers all [`FallibleHandler`]s. Only
/// [`LeafHandler`](super::providers::LeafHandler) returns `Final` without a
/// check. Each framework wrapper has one explicit impl.
pub(crate) trait SettlementHandler: FallibleHandler {
    /// Classifies the final result of the stack, `Ok` and `Err`, for [`settle`].
    fn settlement(result: Result<&Self::Output, &Self::Error>) -> Settlement;
}

/// Restricts message dedup writes to the settlement boundary and to the
/// record after a run checkpoint. Only this module can construct the
/// capability. The sealed lifecycle carries it in its write signature.
pub struct MarkerWrite(());

/// The privilege to start the next attempt of a session, and to give a
/// context the middleware scope of the current attempt. `reset`,
/// `in_middleware`, and `redispatch` require it. Only this module can
/// construct it, in `next_attempt` and `fire_apply_hooks`. A leaked clone of
/// an earlier scope cannot give itself the current scope.
///
/// It is `pub` because the public [`EventContext::redispatch`] names it.
pub struct DispatchProof(());

impl DispatchProof {
    /// Makes a proof for tests that call `reset`, `in_middleware`, or `redispatch`.
    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self(())
    }
}

/// The step between two attempts. Consumes the context of attempt N and runs
/// the session reset. Returns the context of attempt N + 1, with the
/// middleware scope of that attempt. It keeps the cancel flag, because the
/// outer layers that cancel own it. An invalidated context has no session, so
/// it only redispatches.
pub(crate) async fn next_attempt<C: EventContext>(context: C) -> C {
    if let Ok(session) = settle_lifecycle(&context) {
        session.reset(DispatchProof(())).await;
    }
    context.redispatch(DispatchProof(()))
}

/// Whether recovery owns the event of `context`. See
/// [`StateLifecycle::give_to_recovery`].
pub(crate) fn recovery_owns<C: EventContext>(context: &C) -> bool {
    settle_lifecycle(context).is_ok_and(|lifecycle| lifecycle.recovery_owns())
}

/// The step between two calls of a run. See [`StateLifecycle::next_call`].
pub(crate) async fn next_call<C: EventContext>(context: &C) {
    if let Ok(session) = settle_lifecycle(context) {
        session.next_call().await;
    }
}

/// Checkpoints the whole attempt of `context`. Then records the dedup ids of
/// the earlier messages that the checkpoint completed. The records follow the
/// order of the [`Persisted`] proof. It skips the ids that an earlier checkpoint of
/// the run recorded.
///
/// # Errors
///
/// The error of the checkpoint, or `Terminated` when the event ends or
/// shutdown stops a record.
#[instrument(name = "context.commit", skip_all, err(level = "warn"))]
pub(crate) async fn checkpoint<C: EventContext>(context: &C) -> Result<(), StateAccessError> {
    let session = context.state(Registered::new(LifecycleAccess))?;
    let (steps, context) = (session.clone(), context.clone());
    run_to_end(&session, async move {
        // The checkpoint holds the session gate until it drops.
        let mut checkpoint = steps.checkpoint().await?;
        if let Some((persisted, returned)) = checkpoint.completed.take() {
            // Each durability sequence has its own alert, as each settle does.
            let alert = RetryAlert::default();
            let shutdown = || context.is_shutdown();
            let recorded = match returned.unrecorded() {
                Some((markers, count)) => {
                    Some(record_all(&steps, markers, count, &persisted, &alert, shutdown).await)
                }
                None => None,
            };
            if let Some(recorded) = recorded {
                let recorded = recorded.ok_or(StateAccessError::Terminated)?;
                steps.attempt_view().run_view().recorded(returned, recorded);
            }
        }
        // The decision clears only after the records of the calls that it
        // completes. A stopped record keeps it for recovery.
        if let Some(batch) = checkpoint.batch.take() {
            steps.transactional().retire(batch).await;
        }
        Ok(())
    })
    .await
}

/// Ends one successful attempt. It stages keyed state for the settle boundary
/// and returns the stage status. `run` lists the dedup ids of a run's later
/// messages, and a single event passes an empty list. Only the leaf calls it.
/// An invalidated context has no state, so it returns `Ready`.
pub(crate) async fn end_attempt<C: EventContext>(context: &C, run: LaterIds) -> StageStatus {
    match settle_lifecycle(context) {
        Ok(lifecycle) => lifecycle.stage_attempt(run).await,
        Err(_) => StageStatus::Ready,
    }
}

/// Settles the final result of each source, and calls one apply hook for
/// each result. The result of a discarded call of a run gets `after_abort`
/// after the commit hooks.
///
/// A final success promotes the attempt's stage, records the session's dedup
/// id and the later ids that the stage names, and commits the sources. A
/// rejected stage restores, and the sources commit with no record. Only a
/// single call with no transaction can reach settle with a rejected stage.
/// The end of any other attempt fails on it.
///
/// Every other result restores the stage first. A permanent failure then
/// records dedup best-effort. A bypassed or transient result commits the
/// source without dedup. A terminal result abandons the sources before
/// classification.
///
/// A final success without a complete stage breaks an invariant. The leaf
/// stages every successful attempt, and it fails an attempt whose stage
/// shutdown stopped. Settle logs the defect and abandons the sources.
pub(crate) async fn settle<T, C, S>(handler: &T, context: C, sources: S) -> Settled
where
    T: SettlementHandler,
    C: EventContext<Payload = T::Payload>,
    S: Sources<T::Output, T::Error>,
{
    // The inner work is done. Clear a stale cancel flag, so that the cancel
    // checks of the durability steps do not stop them. The timeout layer does
    // the same after its inner call returns.
    context.uncancel();

    let result = sources.result();
    let settlement = T::settlement(result);
    let category = result.err().map(ClassifyError::classify_error);
    // A terminal error abandons the sources, and the events run again after
    // redelivery. This check comes before the settlement, so a terminal error
    // abandons also when a wrapper classifies it `Bypassed`.
    // An event that recovery owns abandons too, so no handler call runs for
    // it again.
    if category == Some(ErrorCategory::Terminal) || recovery_owns(&context) {
        abandon(handler, context, sources.abort()).await;
        return Settled::Abandoned;
    }

    // Every live context carries a lifecycle, so only an invalidated context
    // has none. It has no state to settle.
    let lifecycle = match settle_lifecycle(&context) {
        Ok(lifecycle) => lifecycle,
        Err(recorded) => {
            let (results, discarded) = sources.commit(recorded).await;
            fire_apply_hooks(handler, &context, results, discarded).await;
            return Settled::Committed;
        }
    };

    // Hold the session-gate permit after the close until the sources commit,
    // so a queued read sees the settled state.
    let permit = lifecycle.close_state().await;
    let alert = RetryAlert::default();
    let shutdown = || context.is_shutdown();
    let stage = lifecycle.take_stage(&permit);
    let prepared = lifecycle.take_prepared(&permit);
    // The proof that the sources can commit, with the batch of a published
    // transaction. Only a publish gives a batch, and always with its proof.
    let proof = match (settlement, category, stage, prepared) {
        (
            Settlement::Final,
            None,
            Some(stage @ (StageResult::Staged(_) | StageResult::Clean(_))),
            Some(prepared),
        ) => match publish(&lifecycle, prepared, stage, &alert, shutdown).await {
            Ok((recorded, committed)) => Some((recorded, Some(committed))),
            // The event runs again after redelivery: admission or recovery
            // first resolves what it left.
            Err(Unpublished::Restored) => None,
            Err(Unpublished::Stopped) => {
                lifecycle.give_to_recovery();
                None
            }
        },
        // Any other result aborts an open transaction beside the restore.
        (settlement, category, stage, prepared) => {
            let resolved = resolve(&lifecycle, settlement, category, stage, &alert, shutdown);
            let abort = lifecycle.transactional().abort_open(prepared);
            let ((), recorded) = join(abort, resolved).await;
            recorded.map(|recorded| (recorded, None))
        }
    };

    let Some((recorded, committed)) = proof else {
        // Admission completes any residue after source redelivery.
        abandon_closed(handler, context, sources.abort(), &lifecycle, permit).await;
        return Settled::Abandoned;
    };
    // A published batch retires before its sources commit. The permit and
    // the uncommitted sources stay held until the retire ends.
    if let Some(committed) = committed {
        lifecycle.transactional().retire(committed).await;
    }
    let (results, discarded) = sources.commit(recorded).await;
    lifecycle.discard_dirty(&permit);
    drop(permit);
    fire_apply_hooks(handler, &context, results, discarded).await;
    Settled::Committed
}

/// Resolves the stage result `stage` of a final result with no open
/// transaction. Returns the proof that the sources can commit, or `None` when
/// they must abandon.
async fn resolve<L>(
    lifecycle: &L,
    settlement: Settlement,
    category: Option<ErrorCategory>,
    stage: Option<StageResult<L::Cell, L::Checks>>,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Copy + Send + Sync,
) -> Option<Recorded>
where
    L: StateLifecycle + MarkerIdentity,
{
    match (settlement, category, stage) {
        // The first successful promote is the commit point.
        (Settlement::Final, None, Some(StageResult::Staged(staged))) => {
            match staged.promote(alert, shutdown).await {
                Some(proof) => record(lifecycle, &proof, alert, shutdown).await,
                None => None,
            }
        }
        (Settlement::Final, None, Some(StageResult::Clean(proof))) => {
            record(lifecycle, &Persisted::Clean(proof), alert, shutdown).await
        }
        (Settlement::Final, None, Some(StageResult::Abandoned) | None) => {
            error!(
                "Prosody found no complete stage for a successful attempt. This is a defect. \
                 Prosody abandons the attempt, so its events run again. Report this defect to the \
                 Prosody maintainers."
            );
            None
        }
        // A failure or a bypassed result: restore first. A permanent failure
        // then records best-effort: a rejection or shutdown leaves the failed
        // message to run again. Only a single event fails, so the session's
        // id is its only id.
        (Settlement::Final, Some(ErrorCategory::Permanent), stage) => {
            let restored = restore(stage, alert, shutdown).await;
            if restored.is_some()
                && let Some(marker) = lifecycle.message_marker()
            {
                let write = || lifecycle.record_marker(marker, MarkerWrite(()));
                let _ = retry_step(alert, shutdown, RECORD_BEST_EFFORT, write).await;
            }
            restored.map(Recorded::from)
        }
        // A rejected stage, or a bypassed or transient result: restore, and
        // record nothing.
        (_, _, stage) => restore(stage, alert, shutdown).await.map(Recorded::from),
    }
}

/// Restores the stage of a run that split or runs again, and discards its
/// overlay, so its messages can process again. The batch objects of the run
/// already aborted. Returns the guards of the messages. A restore that
/// shutdown stopped abandons the run and returns `None`.
pub(crate) async fn split<T, C, G>(
    handler: &T,
    context: C,
    guards: G,
    results: Vec<Result<T::Output, T::Error>>,
) -> Option<G>
where
    T: SettlementHandler,
    C: EventContext<Payload = T::Payload>,
    G: IntoIterator<Item: Uncommitted + Send>,
{
    if let Ok(lifecycle) = settle_lifecycle(&context) {
        let permit = lifecycle.close_state().await;
        if lifecycle.recovery_owns() {
            let aborted = abort(guards, results);
            abandon_closed(handler, context, aborted, &lifecycle, permit).await;
            return None;
        }
        let (prepared, stage) = (
            lifecycle.take_prepared(&permit),
            lifecycle.take_stage(&permit),
        );
        let alert = RetryAlert::default();
        let restored = restore(stage, &alert, || context.is_shutdown());
        let aborted = lifecycle.transactional().abort_open(prepared);
        let ((), restored) = join(aborted, restored).await;
        if restored.is_none() {
            let aborted = abort(guards, results);
            abandon_closed(handler, context, aborted, &lifecycle, permit).await;
            return None;
        }
        lifecycle.discard_dirty(&permit);
    }
    fire_apply_hooks(handler, &context, None, results).await;
    Some(guards)
}

/// Abandons the sources that `aborted` aborts, and calls `after_abort` for
/// each result that it returns. A run has a source for each message and a
/// result for each call.
///
/// The session-gate permit of the close protects the discard of the dirty
/// overlay. Admission resolves durable residue before the next dispatch.
/// Hook reads see the committed values, including the values of any
/// successful checkpoint.
pub(crate) async fn abandon<T, C, R>(handler: &T, context: C, aborted: impl Future<Output = R>)
where
    T: FallibleHandler,
    C: EventContext<Payload = T::Payload>,
    R: IntoIterator<Item = Result<T::Output, T::Error>, IntoIter: DoubleEndedIterator>,
{
    // Close the state here too. Retry calls `abandon` directly, so the close
    // must not depend on `settle`.
    if let Ok(lifecycle) = settle_lifecycle(&context) {
        let permit = lifecycle.close_state().await;
        abandon_closed(handler, context, aborted, &lifecycle, permit).await;
    } else {
        fire_apply_hooks(handler, &context, None, aborted.await).await;
    }
}

/// Abandons the sources under the session-gate permit of the close. Leaves
/// the attempt's stage result to admission, awaits `aborted`, and discards
/// the dirty overlay. Then it releases the permit and calls `after_abort` for
/// each result. The permit proves that the caller holds a session gate, which is
/// not reentrant.
async fn abandon_closed<'a, T, C, R>(
    handler: &T,
    context: C,
    aborted: impl Future<Output = R>,
    lifecycle: &'a C::State,
    permit: OpPermit<'a>,
) where
    T: FallibleHandler,
    C: EventContext<Payload = T::Payload>,
    R: IntoIterator<Item = Result<T::Output, T::Error>, IntoIter: DoubleEndedIterator>,
{
    let prepared = lifecycle.take_prepared(&permit);
    lifecycle.transactional().abort_open(prepared).await;
    if let Some(stage) = lifecycle.take_stage(&permit) {
        stage.abandon().await;
    }
    let results = aborted.await;
    lifecycle.discard_dirty(&permit);
    drop(permit);
    fire_apply_hooks(handler, &context, None, results).await;
}

/// Aborts each of `guards`, and returns `results`.
pub(crate) async fn abort<G: Uncommitted, R>(guards: impl IntoIterator<Item = G>, results: R) -> R {
    for guard in guards {
        guard.abort().await;
    }
    results
}

/// Records `marker` for a final success. It repeats every failure until the
/// record succeeds, and returns `false` when shutdown stops it.
fn record_required<L: StateLifecycle>(
    lifecycle: &L,
    marker: MessageMarker,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool,
) -> impl Future<Output = bool> {
    let write = move || lifecycle.record_marker(marker, MarkerWrite(()));
    retry_until_done(alert, shutdown, RECORD_REQUIRED, write)
}

/// Calls `after_commit` for each of `committed`, and then `after_abort` for
/// each of `aborted`. Both are in offset order. Commit hooks fire in offset
/// order, and abort hooks fire newest first. This is the only site that
/// fires an apply hook.
///
/// Each hook gets the context with the middleware scope of the current
/// attempt, through a [`DispatchProof`]. Inner retry resets open new attempts, so
/// the final context can have an old scope, and each hook read would fail
/// `Terminated`. A leaked clone keeps its old scope.
async fn fire_apply_hooks<T, C>(
    handler: &T,
    context: &C,
    committed: impl IntoIterator<Item = Result<T::Output, T::Error>>,
    aborted: impl IntoIterator<Item = Result<T::Output, T::Error>, IntoIter: DoubleEndedIterator>,
) where
    T: FallibleHandler,
    C: EventContext<Payload = T::Payload>,
{
    let redispatched = || context.redispatch(DispatchProof(()));
    for result in committed {
        handler.after_commit(redispatched(), result).await;
    }
    for result in aborted.into_iter().rev() {
        handler.after_abort(redispatched(), result).await;
    }
}
