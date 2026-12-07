//! The event settlement boundary.
//!
//! The leaf stages keyed state at the end of each successful attempt, inside
//! retry, concurrently with the first phase of the attempt's batch objects.
//! The boundary closes the session gate after the middleware stack returns.
//! Then it takes that stage result.
//!
//! A successful final result promotes the stage, records the dedup ids, and
//! commits the sources. Every other non-terminal result restores the stage
//! before the sources commit. A terminal result abandons the sources and
//! leaves the stage to admission. The blanket `EventHandler` implementation,
//! `RetryHandler`, and the dispatch of a run use this same boundary.
//!
//! One `settle` resolves a single event or a run that ended, through the
//! shapes in [`sources`]. A rejected stage records no dedup id. The sources
//! commit only after state resolution.
//!
//! Apply hooks run after the permit drops. The boundary re-pins their context
//! so reads observe the settled state.

use tracing::error;

use super::FallibleHandler;
use crate::consumer::Uncommitted;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::run::SplitCause;
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::state::access::StateAccessError;
use crate::state::descriptor::Registered;
use crate::state::marker::RunList;
use crate::state::retry::{Step, retry_step, retry_until_done};
use crate::state::session::sealed::{
    MarkerIdentity, MessageMarker, Promoted, Restored, StateLifecycle, restore,
};
use crate::state::session::{LifecycleAccess, OpPermit, StageResult, StageVote};

mod sources;

pub(crate) use sources::{Many, One};
use sources::{Order, Sources};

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

    /// Another operation owns the outcome. Restore the stage, commit the
    /// source, and discard the dirty overlay. This dispatch records no dedup
    /// id.
    Bypassed,
}

/// How one settle ended.
pub(crate) enum Settled<S> {
    /// Every source committed.
    Committed,
    /// Every source processes again, alone. A single event never splits.
    Split(S),
    /// Every source aborted.
    Abandoned,
}

/// Crate-internal middleware-chain surface: classifies the final result for
/// the settlement boundary.
///
/// Required and non-defaulted so a future swallowing middleware cannot
/// inherit [`Settlement::Final`] by omission — a swallow classified `Final`
/// records the swallowed message's marker and dedup-filters its own retry,
/// the lost-write bug class this trait exists to close. For the same reason
/// there is deliberately **no blanket impl** over all [`FallibleHandler`]s:
/// exactly one concrete leaf adapter
/// ([`LeafHandler`](super::providers::LeafHandler), minted at
/// `into_provider`) hardcodes `Final`, and every framework wrapper writes one
/// explicit impl classifying its own Output and error variants (delegating on
/// pass-through shapes).
pub(crate) trait SettlementHandler: FallibleHandler {
    /// Classifies the stack's final result — both sides — for [`settle`].
    fn settlement(result: Result<&Self::Output, &Self::Error>) -> Settlement;
}

/// Restricts message dedup writes to the settlement boundary.
/// Only this module can construct the capability. The sealed lifecycle carries
/// it in its write signature.
pub struct MarkerWrite(());

/// The privilege to move a session epoch and to re-pin a context to it.
/// Only this module can construct it, in `next_attempt`, `next_call`, and
/// `fire_apply_hooks`. No other code can bump an epoch without a re-pin,
/// and a leaked stale context clone cannot re-pin itself.
///
/// It is `pub` because the public [`EventContext::redispatch`] names it.
pub struct RepinProof(());

impl RepinProof {
    /// Mints a proof for tests that call `reset`, `repin`, or `redispatch`.
    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self(())
    }
}

/// The verb between two attempts. Consumes the context of attempt N, runs
/// the session reset, and returns the context of attempt N + 1, re-pinned
/// after the reset. It keeps the cancel flag, because the outer layers that
/// cancel own it. An invalidated context has no session, so it only
/// rebuilds.
pub(crate) async fn next_attempt<C: EventContext>(context: C) -> C {
    if let Ok(session) = settle_lifecycle(&context) {
        session.reset(RepinProof(())).await;
    }
    context.redispatch(RepinProof(()))
}

/// The run's verb between two calls. Consumes the context of call k, moves
/// the session to the next epoch with its dirty overlay kept, and returns the
/// re-pinned context of call k + 1. A handle of call k then fails
/// `Terminated`.
pub(crate) async fn next_call<C: EventContext>(context: C) -> C {
    if let Ok(session) = settle_lifecycle(&context) {
        session.next_call(RepinProof(())).await;
    }
    context.redispatch(RepinProof(()))
}

/// Ends one successful attempt: stages its keyed state for the settle
/// boundary and returns the vote of keyed state. `run` lists the dedup ids of
/// a run's later messages, and a single event passes an empty list. Only the
/// leaf calls it. An invalidated context has no state, so it votes `Ready`.
pub(crate) async fn end_attempt<C: EventContext>(context: &C, run: RunList) -> StageVote {
    match settle_lifecycle(context) {
        Ok(lifecycle) => lifecycle.seal(run).await,
        Err(_) => StageVote::Ready,
    }
}

/// How settle records the dedup ids of its sources. Each record holds the
/// proof of how the attempt's stage ended. A promote and a clean stage give
/// the same proof, and the stage result chooses the order.
enum Record {
    /// Repeat every failure until each record lands or shutdown stops it.
    Required(Promoted, Order),
    /// Repeat transient failures. A rejection skips the record.
    BestEffort(Restored),
    /// Record nothing.
    Skip(Restored),
}

/// Settles the final result of each source, and calls one apply hook for
/// each result.
///
/// A final success promotes the attempt's stage, records the dedup ids, and
/// commits the sources. A rejected stage restores, and the sources commit
/// with no record. A run of two or more calls splits instead, so the
/// rejection reaches only the message that causes it.
///
/// Every other result restores the stage first. A permanent failure then
/// records dedup best-effort. A bypassed or transient result commits the
/// source without dedup. A terminal result abandons the sources before
/// classification. A final success without a stage, or with an abandoned
/// stage, breaks an invariant: the leaf stages every successful attempt and
/// fails one whose stage shutdown stopped. Settle logs it and abandons the
/// sources.
pub(crate) async fn settle<T, C, S>(handler: &T, context: C, mut sources: S) -> Settled<S::Split>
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
    let settlement = result.map_or(Settlement::Final, T::settlement);
    let category = result
        .and_then(Result::err)
        .map(ClassifyError::classify_error);
    // A terminal error abandons the sources, and the events run again after
    // redelivery. This check comes before the settlement, so a terminal error
    // abandons also when a wrapper classifies it `Bypassed`.
    if category == Some(ErrorCategory::Terminal) {
        let (guards, results) = sources.into_parts();
        abandon(handler, context, guards, results).await;
        return Settled::Abandoned;
    }

    // Every live context carries a lifecycle, so only an invalidated context
    // has none. It has no state to settle.
    let Ok(lifecycle) = settle_lifecycle(&context) else {
        let (guards, results) = sources.into_parts();
        for guard in guards {
            guard.commit().await;
        }
        fire_apply_hooks(handler, &context, true, results).await;
        return Settled::Committed;
    };

    // Hold the closed gate until the sources commit, so a queued read sees
    // the settled state.
    let permit = lifecycle.close_gate().await;
    let alert = RetryAlert::default();
    let shutdown = || context.is_shutdown();
    let record = match (settlement, category, lifecycle.take_stage(&permit)) {
        // The first successful promote is the commit point.
        (Settlement::Final, None, Some(StageResult::Staged(staged))) => staged
            .promote(&alert, shutdown)
            .await
            .map(|promoted| Record::Required(promoted, Order::Concurrent)),
        (Settlement::Final, None, Some(StageResult::Clean(clean))) => {
            Some(Record::Required(clean, Order::Offset))
        }
        (Settlement::Final, None, Some(StageResult::Abandoned) | None) => {
            error!(
                "Prosody found no complete stage for a successful attempt. This is a defect. \
                 Prosody abandons the attempt, so its events run again."
            );
            None
        }
        // A rejected stage restores. A run of two or more calls then splits.
        (Settlement::Final, None, stage @ Some(StageResult::Rejected(_))) => {
            match restore(stage, &alert, shutdown).await {
                None => None,
                Some(restored) => match sources.into_split() {
                    Ok((split, results)) => {
                        lifecycle.discard_dirty();
                        drop(permit);
                        fire_apply_hooks(handler, &context, false, results).await;
                        return Settled::Split(split);
                    }
                    Err(whole) => {
                        sources = whole;
                        Some(Record::Skip(restored))
                    }
                },
            }
        }
        // A failure or a bypassed result: restore first.
        (Settlement::Final, Some(ErrorCategory::Permanent), stage) => {
            restore(stage, &alert, shutdown)
                .await
                .map(Record::BestEffort)
        }
        (_, _, stage) => restore(stage, &alert, shutdown).await.map(Record::Skip),
    };

    let recorded = match record {
        Some(Record::Required(_, order)) => {
            sources.record(&lifecycle, order, &alert, shutdown).await
        }
        // A rejection or shutdown is tolerated: the failed message is not
        // deduplicated and runs again. Only a single event fails, so the
        // session's id is its only id.
        Some(Record::BestEffort(_)) => {
            if let Some(marker) = lifecycle.message_marker() {
                let write = || lifecycle.record_marker(marker, MarkerWrite(()));
                let _ = retry_step(&alert, shutdown, RECORD_BEST_EFFORT, write).await;
            }
            true
        }
        Some(Record::Skip(_)) => true,
        None => false,
    };
    let (guards, results) = sources.into_parts();
    if !recorded {
        // Admission completes any residue after source redelivery.
        abandon_closed(handler, context, guards, results, &lifecycle, permit).await;
        return Settled::Abandoned;
    }

    for guard in guards {
        guard.commit().await;
    }
    lifecycle.discard_dirty();
    drop(permit);
    fire_apply_hooks(handler, &context, true, results).await;
    Settled::Committed
}

/// Restores the stage of a run that split before its end, and discards its
/// overlay, so each message can process again, alone. The batch objects of
/// the run already aborted. A restore that shutdown stopped abandons the run.
pub(crate) async fn split<T, C, G>(
    handler: &T,
    context: C,
    cause: SplitCause,
    guards: Vec<G>,
    results: Vec<Result<T::Output, T::Error>>,
) -> Settled<(SplitCause, Vec<G>)>
where
    T: SettlementHandler,
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
{
    if let Ok(lifecycle) = settle_lifecycle(&context) {
        let permit = lifecycle.close_gate().await;
        let stage = lifecycle.take_stage(&permit);
        if restore(stage, &RetryAlert::default(), || context.is_shutdown())
            .await
            .is_none()
        {
            abandon_closed(handler, context, guards, results, &lifecycle, permit).await;
            return Settled::Abandoned;
        }
        lifecycle.discard_dirty();
    }
    fire_apply_hooks(handler, &context, false, results).await;
    Settled::Split((cause, guards))
}

/// Abandons each source, and calls `after_abort` for each result.
/// A run has a source for each message and a result for each call.
///
/// The closed gate protects the dirty overlay discard. Admission resolves
/// durable residue before the next dispatch. Hook reads project committed
/// values, including any successful mid-handler `commit()`.
pub(crate) async fn abandon<T, C, G>(
    handler: &T,
    context: C,
    guards: impl IntoIterator<Item = G>,
    results: impl IntoIterator<Item = Result<T::Output, T::Error>, IntoIter: DoubleEndedIterator>,
) where
    T: FallibleHandler,
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
{
    // Close the session gate here too — retry calls `abandon` directly, so
    // the fence must not depend on routing through `settle`.
    if let Ok(lifecycle) = settle_lifecycle(&context) {
        let permit = lifecycle.close_gate().await;
        abandon_closed(handler, context, guards, results, &lifecycle, permit).await;
    } else {
        for guard in guards {
            guard.abort().await;
        }
        fire_apply_hooks(handler, &context, false, results).await;
    }
}

/// Abandons each source under the held closed gate. Leaves the attempt's
/// stage result to admission, discards the dirty overlay, then releases the
/// gate and calls `after_abort` for each result. The permit proves that the
/// caller holds a session gate, which is not reentrant.
async fn abandon_closed<'a, T, C, G>(
    handler: &T,
    context: C,
    guards: impl IntoIterator<Item = G>,
    results: impl IntoIterator<Item = Result<T::Output, T::Error>, IntoIter: DoubleEndedIterator>,
    lifecycle: &'a C::State,
    permit: OpPermit<'a>,
) where
    T: FallibleHandler,
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
{
    if let Some(stage) = lifecycle.take_stage(&permit) {
        stage.abandon().await;
    }
    for guard in guards {
        guard.abort().await;
    }
    lifecycle.discard_dirty();
    drop(permit);
    fire_apply_hooks(handler, &context, false, results).await;
}

/// Records `marker` for a final success. It repeats every failure until the
/// record lands, and returns `false` when shutdown stops it.
fn record_required<L: StateLifecycle>(
    lifecycle: &L,
    marker: MessageMarker,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool,
) -> impl Future<Output = bool> {
    let write = move || lifecycle.record_marker(marker, MarkerWrite(()));
    retry_until_done(alert, shutdown, RECORD_REQUIRED, write)
}

/// Binds the sealed session lifecycle of `context` for the settlement
/// boundary. Fails only when the context is terminated, because
/// [`LifecycleAccess`] ignores registration.
fn settle_lifecycle<C: EventContext>(context: &C) -> Result<C::State, StateAccessError> {
    context.state(Registered::new(LifecycleAccess))
}

/// Calls the apply hook of each result. `results` are in offset order.
/// Commit hooks fire in offset order, and abort hooks fire newest first. This
/// is the only site that fires an apply hook.
///
/// Each hook gets the context re-pinned to the current epoch, through a
/// [`RepinProof`]. Inner retry resets advance the shared epoch, so the final
/// context can hold an old pin, and each hook read would fail `Terminated`.
/// The re-pin writes no epoch, because the closed gate lets no further
/// attempt begin. A leaked clone keeps its old pin.
async fn fire_apply_hooks<T, C>(
    handler: &T,
    context: &C,
    commit: bool,
    results: impl IntoIterator<Item = Result<T::Output, T::Error>, IntoIter: DoubleEndedIterator>,
) where
    T: FallibleHandler,
    C: EventContext<Payload = T::Payload>,
{
    let stamped = || context.redispatch(RepinProof(()));
    if commit {
        for result in results {
            handler.after_commit(stamped(), result).await;
        }
    } else {
        for result in results.into_iter().rev() {
            handler.after_abort(stamped(), result).await;
        }
    }
}
