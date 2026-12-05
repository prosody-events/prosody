//! The settle of a run: one stage resolution, one dedup record for each
//! message that ran, the sources in offset order, and one apply hook for each
//! call.
//!
//! A run that ended promotes its stage, records the head's id and then each
//! id of its run list, commits its sources in offset order, and fires
//! `after_commit` for each call in offset order. A run that splits restores
//! its stage and fires `after_abort` for each call, newest first. Its
//! messages then process again, alone. A run that a terminal error stopped
//! abandons every source.
//!
//! A run records every id before any source commits. After a promote, the
//! Committed row carries the run list, so admission completes an interrupted
//! record, and the ids record concurrently. Without a stage, the ids record
//! in offset order, so an interrupted record leaves a prefix, and each
//! message after it runs again.

use futures::{StreamExt, stream};
use tokio::task::coop::cooperative;
use tracing::error;

use super::{
    MarkerWrite, RECORD_REQUIRED, SettlementAccess, SettlementHandler, abandon_closed,
    fire_apply_hook,
};
use crate::consumer::Uncommitted;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::run::{Ran, RunEnd, RunIds, SplitCause};
use crate::error::RetryAlert;
use crate::state::retry::retry_until_done;
use crate::state::session::sealed::{MessageMarker, StateLifecycle};
use crate::state::session::{OpPermit, StageResult};

/// What the dispatch of a run does next with its sources.
pub(crate) enum RunOutcome<G> {
    /// Every source of the run settled.
    Settled,
    /// The calls that ran settled. These sources did not run, and they start
    /// a new attempt.
    Cut(Vec<G>),
    /// Every source processes again, alone.
    Split(SplitCause, Vec<G>),
    /// Every source aborted.
    Abandoned,
}

/// Settles a run whose calls ended with `ran`. `guards` holds one source for
/// each message of the run, in offset order, and `ids` holds their dedup ids.
pub(crate) async fn settle_run<T, C, G>(
    handler: &T,
    context: C,
    ids: &RunIds,
    mut guards: Vec<G>,
    ran: Ran<T::Output, T::Error>,
) -> RunOutcome<G>
where
    T: SettlementHandler,
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
{
    context.uncancel();
    let Ran { calls, end } = ran;
    let cut = match end {
        RunEnd::Ended(cut) => cut,
        RunEnd::Split(cause) => return split(handler, context, cause, guards, calls).await,
        RunEnd::Abandoned => return abandon(handler, context, guards, calls).await,
    };
    let rest = guards.split_off(calls.len());

    // Every live context carries a lifecycle, so only an invalidated context
    // has none. It has no state to settle.
    let Ok(lifecycle) = context.settle_lifecycle() else {
        for guard in guards {
            guard.commit().await;
        }
        for result in calls {
            fire_apply_hook(handler, context.clone(), true, result).await;
        }
        return outcome(cut.map(|_| rest));
    };

    let permit = lifecycle.close_gate().await;
    let alert = RetryAlert::default();
    let shutdown = || context.is_shutdown();
    let promoted = match lifecycle.take_stage(&permit) {
        Some(StageResult::Staged(staged)) => staged.promote(&alert, shutdown).await.then_some(true),
        Some(StageResult::Clean) => Some(false),
        Some(stage @ StageResult::Rejected(_)) if calls.len() >= 2 => {
            let restored = stage.restore(&alert, shutdown).await;
            lifecycle.discard_dirty();
            drop(permit);
            guards.extend(rest);
            return if restored {
                hooks_newest_first(handler, &context, calls).await;
                RunOutcome::Split(SplitCause::Stage, guards)
            } else {
                abort_all(handler, &context, guards, calls).await
            };
        }
        // A run of one message settles a rejection as a single event does:
        // the source commits without changes, and records nothing.
        Some(stage @ StageResult::Rejected(_)) => {
            if !stage.restore(&alert, shutdown).await {
                guards.extend(rest);
                return abandon_held(handler, context, guards, calls, &lifecycle, permit).await;
            }
            None
        }
        Some(StageResult::Abandoned) | None => {
            error!(
                "Prosody found no complete stage for a successful run. This is a defect. Prosody \
                 abandons the run, so its messages run again."
            );
            guards.extend(rest);
            return abandon_held(handler, context, guards, calls, &lifecycle, permit).await;
        }
    };

    if let Some(promoted) = promoted {
        let lifecycle = &lifecycle;
        let write = |id| {
            retry_until_done(&alert, shutdown, RECORD_REQUIRED, move || {
                lifecycle.record_marker(MessageMarker::new(id), MarkerWrite(()))
            })
        };
        let ids = ids.iter().take(calls.len());
        let recorded = if promoted {
            stream::iter(ids)
                .map(|id| cooperative(write(id)))
                .buffer_unordered(calls.len())
                .all(|done| async move { done })
                .await
        } else {
            stream::iter(ids)
                .then(|id| cooperative(write(id)))
                .all(|done| async move { done })
                .await
        };
        if !recorded {
            // Admission records the rest from the run list.
            guards.extend(rest);
            return abandon_held(handler, context, guards, calls, lifecycle, permit).await;
        }
    }

    for guard in guards {
        guard.commit().await;
    }
    lifecycle.discard_dirty();
    drop(permit);
    for result in calls {
        fire_apply_hook(handler, context.clone(), true, result).await;
    }
    outcome(cut.map(|_| rest))
}

/// The outcome of a run whose calls settled, with the sources of a cut.
fn outcome<G>(rest: Option<Vec<G>>) -> RunOutcome<G> {
    rest.filter(|rest| !rest.is_empty())
        .map_or(RunOutcome::Settled, RunOutcome::Cut)
}

/// Restores the run's stage and discards its overlay, so each message can
/// process again, alone. The batch objects of the run already aborted.
async fn split<T, C, G>(
    handler: &T,
    context: C,
    cause: SplitCause,
    guards: Vec<G>,
    calls: Vec<Result<T::Output, T::Error>>,
) -> RunOutcome<G>
where
    T: SettlementHandler,
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
{
    let Ok(lifecycle) = context.settle_lifecycle() else {
        hooks_newest_first(handler, &context, calls).await;
        return RunOutcome::Split(cause, guards);
    };
    let permit = lifecycle.close_gate().await;
    let stage = lifecycle.take_stage(&permit).unwrap_or(StageResult::Clean);
    let restored = stage
        .restore(&RetryAlert::default(), || context.is_shutdown())
        .await;
    lifecycle.discard_dirty();
    drop(permit);
    if restored {
        hooks_newest_first(handler, &context, calls).await;
        RunOutcome::Split(cause, guards)
    } else {
        abort_all(handler, &context, guards, calls).await
    }
}

/// Abandons every source of the run under a new gate hold.
async fn abandon<T, C, G>(
    handler: &T,
    context: C,
    guards: Vec<G>,
    calls: Vec<Result<T::Output, T::Error>>,
) -> RunOutcome<G>
where
    T: SettlementHandler,
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
{
    match context.settle_lifecycle() {
        Ok(lifecycle) => {
            let permit = lifecycle.close_gate().await;
            abandon_held(handler, context.clone(), guards, calls, &lifecycle, permit).await
        }
        Err(_) => abort_all(handler, &context, guards, calls).await,
    }
}

/// Abandons every source of the run under the held closed gate. Leaves the
/// stage result to admission, and fires `after_abort` for each call.
async fn abandon_held<'a, T, C, G>(
    handler: &T,
    context: C,
    guards: Vec<G>,
    mut calls: Vec<Result<T::Output, T::Error>>,
    lifecycle: &'a C::State,
    permit: OpPermit<'a>,
) -> RunOutcome<G>
where
    T: SettlementHandler,
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
{
    let mut guards = guards.into_iter();
    // The last source and the last call go through the single-event abandon,
    // which takes the stage and drops the permit. A run that no call reached
    // still aborts its sources.
    let (Some(last), Some(result)) = (guards.next_back(), calls.pop()) else {
        if let Some(stage) = lifecycle.take_stage(&permit) {
            stage.abandon().await;
        }
        lifecycle.discard_dirty();
        drop(permit);
        for guard in guards {
            guard.abort().await;
        }
        return RunOutcome::Abandoned;
    };
    for guard in guards {
        guard.abort().await;
    }
    abandon_closed(handler, context.clone(), last, result, lifecycle, permit).await;
    hooks_newest_first(handler, &context, calls).await;
    RunOutcome::Abandoned
}

/// Aborts every source of a run that has no gate to hold, and fires
/// `after_abort` for each call.
async fn abort_all<T, C, G>(
    handler: &T,
    context: &C,
    guards: Vec<G>,
    calls: Vec<Result<T::Output, T::Error>>,
) -> RunOutcome<G>
where
    T: SettlementHandler,
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
{
    for guard in guards {
        guard.abort().await;
    }
    hooks_newest_first(handler, context, calls).await;
    RunOutcome::Abandoned
}

/// Fires `after_abort` for each call, newest first.
async fn hooks_newest_first<T, C>(handler: &T, context: &C, calls: Vec<Result<T::Output, T::Error>>)
where
    T: SettlementHandler,
    C: EventContext<Payload = T::Payload>,
{
    for result in calls.into_iter().rev() {
        fire_apply_hook(handler, context.clone(), false, result).await;
    }
}
