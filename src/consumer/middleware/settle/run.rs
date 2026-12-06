//! The settle of a run: one stage resolution, one dedup record for each
//! message that ran, the sources in offset order, and one apply hook for each
//! call.
//!
//! A run that ended promotes its stage, records the id of each call, commits
//! its sources in offset order, and fires `after_commit` for each call in
//! offset order. A run that splits restores its stage and fires `after_abort`
//! for each call, newest first. Its messages then process again, alone. A run
//! that a terminal error stopped abandons every source.
//!
//! A run records every id before any source commits. After a promote, the
//! Committed row carries the run list, so admission completes an interrupted
//! record, and the ids record concurrently. Without a stage, the ids record in
//! offset order, so an interrupted record leaves a prefix.
//!
//! The store can reject the stage of a run. A run of two or more calls then
//! splits. A run of one call commits its source with no record, as a single
//! event does.

use std::future::ready;
use std::iter::once;

use futures::{StreamExt, stream};
use tokio::task::coop::cooperative;
use tracing::error;

use super::{
    MarkerWrite, RECORD_REQUIRED, SettlementAccess, SettlementHandler, abandon_all, abandon_closed,
    fire_apply_hooks,
};
use crate::consumer::Uncommitted;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::run::{Ran, RunIds, SplitCause};
use crate::error::RetryAlert;
use crate::state::retry::retry_until_done;
use crate::state::session::StageResult;
use crate::state::session::sealed::{MessageMarker, StateLifecycle};

/// What the dispatch of a run does next with its sources.
pub(crate) enum RunOutcome<G> {
    /// Every source settled.
    Settled,
    /// Every source processes again, alone.
    Split(SplitCause, Vec<G>),
    /// Every source aborted.
    Abandoned,
}

/// How a settled run records the dedup ids of its calls.
enum Records {
    /// After a promote: concurrently, because admission completes them.
    Concurrent,
    /// Without a stage: in offset order, so an interrupted record leaves a
    /// prefix.
    Ordered,
    /// A rejected stage of a run of one: no record, as a single event.
    Skip,
}

/// Settles a run whose calls ended with `ran`. `guards` holds one source for
/// each message of the run, in offset order, and `ids` holds their dedup ids.
/// For a run that ended, `guards` holds only the sources of the calls that
/// ran, so a source commits only with its call.
pub(crate) async fn settle_run<T, C, G>(
    handler: &T,
    context: C,
    ids: &RunIds,
    guards: Vec<G>,
    ran: Ran<T::Output, T::Error>,
) -> RunOutcome<G>
where
    T: SettlementHandler,
    C: EventContext<Payload = T::Payload>,
    G: Uncommitted + Send,
{
    context.uncancel();
    let (first, rest) = match ran {
        Ran::Ended { first, rest, .. } => (first, rest),
        Ran::Split(cause, calls) => return split(handler, context, cause, guards, calls).await,
        Ran::Abandoned(calls) => {
            abandon_all(handler, context, guards, calls.into_iter().rev()).await;
            return RunOutcome::Abandoned;
        }
    };
    let count = rest.len() + 1;
    let calls = || once(first).chain(rest).map(Ok);

    // Every live context carries a lifecycle, so only an invalidated context
    // has none. It has no state to settle.
    let Ok(lifecycle) = context.settle_lifecycle() else {
        for guard in guards {
            guard.commit().await;
        }
        fire_apply_hooks(handler, &context, true, calls()).await;
        return RunOutcome::Settled;
    };

    let permit = lifecycle.close_gate().await;
    let alert = RetryAlert::default();
    let shutdown = || context.is_shutdown();
    let records = match lifecycle.take_stage(&permit) {
        // A promote fails only at shutdown, where the records stop too. The
        // check keeps that rule visible here.
        Some(StageResult::Staged(staged)) => staged
            .promote(&alert, shutdown)
            .await
            .then_some(Records::Concurrent),
        Some(StageResult::Clean) => Some(Records::Ordered),
        // A restore that shutdown stopped abandons the run.
        Some(stage @ StageResult::Rejected(_)) if count >= 2 => {
            if stage.restore(&alert, shutdown).await {
                lifecycle.discard_dirty();
                drop(permit);
                fire_apply_hooks(handler, &context, false, calls().rev()).await;
                return RunOutcome::Split(SplitCause::Stage, guards);
            }
            None
        }
        Some(stage @ StageResult::Rejected(_)) => stage
            .restore(&alert, shutdown)
            .await
            .then_some(Records::Skip),
        Some(StageResult::Abandoned) | None => {
            error!(
                "Prosody found no complete stage for a successful run. This is a defect. Prosody \
                 abandons the run, so its messages run again."
            );
            None
        }
    };
    let Some(records) = records else {
        abandon_closed(handler, context, guards, calls().rev(), &lifecycle, permit).await;
        return RunOutcome::Abandoned;
    };

    let held = &lifecycle;
    let write = |id| {
        retry_until_done(&alert, shutdown, RECORD_REQUIRED, move || {
            held.record_marker(MessageMarker::new(id), MarkerWrite(()))
        })
    };
    let ids = stream::iter(ids.iter().take(count));
    let recorded = match records {
        Records::Concurrent => {
            ids.map(|id| cooperative(write(id)))
                .buffer_unordered(count)
                .all(ready)
                .await
        }
        Records::Ordered => ids.then(|id| cooperative(write(id))).all(ready).await,
        Records::Skip => true,
    };
    if !recorded {
        abandon_closed(handler, context, guards, calls().rev(), &lifecycle, permit).await;
        return RunOutcome::Abandoned;
    }

    for guard in guards {
        guard.commit().await;
    }
    lifecycle.discard_dirty();
    drop(permit);
    fire_apply_hooks(handler, &context, true, calls()).await;
    RunOutcome::Settled
}

/// Restores the run's stage and discards its overlay, so each message can
/// process again, alone. The batch objects of the run already aborted. A
/// restore that shutdown stopped abandons the run.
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
    if let Ok(lifecycle) = context.settle_lifecycle() {
        let permit = lifecycle.close_gate().await;
        let stage = lifecycle.take_stage(&permit).unwrap_or(StageResult::Clean);
        if !stage
            .restore(&RetryAlert::default(), || context.is_shutdown())
            .await
        {
            let calls = calls.into_iter().rev();
            abandon_closed(handler, context, guards, calls, &lifecycle, permit).await;
            return RunOutcome::Abandoned;
        }
        lifecycle.discard_dirty();
    }
    fire_apply_hooks(handler, &context, false, calls.into_iter().rev()).await;
    RunOutcome::Split(cause, guards)
}
