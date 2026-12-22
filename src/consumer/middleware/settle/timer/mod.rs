//! A final timer request can commit with a decision, a stage or its queue
//! write. The retry slot carries the instruction. It cannot authorize
//! completion.

use super::publish::{Prepared as Transaction, publish};
use super::{Recorded, Settlement, Sources, resolve, restore};
use crate::consumer::middleware::defer::timer::FinalTimer;
use crate::consumer::middleware::defer::timer::store::{Prepared, TimerDeferStore};
use crate::consumer::startup::CLOCK_MARGIN;
use crate::coordinator::Transactional;
use crate::coordinator::Unpublished;
use crate::error::ErrorCategory;
use crate::error::RetryAlert;
use crate::state::TimerEventRef;
use crate::state::session::StageResult;
use crate::state::session::sealed::{MarkerIdentity, StateLifecycle};
use crate::timers::TimerManager;
use crate::timers::duration::CompactDuration;
use crate::timers::retry::{Authority, Completion, RetrySlot};
use crate::timers::store::TriggerStore;
use futures::future::join;
use tracing::error;

#[cfg(test)]
mod tests;

/// The selected delivery and the evidence that its final flush needs.
pub struct TimerPlan {
    request: FinalTimer,
    authority: Option<Authority>,
    window: CompactDuration,
}

impl TimerPlan {
    /// Prepare the retry before any irreversible step. A failure stops
    /// dispatch. The next owner reads both indexes and the queue again.
    pub(crate) async fn prepare<T: TriggerStore>(
        self,
        timers: &TimerManager<T>,
        slot: RetrySlot,
    ) -> Option<Prepared> {
        let Self {
            request,
            authority,
            window,
        } = self;
        let FinalTimer {
            selected,
            next,
            retry_time,
        } = request;
        let queue = timers.store().queue()?;
        let fired = &slot.trigger;
        let original = &selected.trigger;
        if fired.key != original.key {
            return None;
        }
        let retry = TimerEventRef::new(fired.timer_type, fired.time, fired.tag);
        let instruction = authority.map(|authority| Completion {
            retry,
            original: TimerEventRef::new(original.timer_type, original.time, original.tag),
            authority,
            successor: next.clone(),
        });
        let expiry = match timers.store().retry_expiry(retry_time) {
            Ok(expiry) => expiry,
            Err(error) => {
                error!(%error, "Cannot establish retry coverage");
                return None;
            }
        };
        let stamp = match authority {
            Some(Authority::State(stage)) => {
                let Ok(ttl) = expiry.max(slot.expires).compact_duration_from_now() else {
                    return None;
                };
                Some((stage.as_uuid(), ttl))
            }
            _ => None,
        };
        let change = match queue.prepare(&selected, next, stamp).await {
            Ok(change) if change.matches() => change,
            Ok(_) => return None,
            Err(error) => {
                error!(%error, "Cannot prepare the deferred timer");
                return None;
            }
        };
        let required = match authority {
            Some(Authority::State(_)) => selected.remaining(),
            _ => window,
        };
        let coverage = if change.drains() {
            // V5 can write the retry seconds before the queue row.
            let Ok(left) = slot.expires.compact_duration_from_now() else {
                return None;
            };
            if matches!(authority, Some(Authority::State(_))) && left < required {
                expiry
            } else {
                slot.expires
            }
        } else {
            expiry
        };
        let Ok(remaining) = coverage.compact_duration_from_now() else {
            return None;
        };
        if remaining.is_zero() || remaining < required || !selected.covers(window) {
            error!("The retry or its queue row expires before recovery");
            return None;
        }
        let result = if change.drains() {
            // A Kafka decision already names both deliveries on drain.
            if let Some(
                work @ Completion {
                    authority: Authority::State(_),
                    ..
                },
            ) = instruction
            {
                timers
                    .keep_retry(&slot, work, coverage)
                    .await
                    .map(|()| coverage)
            } else {
                Ok(slot.expires)
            }
        } else {
            timers
                .replace_retry(&fired.key, Some(&slot), retry_time, instruction)
                .await
                .map(|retry| retry.expires)
        };
        match result {
            Ok(deadline) => {
                let mut change = change.covered_by(deadline);
                if matches!(authority, Some(Authority::Kafka)) {
                    change.rejoin_until = Some(selected.rejoin_until(deadline, window)?);
                }
                Some(change)
            }
            Err(error) => {
                error!(%error, "Cannot confirm the deferred retry");
                None
            }
        }
    }
}

pub(super) async fn prepare<L, O, E>(
    lifecycle: &L,
    sources: &mut impl Sources<O, E>,
    settlement: Settlement,
    category: Option<ErrorCategory>,
    stage: Option<&StageResult<L::Cell, L::Checks>>,
    transaction: bool,
) -> Result<Option<Prepared>, ()>
where
    L: StateLifecycle + MarkerIdentity,
{
    let Some(request) = lifecycle.take_completion() else {
        return Ok(None);
    };
    let (authority, window) = match (settlement, category, stage) {
        (Settlement::Final, None, Some(StageResult::Clean(_) | StageResult::Staged(_)))
            if transaction =>
        {
            let margin = CompactDuration::try_from(CLOCK_MARGIN).map_err(|_| ())?;
            (
                Some(Authority::Kafka),
                lifecycle
                    .transactional()
                    .recovery_window()
                    .checked_add(margin)
                    .map_err(|_| ())?,
            )
        }
        (Settlement::Final, None, Some(StageResult::Staged(staged))) => (
            Some(Authority::State(staged.id().ok_or(())?)),
            CompactDuration::MIN,
        ),
        (Settlement::Final, None, Some(StageResult::Clean(_) | StageResult::Rejected(_)))
        | (_, Some(ErrorCategory::Permanent), _) => (None, CompactDuration::MIN),
        _ => return Err(()),
    };
    sources
        .prepare_timer(TimerPlan {
            request,
            authority,
            window,
        })
        .await
        .map(Some)
        .ok_or(())
}

pub(super) async fn resolve_attempt<L, O, E>(
    lifecycle: &L,
    sources: &mut impl Sources<O, E>,
    (settlement, category): (Settlement, Option<ErrorCategory>),
    stage: Option<StageResult<L::Cell, L::Checks>>,
    prepared: Option<Transaction<L>>,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Copy + Send + Sync,
) -> Option<Recorded>
where
    L: StateLifecycle + MarkerIdentity,
{
    let Ok(timer) = prepare(
        lifecycle,
        sources,
        settlement,
        category,
        stage.as_ref(),
        prepared.is_some(),
    )
    .await
    else {
        lifecycle.give_to_recovery();
        let abort = lifecycle.transactional().abort_open(prepared);
        let _ = join(abort, restore(stage, alert, shutdown)).await;
        return None;
    };
    match (settlement, category, stage, prepared) {
        (
            Settlement::Final,
            None,
            Some(stage @ (StageResult::Staged(_) | StageResult::Clean(_))),
            Some(prepared),
        ) => {
            let deferred = timer.is_some();
            match publish(lifecycle, prepared, stage, sources, timer, alert, shutdown).await {
                Ok(recorded) => Some(recorded),
                Err(Unpublished::Restored) if !deferred => None,
                Err(_) => {
                    lifecycle.give_to_recovery();
                    None
                }
            }
        }
        (settlement, category, stage, prepared) => {
            let resolved = resolve(lifecycle, settlement, category, stage, alert, shutdown);
            let abort = lifecycle.transactional().abort_open(prepared);
            let recorded = join(abort, resolved).await.1;
            if let Some(change) = timer
                && (recorded.is_none() || !sources.finish_timer(change).await)
            {
                lifecycle.give_to_recovery();
                return None;
            }
            recorded
        }
    }
}
