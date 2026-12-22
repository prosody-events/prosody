//! Resolve the previous delivery before the key can dispatch again.
//! A retry slot describes the work. Only a decision or a committed stage proves
//! it.

use crate::Key;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::state::marker::{MarkerState, StageId};
use crate::state::{EventRef, TimerEventRef};
use crate::timers::retry::{Authority, Completion, RetrySlot};
use crate::timers::store::TriggerStore;
use crate::timers::{TimerManager, TimerType};
use smallvec::SmallVec;
use tracing::error;

/// A stage can occur in several collections. It must name the same retry in
/// each.
pub(crate) struct Committed(SmallVec<[(StageId, TimerEventRef); 8]>);

impl Committed {
    pub(crate) fn collect<'a>(states: impl Iterator<Item = &'a MarkerState>) -> Option<Self> {
        let mut retries = SmallVec::<[(StageId, TimerEventRef); 8]>::new();
        for state in states {
            let Some(marker) = &state.committed else {
                continue;
            };
            let EventRef::Timer(retry) = marker.event else {
                continue;
            };
            if retry.timer_type != TimerType::DeferredTimer {
                continue;
            }
            if let Some((_, previous)) = retries.iter().find(|(id, _)| *id == marker.stage) {
                if *previous != retry {
                    error!("One committed stage names two deferred retries");
                    return None;
                }
            } else {
                retries.push((marker.stage, retry));
            }
        }
        Some(Self(retries))
    }

    /// A message can arrive before the next retry. Resolve the instruction even
    /// then.
    pub(crate) async fn resolve<T: TriggerStore>(
        self,
        timers: &TimerManager<T>,
        key: &Key,
    ) -> bool {
        if self.0.is_empty() {
            return true;
        }
        let slot = match timers.retry_slot(key).await {
            Ok(Some(slot)) => slot,
            Ok(None) => return empty(timers, key).await,
            Err(error) => {
                error!(%error, "Cannot read the deferred retry during admission");
                return false;
            }
        };
        let Some(work) = &slot.completion else {
            return true;
        };
        let Authority::State(stage) = work.authority else {
            return true;
        };
        let Some((_, retry)) = self.0.iter().find(|(id, _)| *id == stage) else {
            return true;
        };
        *retry == work.retry && finish(timers, key, &slot, work).await
    }
}

/// A decision names both timers. A drain keeps the original slot and needs no
/// instruction.
pub(super) async fn kafka<T: TriggerStore>(
    timers: &TimerManager<T>,
    key: &Key,
    retry: TimerEventRef,
    original: TimerEventRef,
) -> bool {
    if retry.timer_type != TimerType::DeferredTimer || !original.timer_type.is_application() {
        return false;
    }
    let slot = match timers.retry_slot(key).await {
        Ok(Some(slot)) => slot,
        Ok(None) => return empty(timers, key).await,
        Err(error) => {
            error!(%error, "Cannot read the retry of a decided timer");
            return false;
        }
    };
    if slot.matches(retry) {
        let drain = Completion {
            retry,
            original,
            authority: Authority::Kafka,
            successor: None,
        };
        return finish(timers, key, &slot, &drain).await;
    }
    let Some(work) = &slot.completion else {
        return false;
    };
    work.authority == Authority::Kafka
        && work.retry == retry
        && work.original == original
        && finish(timers, key, &slot, work).await
}

async fn empty<T: TriggerStore>(timers: &TimerManager<T>, key: &Key) -> bool {
    let Some(queue) = timers.store().queue() else {
        return false;
    };
    match queue.get_next_deferred_timer(key).await {
        Ok(head) => head.is_none(),
        Err(error) => {
            error!(%error, "Cannot confirm that the deferred queue drained");
            false
        }
    }
}

async fn finish<T: TriggerStore>(
    timers: &TimerManager<T>,
    key: &Key,
    slot: &RetrySlot,
    work: &Completion,
) -> bool {
    let Some(queue) = timers.store().queue() else {
        return false;
    };
    let retire = slot.matches(work.retry);
    let Ok(ttl) = slot.expires.compact_duration_from_now() else {
        return false;
    };
    if ttl.is_zero() {
        return false;
    }
    let stamp = match work.authority {
        Authority::State(stage) => Some((stage.as_uuid(), ttl)),
        Authority::Kafka => None,
    };
    let original = work.original;
    let change = match queue
        .recover(
            key,
            original.time,
            original.tag,
            work.successor.clone(),
            stamp,
        )
        .await
    {
        Ok(change) => change,
        Err(error) => {
            error!(%error, "Cannot match the deferred timer to the commit");
            return false;
        }
    };
    if retire && !change.drains() {
        error!("The original retry still owns a queue that cannot drain");
        return false;
    }
    if let Err(error) = queue.finish(change.covered_by(slot.expires)).await {
        error!(%error, "Cannot finish the deferred timer");
        return false;
    }
    if retire && let Err(error) = timers.retire_retry(key, work.retry).await {
        error!(%error, "Cannot retire the deferred retry");
        return false;
    }
    true
}
