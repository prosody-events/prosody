//! The memory store changes a retry under one guard per partition.

use super::InMemoryTriggerStore;
use crate::Key;
use crate::timers::retry::RetrySlot;
use crate::timers::slab::Slab;
use crate::timers::{CompactDateTime, TimerType};

const RETRY: TimerType = TimerType::DeferredTimer;

pub(super) async fn read(store: &InMemoryTriggerStore, key: &Key) -> Option<RetrySlot> {
    let entry = store
        .inner
        .key_triggers
        .get_async(&(store.segment.id, key.clone()))
        .await?;
    let (_, (trigger, completion)) = entry
        .range((RETRY, CompactDateTime::MIN)..=(RETRY, CompactDateTime::MAX))
        .next()?;
    Some(RetrySlot {
        trigger: trigger.clone(),
        completion: completion.clone(),
        expires: CompactDateTime::MAX,
    })
}

pub(super) async fn write(store: &InMemoryTriggerStore, slot: &RetrySlot) {
    let trigger = &slot.trigger;
    let mut entry = store
        .inner
        .key_triggers
        .entry_async((store.segment.id, trigger.key.clone()))
        .await
        .or_default();
    let rows = entry.get_mut();
    rows.retain(|(ty, _), _| *ty != RETRY);
    rows.insert(
        (RETRY, trigger.time),
        (trigger.clone(), slot.completion.clone()),
    );
}

pub(super) async fn move_slab(
    store: &InMemoryTriggerStore,
    slot: &RetrySlot,
    slab: Slab,
    old: Option<CompactDateTime>,
) {
    let trigger = &slot.trigger;
    let mut entry = store
        .inner
        .slab_triggers
        .entry_async((store.segment.id, slab.size(), slab.id()))
        .await
        .or_default();
    let rows = entry.get_mut();
    if let Some(time) = old {
        rows.remove(&(RETRY, trigger.key.clone(), time));
    }
    rows.insert((RETRY, trigger.key.clone(), trigger.time), trigger.clone());
}
