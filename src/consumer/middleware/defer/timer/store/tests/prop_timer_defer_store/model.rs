//! A reference queue keeps the tag of each delivery and a shared retry count.

use super::{TestKeyComponents, TimerDeferOperation};
use crate::Key;
use crate::timers::datetime::CompactDateTime;
use ahash::HashMap;
use std::collections::BTreeMap;

/// The model drops the key when the last timer leaves the queue.
#[derive(Clone, Debug, Default)]
pub struct TimerDeferModel {
    keys: HashMap<Key, (BTreeMap<CompactDateTime, i32>, u32)>,
}

impl TimerDeferModel {
    pub(crate) fn apply(&mut self, op: &TimerDeferOperation, keys: &[TestKeyComponents]) {
        let key = &keys[op.key_index()].key;
        match op {
            TimerDeferOperation::GetNext(_) | TimerDeferOperation::IsDeferred(_) => {}
            TimerDeferOperation::DeferAdditional { time, tag, .. } => {
                let (rows, _) = self.keys.entry(key.clone()).or_default();
                rows.entry(*time).or_insert(*tag);
            }
            TimerDeferOperation::DeferFirst { time, tag, .. }
            | TimerDeferOperation::Append { time, tag, .. } => {
                let (rows, count) = self.keys.entry(key.clone()).or_default();
                rows.insert(*time, *tag);
                if matches!(op, TimerDeferOperation::DeferFirst { .. }) {
                    *count = 0;
                }
            }
            TimerDeferOperation::CompleteRetrySuccess { time, .. }
            | TimerDeferOperation::Remove { time, .. } => {
                if let Some((rows, count)) = self.keys.get_mut(key) {
                    if rows.remove(time).is_some()
                        && matches!(op, TimerDeferOperation::CompleteRetrySuccess { .. })
                    {
                        *count = 0;
                    }
                    if rows.is_empty() {
                        self.keys.remove(key);
                    }
                }
            }
            TimerDeferOperation::IncrementRetryCount {
                current_retry_count,
                ..
            } => {
                if let Some((_, count)) = self.keys.get_mut(key) {
                    *count = current_retry_count.saturating_add(1);
                }
            }
            TimerDeferOperation::SetRetryCount { retry_count, .. } => {
                if let Some((_, count)) = self.keys.get_mut(key) {
                    *count = *retry_count;
                }
            }
            TimerDeferOperation::DeleteKey(_) => {
                self.keys.remove(key);
            }
            TimerDeferOperation::SeedLegacy {
                clustering_times,
                retry_count,
                ..
            } => {
                let rows = clustering_times.iter().map(|&time| (time, 0_i32)).collect();
                self.keys
                    .insert(key.clone(), (rows, retry_count.unwrap_or_default()));
            }
        }
    }

    pub(crate) fn get_next(&self, key: &Key) -> Option<(CompactDateTime, i32, u32)> {
        let (rows, count) = self.keys.get(key)?;
        let (&time, &tag) = rows.first_key_value()?;
        Some((time, tag, *count))
    }

    pub(super) fn tag(&self, key: &Key, time: CompactDateTime) -> Option<i32> {
        self.keys.get(key)?.0.get(&time).copied()
    }

    pub(crate) fn has_no_state(&self, key: &Key) -> bool {
        !self.keys.contains_key(key)
    }
}
