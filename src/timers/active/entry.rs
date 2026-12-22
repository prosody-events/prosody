//! The entry that memory holds for one coordinate, and its place in the delay
//! queue.

use crate::Key;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger, TriggerTrace};
use ahash::HashMap;
use arc_swap::ArcSwap;
use smallvec::SmallVec;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::time::{DelayQueue, delay_queue};

/// The entries of one key, by time and timer type. A key almost always has
/// one entry, so it stays inline.
pub(super) type Coordinates = SmallVec<[(CompactDateTime, TimerType, Entry); 1]>;

/// What memory holds for one coordinate.
///
/// An entry without an attempt and without a delivery fires nothing. It stands
/// for a row that may exist: an aborted delivery, or a row change in progress.
#[derive(Debug, Default)]
pub(super) struct Entry {
    /// The attempt that fires next.
    pub(super) next: Option<Next>,
    /// The delivery of this coordinate that a handler runs.
    pub(super) firing: Option<Delivery>,
}

/// A delivery that a handler runs.
#[derive(Debug)]
pub(super) struct Delivery {
    /// The tag of the attempt that the delivery runs. Only an abort with this
    /// tag ends it.
    pub(super) tag: i32,
    pub(super) row: Row,
    /// Save the schedule before dispatch replaces its trace.
    pub(super) trace: Arc<TriggerTrace>,
}

/// The row of a coordinate while its delivery runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Row {
    /// The row may exist.
    Stored,
    /// A clear deleted the row, and no write followed. The delivery has no
    /// row to keep or to delete.
    Deleted,
}

/// An attempt that fires next.
#[derive(Debug)]
pub(super) struct Next {
    /// The attempt. It shares its trace with its queue item.
    pub(super) trigger: Trigger,
    /// The queue item, or `None` after the attempt left the queue. A `Some`
    /// key is always in the queue, because only [`Timers`](super::Timers)
    /// removes items.
    pub(super) queued: Option<delay_queue::Key>,
}

impl Delivery {
    /// A cancelled successor must leave the original tag in both indexes.
    /// Otherwise a restart can transfer the cancelled tag to the defer queue.
    pub(super) fn original(&self, successor: &Trigger) -> Option<Trigger> {
        successor.timer_type.is_application().then(|| Trigger {
            tag: self.tag,
            trace: Arc::new(ArcSwap::new(self.trace.clone())),
            key: successor.key.clone(),
            time: successor.time,
            timer_type: successor.timer_type,
        })
    }
}

impl Entry {
    /// Takes the waiting attempt out of the queue.
    pub(super) fn take_next(&mut self, queue: &mut DelayQueue<Trigger>) -> Option<Trigger> {
        self.next.take().map(|next| next.dequeue(queue))
    }

    /// Forgets the row of this coordinate. Returns whether the entry stays: a
    /// running delivery stays, with its row marked deleted.
    pub(super) fn drop_row(&mut self, queue: &mut DelayQueue<Trigger>) -> bool {
        self.take_next(queue);
        self.firing
            .as_mut()
            .map(|delivery| delivery.row = Row::Deleted)
            .is_some()
    }
}

impl Next {
    /// Puts `trigger` in the queue until its time.
    pub(super) fn queue(queue: &mut DelayQueue<Trigger>, trigger: Trigger) -> Self {
        let delay = trigger.time.duration_from_now().unwrap_or(Duration::ZERO);
        let queued = Some(queue.insert(trigger.clone(), delay));
        Self { trigger, queued }
    }

    /// Takes the attempt out of the queue.
    fn dequeue(self, queue: &mut DelayQueue<Trigger>) -> Trigger {
        if let Some(key) = self.queued {
            queue.try_remove(&key);
        }
        self.trigger
    }

    /// Whether this attempt left the queue with `tag`.
    pub(super) fn delivered(&self, tag: i32) -> bool {
        self.queued.is_none() && self.trigger.tag == tag
    }
}

pub(super) fn get_mut<'a>(
    entries: &'a mut HashMap<Key, Coordinates>,
    key: &Key,
    time: CompactDateTime,
    timer_type: TimerType,
) -> Option<&'a mut Entry> {
    entries
        .get_mut(key)?
        .iter_mut()
        .find(|(t, ty, _)| (*t, *ty) == (time, timer_type))
        .map(|(_, _, entry)| entry)
}

/// Keeps the entries of `key` that `keep` picks. A key with no entry left
/// goes.
pub(super) fn retain(
    entries: &mut HashMap<Key, Coordinates>,
    key: &Key,
    keep: impl FnMut(&mut (CompactDateTime, TimerType, Entry)) -> bool,
) {
    if let Some(coordinates) = entries.get_mut(key) {
        coordinates.retain(keep);
        if coordinates.is_empty() {
            entries.remove(key);
        }
    }
}

/// Returns the entry of a coordinate, and whether this call made it. It clones
/// the key on every call: a refcount bump costs less than the second hash of a
/// lookup first.
pub(super) fn get_or_insert<'a>(
    entries: &'a mut HashMap<Key, Coordinates>,
    key: &Key,
    time: CompactDateTime,
    timer_type: TimerType,
) -> (bool, &'a mut Entry) {
    let coordinates = entries.entry(key.clone()).or_default();
    let found = coordinates
        .iter()
        .position(|&(t, ty, _)| (t, ty) == (time, timer_type));
    let index = found.unwrap_or_else(|| {
        coordinates.push((time, timer_type, Entry::default()));
        coordinates.len() - 1
    });
    (found.is_none(), &mut coordinates[index].2)
}
