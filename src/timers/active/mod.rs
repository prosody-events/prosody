//! The timers that the scheduler holds in memory.
//!
//! [`Timers`] belongs to the scheduler actor alone. It keeps an entry for each
//! coordinate (key, time and timer type) that a load read or an operation
//! changes, and the delay queue of the attempts that wait to fire.
//!
//! # Operations
//!
//! An operation that changes a row starts in the actor, changes the row
//! outside it, and then ends in the actor. Its [`Change`] carries what the end
//! needs. The actor runs one operation at a time on each key and timer type.
//! Between a start and its end, only slab loads and the delay queue change the
//! entries of that key and type.
//!
//! # Durable row invariant
//!
//! Every row that may exist in an owned slab has an entry, so cleanup keeps the
//! slab and a restart loads the row. An operation keeps an entry for its
//! coordinate from its start to its end. When the result of a row change is
//! unknown, the end keeps memory for the row as if it exists.

use crate::Key;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::slab::{Slab, SlabId};
use crate::timers::{TimerType, Trigger, TriggerId};
use ahash::HashMap;
use smallvec::SmallVec;
use std::collections::BTreeSet;
use std::future::poll_fn;
use std::task::{Context, Poll, ready};
use tokio_util::time::DelayQueue;

mod change;
mod entry;

use change::Rows;
pub(crate) use change::{Change, Insert, Outcome, Spared};
use entry::{Coordinates, Delivery, Entry, Next, Row, get_mut, get_or_insert, retain};

/// The scheduler can account for a timer even after it leaves the delay queue.
#[derive(Debug)]
pub(crate) enum SlabRow {
    Absent,
    Waiting(Trigger),
    Unknown,
}

/// The in-memory timers of one partition.
#[derive(Debug, Default)]
pub(crate) struct Timers {
    entries: HashMap<Key, Coordinates>,
    queue: DelayQueue<Trigger>,
}

/// How memory lists the time of a timer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Listed {
    /// An attempt waits to fire, and no delivery runs.
    Waits,
    /// A delivery runs. `again` tells whether an attempt also waits. Only
    /// tests read `again`: they compare it with their models.
    Firing { again: bool },
}

/// Point-in-time counts of active timers for metrics reporting.
#[derive(Clone, Copy, Debug, Default)]
pub struct TimerSnapshot {
    /// Timers in any state in the loaded scheduling window.
    pub active: u32,
    /// Timers whose delivery runs.
    pub in_flight: u32,
    /// Timers whose `fire_time <= now` (any state).
    pub overdue: u32,
    /// Age in seconds of the oldest overdue timer; 0 when none.
    pub oldest_overdue_secs: u32,
}

impl Timers {
    /// Starts an insert of `trigger`. Returns the attempt to write, and
    /// whether the timer held no attempt and no delivery. The entry stays from
    /// now to the end, so cleanup keeps the slab.
    pub(crate) fn start_insert(
        &mut self,
        mut trigger: Trigger,
        insert: Insert,
    ) -> (Trigger, Change, bool) {
        let restore = match insert {
            Insert::Clear => self.take_all(&trigger.key, trigger.timer_type, |time| {
                time != trigger.time
            }),
            Insert::Replace(old) => {
                self.take_all(&trigger.key, trigger.timer_type, |time| time == old)
            }
            Insert::Schedule | Insert::Repair => SmallVec::new(),
        };
        let (created, entry) = get_or_insert(
            &mut self.entries,
            &trigger.key,
            trigger.time,
            trigger.timer_type,
        );
        let idle = entry.next.is_none() && entry.firing.is_none();
        if matches!(insert, Insert::Schedule | Insert::Clear) {
            if let Some(next) = &entry.next {
                trigger.tag = next.trigger.tag;
            } else if entry
                .firing
                .as_ref()
                .is_some_and(|active| active.tag == trigger.tag)
            {
                // A transfer uses the tag to distinguish a repeat from a
                // successor.
                trigger.tag ^= 1_i32;
            }
        }
        let change = Change {
            key: trigger.key.clone(),
            timer_type: trigger.timer_type,
            rows: Rows::Write {
                trigger: trigger.clone(),
                insert,
                created,
            },
            restore,
        };
        (trigger, change, idle)
    }

    /// Cancel a waiting attempt. Keep a running delivery until settlement.
    pub(crate) fn start_unschedule(
        &mut self,
        key: Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Option<Change> {
        let Self { entries, queue } = self;
        if let Some(entry) = get_mut(entries, &key, time, timer_type)
            && entry.firing.is_some()
        {
            let next = entry.take_next(queue)?;
            let original = entry.firing.as_ref()?.original(&next)?;
            return Some(Change {
                key,
                timer_type,
                rows: Rows::Reinstate(original),
                restore: SmallVec::from_buf([next]),
            });
        }
        Some(self.removal(key, time, timer_type))
    }

    /// Clear all other times. Keep each running delivery outside `kept`
    /// and cancel its waiting attempt.
    pub(crate) fn start_unschedule_all(
        &mut self,
        key: Key,
        timer_type: TimerType,
        kept: SmallVec<[CompactDateTime; 1]>,
    ) -> (Change, Spared) {
        let mut spared = Spared {
            times: kept.clone(),
            originals: SmallVec::new(),
        };
        for &(time, ty, ref entry) in self.entries.get(&key).into_iter().flatten() {
            if ty == timer_type
                && let Some(delivery) = &entry.firing
                && !kept.contains(&time)
            {
                spared.times.push(time);
                if let Some(next) = &entry.next {
                    spared.originals.extend(delivery.original(&next.trigger));
                }
            }
        }
        let change = Change {
            restore: self.take_all(&key, timer_type, |time| !kept.contains(&time)),
            key,
            timer_type,
            rows: Rows::RemoveAll(kept),
        };
        (change, spared)
    }

    /// Commit only the delivery with this tag. A replacement keeps its row.
    /// If a clear deleted the row, the delivery can end without a write.
    pub(crate) fn start_complete(&mut self, id: TriggerId, tag: i32) -> Option<Change> {
        let entry = get_mut(&mut self.entries, &id.key, id.time, id.timer_type)?;
        let delivery = entry
            .firing
            .as_ref()
            .filter(|delivery| delivery.tag == tag)?;
        if entry.next.is_none() && delivery.row == Row::Stored {
            return Some(self.removal(id.key, id.time, id.timer_type));
        }
        entry.firing = None;
        self.forget(&id.key, id.time, id.timer_type);
        None
    }

    /// Aborts the delivery of the attempt with `tag`, or that attempt if it
    /// left the queue and never fired. The row stays, and a restart loads it.
    /// A delivery whose row a clear deleted leaves nothing. While a delivery
    /// of another attempt runs, the abort leaves memory as it is, so the
    /// commit of that delivery keeps the row.
    pub(crate) fn abort(&mut self, id: &TriggerId, tag: i32) {
        let Self { entries, queue } = self;
        let Some(entry) = get_mut(entries, &id.key, id.time, id.timer_type) else {
            return;
        };
        match &entry.firing {
            Some(delivery) if delivery.tag == tag => {
                let row = delivery.row;
                entry.firing = None;
                if row == Row::Deleted {
                    self.forget(&id.key, id.time, id.timer_type);
                }
            }
            Some(_) => {}
            None => {
                if entry.next.as_ref().is_some_and(|next| next.delivered(tag)) {
                    entry.take_next(queue);
                }
            }
        }
    }

    /// Ends an operation. `owned` tells whether the actor owns the slab that
    /// holds a time.
    pub(crate) fn end(
        &mut self,
        change: Change,
        outcome: Outcome,
        owned: impl Fn(CompactDateTime) -> bool,
    ) {
        let Change {
            key,
            timer_type,
            rows,
            restore,
        } = change;
        if outcome == Outcome::Done {
            match &rows {
                Rows::Write {
                    trigger,
                    insert: Insert::Clear,
                    ..
                } => self.drop_rows(&key, timer_type, |time, _| time != trigger.time),
                Rows::Write {
                    insert: Insert::Replace(old),
                    ..
                } => self.drop_rows(&key, timer_type, |time, _| time == *old),
                Rows::Write { .. } | Rows::Reinstate(_) => {}
                Rows::Remove(at) => {
                    if let Some(entry) = get_mut(&mut self.entries, &key, *at, timer_type) {
                        entry.firing = None;
                    }
                    self.drop_rows(&key, timer_type, |time, _| time == *at);
                }
                Rows::RemoveAll(kept) => self.drop_rows(&key, timer_type, |time, entry| {
                    entry.firing.is_none() && !kept.contains(&time)
                }),
            }
        } else {
            for trigger in restore {
                self.restore(trigger);
            }
        }
        if let Rows::Write {
            trigger, created, ..
        } = rows
        {
            if outcome == Outcome::Unchanged {
                if created {
                    self.forget(&key, trigger.time, timer_type);
                }
            } else {
                let owned = owned(trigger.time);
                self.queue(trigger, owned);
            }
        }
    }

    /// Starts the delivery of an attempt that left the queue, if it is still
    /// the attempt that fires next and no delivery of the timer runs.
    pub(crate) fn fire(&mut self, id: &TriggerId, tag: i32) -> bool {
        let Some(entry) = get_mut(&mut self.entries, &id.key, id.time, id.timer_type) else {
            return false;
        };
        if entry.firing.is_none()
            && let Some(next) = entry.next.take_if(|next| next.delivered(tag))
        {
            entry.firing = Some(Delivery {
                tag,
                row: Row::Stored,
                trace: next.trigger.trace.load_full(),
            });
            return true;
        }
        false
    }

    /// Adds a trigger that a slab load read. An entry with an attempt or a
    /// delivery stays as it is, because the operations that made it know more
    /// than the load. An empty entry stands for a row change in progress, so
    /// the load fills it.
    pub(crate) fn load(&mut self, trigger: Trigger) {
        let Self { entries, queue } = self;
        let (_, entry) = get_or_insert(entries, &trigger.key, trigger.time, trigger.timer_type);
        if entry.next.is_none() && entry.firing.is_none() {
            entry.next = Some(Next::queue(queue, trigger));
        }
    }

    /// Waits for the next attempt whose time came, and takes it from the
    /// queue. Returns `None` when the queue is empty.
    pub(crate) async fn next(&mut self) -> Option<Trigger> {
        poll_fn(|cx| self.poll_expired(cx)).await
    }

    fn poll_expired(&mut self, cx: &mut Context<'_>) -> Poll<Option<Trigger>> {
        let Some(expired) = ready!(self.queue.poll_expired(cx)) else {
            return Poll::Ready(None);
        };
        let trigger = expired.into_inner();
        if let Some(next) = get_mut(
            &mut self.entries,
            &trigger.key,
            trigger.time,
            trigger.timer_type,
        )
        .and_then(|entry| entry.next.as_mut())
        {
            next.queued = None;
        }
        Poll::Ready(Some(trigger))
    }

    /// An empty entry still protects a possible row after an abort.
    pub(crate) fn slab_row(&mut self, id: &TriggerId, owned: bool) -> SlabRow {
        match get_mut(&mut self.entries, &id.key, id.time, id.timer_type) {
            Some(entry) => entry.next.as_ref().map_or(SlabRow::Unknown, |next| {
                SlabRow::Waiting(next.trigger.clone())
            }),
            None if owned => SlabRow::Absent,
            None => SlabRow::Unknown,
        }
    }

    /// Lists the times of `key` that memory decides: the ones with a waiting
    /// attempt, and the ones that fire with no attempt waiting.
    pub(crate) fn list(
        &self,
        key: &Key,
        timer_type: TimerType,
    ) -> SmallVec<[(CompactDateTime, Listed); 2]> {
        self.entries
            .get(key)
            .into_iter()
            .flatten()
            .filter(|&&(_, ty, _)| ty == timer_type)
            .filter_map(|&(time, _, ref entry)| {
                match (entry.next.is_some(), entry.firing.is_some()) {
                    (true, false) => Some((time, Listed::Waits)),
                    (again, true) => Some((time, Listed::Firing { again })),
                    (false, false) => None,
                }
            })
            .collect()
    }

    /// The slabs that hold an entry. Cleanup keeps them.
    pub(crate) fn slabs(&self, slab_size: CompactDuration) -> BTreeSet<SlabId> {
        self.entries
            .values()
            .flatten()
            .map(|&(time, ..)| Slab::from_time(slab_size, time).id())
            .collect()
    }

    /// Computes a point-in-time [`TimerSnapshot`]. Saturating arithmetic
    /// prevents wrapping under pathological loads. The scan of every entry
    /// costs less than counters that each change keeps current, because a
    /// metrics tick is rare.
    pub(crate) fn snapshot(&self, now: CompactDateTime) -> TimerSnapshot {
        let mut s = TimerSnapshot::default();
        for &(time, _, ref entry) in self.entries.values().flatten() {
            s.active = s.active.saturating_add(1);
            if entry.firing.is_some() {
                s.in_flight = s.in_flight.saturating_add(1);
            }
            if time <= now {
                s.overdue = s.overdue.saturating_add(1);
                let age = now.epoch_seconds().saturating_sub(time.epoch_seconds());
                s.oldest_overdue_secs = s.oldest_overdue_secs.max(age);
            }
        }
        s
    }

    /// Queues the attempt that an insert wrote. In an unowned slab, an entry
    /// that holds nothing else goes instead, and a load reads the row later.
    fn queue(&mut self, trigger: Trigger, owned: bool) {
        let Self { entries, queue } = self;
        let (_, entry) = get_or_insert(entries, &trigger.key, trigger.time, trigger.timer_type);
        if let Some(delivery) = &mut entry.firing {
            delivery.row = Row::Stored;
        }
        match &entry.next {
            None if !owned && entry.firing.is_none() => {
                self.forget(&trigger.key, trigger.time, trigger.timer_type);
            }
            Some(next) if next.trigger.tag == trigger.tag => {
                next.trigger.adopt_trace_from(&trigger);
            }
            _ => {
                entry.take_next(queue);
                entry.next = Some(Next::queue(queue, trigger));
            }
        }
    }

    /// Puts back an attempt that a removal took, unless another one waits.
    fn restore(&mut self, trigger: Trigger) {
        let Self { entries, queue } = self;
        let (_, entry) = get_or_insert(entries, &trigger.key, trigger.time, trigger.timer_type);
        if entry.next.is_none() {
            entry.next = Some(Next::queue(queue, trigger));
        }
    }

    /// Forgets the deleted rows of a key and type that `deleted` picks. A
    /// running delivery keeps its entry.
    fn drop_rows(
        &mut self,
        key: &Key,
        timer_type: TimerType,
        deleted: impl Fn(CompactDateTime, &Entry) -> bool,
    ) {
        let Self { entries, queue } = self;
        retain(entries, key, |(time, ty, entry)| {
            *ty != timer_type || !deleted(*time, entry) || entry.drop_row(queue)
        });
    }

    /// Removes an entry that holds no attempt and no delivery.
    fn forget(&mut self, key: &Key, time: CompactDateTime, timer_type: TimerType) {
        retain(&mut self.entries, key, |(t, ty, entry)| {
            (*t, *ty) != (time, timer_type) || entry.next.is_some() || entry.firing.is_some()
        });
    }

    /// Starts the removal of the timer at `time`: takes its waiting attempt,
    /// and returns the change that deletes its row.
    fn removal(&mut self, key: Key, time: CompactDateTime, timer_type: TimerType) -> Change {
        let Self { entries, queue } = self;
        let restore = get_mut(entries, &key, time, timer_type)
            .and_then(|entry| entry.take_next(queue))
            .into_iter()
            .collect();
        Change {
            key,
            timer_type,
            rows: Rows::Remove(time),
            restore,
        }
    }

    /// Takes the waiting attempts of a key and type at the times that `pick`
    /// picks.
    fn take_all(
        &mut self,
        key: &Key,
        timer_type: TimerType,
        pick: impl Fn(CompactDateTime) -> bool,
    ) -> SmallVec<[Trigger; 1]> {
        let Self { entries, queue } = self;
        entries
            .get_mut(key)
            .into_iter()
            .flatten()
            .filter(|&&mut (time, ty, _)| ty == timer_type && pick(time))
            .filter_map(|(.., entry)| entry.take_next(queue))
            .collect()
    }
}

#[cfg(test)]
mod tests;
