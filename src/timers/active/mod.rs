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
//!
//! # Delivery invariant
//!
//! While a delivery runs, its slab row exists, so a crash before the commit
//! runs the event again. Only the commit of the delivery, or the retirement of
//! its committed event, deletes the row. A clear deletes the rows that its
//! [`Clear`] picks, and never the row of a running delivery.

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
pub(crate) use change::{Change, Clear, Insert, Outcome};
use entry::{Coordinates, Entry, Next, get_mut, get_or_insert, retain};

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
    /// Starts an insert of `trigger`. Returns the attempt to write, the rows
    /// that a clear deletes, and whether the timer held no attempt and no
    /// delivery. The entry stays from now to the end, so cleanup keeps the
    /// slab.
    pub(crate) fn start_insert(
        &mut self,
        mut trigger: Trigger,
        insert: Insert,
    ) -> (Trigger, Change, Clear, bool) {
        let (restore, clear) = match insert {
            Insert::Clear => self.clear(&trigger.key, trigger.timer_type, &[trigger.time]),
            Insert::Schedule | Insert::Repair => Default::default(),
        };
        let (created, entry) = get_or_insert(
            &mut self.entries,
            &trigger.key,
            trigger.time,
            trigger.timer_type,
        );
        let idle = entry.next.is_none() && entry.firing.is_none();
        if let Some(next) = &entry.next
            && !matches!(insert, Insert::Repair)
        {
            trigger.tag = next.trigger.tag;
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
        (trigger, change, clear, idle)
    }

    /// Starts the removal of the timer at `time`, and returns the change that
    /// deletes its row. A delivery that runs keeps its row: only its waiting
    /// attempt goes, and no change returns.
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
            entry.take_next(queue);
            return None;
        }
        Some(self.removal(key, time, timer_type))
    }

    /// Starts the removal of every timer of a key and type, except the
    /// timers at `kept`. Returns the change and the rows that it deletes. A
    /// running delivery outside `kept` loses only its waiting attempt.
    pub(crate) fn start_unschedule_all(
        &mut self,
        key: Key,
        timer_type: TimerType,
        kept: SmallVec<[CompactDateTime; 1]>,
    ) -> (Change, Clear) {
        let (restore, clear) = self.clear(&key, timer_type, &kept);
        let change = Change {
            key,
            timer_type,
            rows: Rows::RemoveAll(kept),
            restore,
        };
        (change, clear)
    }

    /// Starts the commit of the delivery of the attempt with `tag`. Returns
    /// the change that deletes its row, whose done end also ends the
    /// delivery. Returns `None` and ends the delivery at once when the timer
    /// was scheduled again during the delivery: the waiting attempt needs the
    /// row. A commit of an attempt whose delivery does not run changes nothing,
    /// so it never deletes a timer that it did not deliver.
    pub(crate) fn start_complete(&mut self, id: TriggerId, tag: i32) -> Option<Change> {
        let entry = get_mut(&mut self.entries, &id.key, id.time, id.timer_type)?;
        entry.firing.filter(|&firing| firing == tag)?;
        if entry.next.is_none() {
            return Some(self.removal(id.key, id.time, id.timer_type));
        }
        entry.firing = None;
        None
    }

    /// Aborts the delivery of the attempt with `tag`, or that attempt if it
    /// left the queue and never fired. The row stays, and a restart loads it.
    /// While a delivery of another attempt runs, the abort leaves memory as it
    /// is, so the commit of that delivery keeps the row.
    pub(crate) fn abort(&mut self, id: &TriggerId, tag: i32) {
        let Self { entries, queue } = self;
        let Some(entry) = get_mut(entries, &id.key, id.time, id.timer_type) else {
            return;
        };
        match entry.firing {
            Some(firing) if firing == tag => entry.firing = None,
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
                } => self.drop_rows(&key, timer_type, |time, entry| {
                    entry.replaced = true;
                    time != trigger.time
                }),
                Rows::Write { .. } => {}
                Rows::Remove { time: at, .. } => {
                    if let Some(entry) = get_mut(&mut self.entries, &key, *at, timer_type) {
                        entry.firing = None;
                    }
                    self.drop_rows(&key, timer_type, |time, _| time == *at);
                }
                Rows::RemoveAll(kept) => {
                    self.drop_rows(&key, timer_type, |time, _| !kept.contains(&time));
                }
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
        let due =
            entry.firing.is_none() && entry.next.as_ref().is_some_and(|next| next.delivered(tag));
        if due {
            entry.next = None;
            entry.firing = Some(tag);
        }
        due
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
        entry.replaced = false;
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

    /// Forgets the deleted rows of a key and type that `deleted` picks. It can
    /// also mark each entry. A running delivery keeps its entry.
    fn drop_rows(
        &mut self,
        key: &Key,
        timer_type: TimerType,
        deleted: impl Fn(CompactDateTime, &mut Entry) -> bool,
    ) {
        let Self { entries, queue } = self;
        retain(entries, key, |(time, ty, entry)| {
            let kept = *ty != timer_type || !deleted(*time, entry) || entry.firing.is_some();
            if !kept {
                entry.take_next(queue);
            }
            kept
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
        let entry = get_mut(entries, &key, time, timer_type);
        let replaced = entry.as_ref().is_some_and(|entry| entry.replaced);
        Change {
            restore: entry
                .and_then(|entry| entry.take_next(queue))
                .into_iter()
                .collect(),
            key,
            timer_type,
            rows: Rows::Remove { time, replaced },
        }
    }

    /// Starts a clear of the timers of a key and type, except the timers at
    /// `kept`. Takes their waiting attempts, and returns them with the rows
    /// that the clear deletes.
    fn clear(
        &mut self,
        key: &Key,
        timer_type: TimerType,
        kept: &[CompactDateTime],
    ) -> (SmallVec<[Trigger; 1]>, Clear) {
        let Self { entries, queue } = self;
        let mut taken = SmallVec::new();
        let mut clear = Clear {
            spared: kept.iter().copied().collect(),
            held: SmallVec::new(),
        };
        let entries = entries.get_mut(key).into_iter().flatten();
        for (time, _, entry) in entries.filter(|(_, ty, _)| *ty == timer_type) {
            if !kept.contains(time) {
                taken.extend(entry.take_next(queue));
            }
            if entry.firing.is_some() {
                clear.spared.push(*time);
            } else {
                clear.held.push(*time);
            }
        }
        (taken, clear)
    }
}

#[cfg(test)]
mod tests;
