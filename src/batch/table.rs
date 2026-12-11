//! The object tables of one subscription, and the rows that attempts claim.

use super::gate::AccessLocks;
use super::merge::Merger;
use super::{Batch, Entry, Limit};
use crate::error::{RetryAlert, log_at};
use arc_swap::ArcSwap;
use parking_lot::Mutex as SyncMutex;
use smallvec::SmallVec;
use std::mem::take;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::{Mutex, Notify};

/// The batch registration of one subscription: its free rows.
///
/// A row holds one slot for each definition. An attempt that can use batch
/// objects claims one row for its handler call and its phases, and returns it
/// when the attempt ends. A row never outlives its attempt, and a free row
/// holds no object.
///
/// The row count is the number of attempts that can hold a dispatch permit at
/// one time. That is `max_uncommitted` messages, and as many timers of each
/// timer type. A claim waits only when the row count is too small. The wait
/// ends when another attempt of the subscription ends, which needs no permit.
///
/// The subscription also counts the free group capacity of its mergers. The
/// members of all its mergers, including those in a group, never exceed the
/// group capacity.
pub struct BatchRegistration {
    rows: usize,
    free: SyncMutex<Vec<usize>>,
    freed: Notify,
    reentered: RetryAlert,
    /// The group capacity of the subscription's mergers.
    capacity: usize,
    /// The group capacity that no member holds.
    unused: AtomicUsize,
}

/// One claimed row. Its drop returns the row to the subscription.
pub struct Row {
    subscription: Arc<BatchRegistration>,
    /// The row's position in each table of its subscription.
    pub(super) index: usize,
}

/// The row of an open attempt, and the definitions that the attempt used.
/// Only the gate makes it, from the row that the attempt holds, so the row
/// stays claimed while a serve or the end uses it.
#[derive(Clone, Copy)]
pub struct Used {
    row: usize,
    mask: u8,
}

/// The slots of one definition: one slot for each row of its subscription.
///
/// Each slot holds the objects of one attempt, and only the attempt that
/// claimed its row reaches them. Each definition therefore has at most one
/// current object for each attempt. `K` is the definition's kind, which holds
/// its factory.
pub struct Table<K, B> {
    kind: K,
    /// The name of the batch in errors, logs, and spans.
    name: Arc<str>,
    subscription: Arc<BatchRegistration>,
    bit: u8,
    slots: Box<[ArcSwap<Slot<B>>]>,
    limit: Limit<B>,
    /// The merger of a definition whose objects flush in groups.
    merger: Option<Arc<Merger<B>>>,
}

/// One slot: the objects of one definition for one attempt.
///
/// Lock `access` before the session gate and before `objects`, and lock the
/// gate mutex only after both. Hold `objects` only to move an object, or for
/// one sync closure. Never hold it across an await.
pub struct Slot<B> {
    /// An async access holds it while its closure runs. A commit holds it
    /// from before the session gate until its serve takes the current
    /// object. The end of an attempt holds it while it takes the object. A
    /// typed object is out of the slot only while an async access holds it.
    pub(super) access: Arc<Mutex<()>>,
    pub(super) objects: SyncMutex<Objects<B>>,
}

/// The objects of one definition in one attempt. The end of the attempt, or
/// the clear of the row, empties them.
pub struct Objects<B> {
    /// The object that accesses use. A commit and the end take it out.
    pub(super) current: Option<B>,
    /// The calls of the run that had returned when the factory made
    /// `current`. Zero outside a run.
    pub(super) made_at: usize,
    /// The objects that a commit flushed.
    retired: Retired<B>,
}

/// Objects whose flush returned `Ok`. They wait for `post_flush` after the
/// source commits, and Prosody never aborts them. Only
/// [`Entry::retire`](super::Entry) adds an object, from a flushed entry. The
/// commits of the attempt bound the list.
pub struct Retired<B>(pub(super) SmallVec<[B; 1]>);

impl BatchRegistration {
    /// A subscription with `rows` free rows and a group capacity of
    /// `capacity`.
    pub(crate) fn new(rows: usize, capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            rows,
            free: SyncMutex::new((0..rows).collect()),
            freed: Notify::new(),
            reentered: RetryAlert::default(),
            capacity,
            unused: AtomicUsize::new(capacity),
        })
    }

    /// The group capacity of the subscription's mergers.
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    /// The group capacity that no member holds.
    pub(crate) fn unused(&self) -> usize {
        self.unused.load(Ordering::Relaxed)
    }

    /// Takes one unit of group capacity for a member. Returns `false` when
    /// none is free. The count publishes no data: each member write is under
    /// the member mutex.
    pub(crate) fn reserve(&self) -> bool {
        self.unused
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |free| {
                free.checked_sub(1)
            })
            .is_ok()
    }

    /// Gives one unit of group capacity back.
    pub(crate) fn release(&self) {
        self.unused.fetch_add(1, Ordering::Relaxed);
    }

    /// Claims a free row. Waits for one when every row is in use.
    pub(crate) async fn claim(self: &Arc<Self>) -> Row {
        loop {
            let mut freed = pin!(self.freed.notified());
            freed.as_mut().enable();
            if let Some(index) = self.free.lock().pop() {
                return Row {
                    subscription: Arc::clone(self),
                    index,
                };
            }
            freed.await;
        }
    }

    /// Logs a refused access of `batch` inside an access of the same batch.
    /// The first one logs at error, and each later one at warn.
    pub(super) fn reentered(&self, batch: &str) {
        log_at!(
            self.reentered.once(),
            batch,
            "A batch access ran inside an access of the same batch, so it would wait for itself. \
             The access failed. When the handler returns the error, Prosody retries the event. \
             End each access before the next access of the same batch, and before a commit."
        );
    }
}

impl Row {
    /// Whether this row belongs to `subscription`.
    pub(crate) fn is_of(&self, subscription: &Arc<BatchRegistration>) -> bool {
        Arc::ptr_eq(&self.subscription, subscription)
    }

    /// The row with the definitions in `mask`.
    pub(super) fn used(&self, mask: u8) -> Used {
        Used {
            row: self.index,
            mask,
        }
    }
}

impl Drop for Row {
    fn drop(&mut self) {
        self.subscription.free.lock().push(self.index);
        self.subscription.freed.notify_one();
    }
}

impl Used {
    /// Whether the attempt used the definition at `bit`.
    fn has(self, bit: u8) -> bool {
        self.mask & (1 << bit) != 0
    }
}

impl<K, B: Batch> Table<K, B> {
    /// An empty table of `kind`, named `name`, at position `bit` of its
    /// subscription's definitions, with its `limit`, and its `merger` if it
    /// has one.
    pub(crate) fn new(
        kind: K,
        name: Arc<str>,
        subscription: &Arc<BatchRegistration>,
        bit: u8,
        limit: Limit<B>,
        merger: Option<Arc<Merger<B>>>,
    ) -> Self {
        Self {
            kind,
            name,
            subscription: Arc::clone(subscription),
            bit,
            slots: (0..subscription.rows).map(|_| ArcSwap::default()).collect(),
            limit,
            merger,
        }
    }

    /// The kind of the definition, which holds its factory.
    pub(crate) fn kind(&self) -> &K {
        &self.kind
    }

    /// The name of the batch in errors, logs, and spans.
    pub(crate) fn name(&self) -> &Arc<str> {
        &self.name
    }

    /// The limits of the definition.
    pub(crate) fn limit(&self) -> Limit<B> {
        self.limit
    }

    /// The subscription of the table.
    pub(crate) fn subscription(&self) -> &Arc<BatchRegistration> {
        &self.subscription
    }

    /// The definition's bit in the used mask of an attempt.
    pub(crate) fn bit(&self) -> u8 {
        self.bit
    }

    /// The table, when the attempt of `used` used it.
    pub(crate) fn used(&self, used: Used) -> Option<&Self> {
        used.has(self.bit).then_some(self)
    }

    /// Takes the current object out of the slot of `used`. `None` for a slot
    /// without one. The caller holds the access locks of the attempt: the
    /// serve of a commit holds those of the commit, and the end of the
    /// attempt its own. So no async access holds the object.
    pub(crate) fn take(&self, used: Used) -> Option<Entry<B>> {
        let slot = self.slots[used.row].load_full();
        let (object, made_at) = {
            let mut objects = slot.objects.lock();
            (objects.current.take()?, objects.made_at)
        };
        let (merger, limit) = (self.merger.clone(), self.limit);
        Some(Entry::new(
            Arc::clone(&slot),
            Arc::clone(&self.name),
            object,
            made_at,
            merger,
            limit,
        ))
    }

    /// Takes the objects that the commits of the attempt of `used` retired.
    pub(crate) fn retired(&self, used: Used) -> Retired<B> {
        take(&mut self.slots[used.row].load().objects.lock().retired)
    }

    /// Whether the current object of `used` is at a limit after `calls` calls
    /// of a run.
    pub(crate) async fn at_limit(&self, used: Used, calls: usize) -> bool {
        let load = {
            let slot = self.slots[used.row].load();
            let objects = slot.objects.lock();
            let messages = calls.saturating_sub(objects.made_at);
            let load = objects.current.as_ref();
            load.map(|batch| self.limit.load(batch, messages))
        };
        match load {
            Some(load) => self.limit.reached(load.await),
            None => false,
        }
    }

    /// Empties the slot of `used`, and drops its objects. A slot whose object
    /// an async access still holds is replaced by an empty one. The object
    /// then drops when that access ends.
    pub(crate) fn clear(&self, used: Used) {
        let slot = &self.slots[used.row];
        let current = slot.load_full();
        let Ok(_access) = current.access.try_lock() else {
            slot.store(Arc::default());
            return;
        };
        let objects = take(&mut *current.objects.lock());
        drop(objects);
    }

    /// The current slot in `row`. `row` is a row of the table's subscription.
    pub(super) fn slot(&self, row: &Row) -> Arc<Slot<B>> {
        self.slots[row.index].load_full()
    }

    /// Records the access lock of the slot in `row` in `locks`.
    pub(crate) fn lock(&self, row: &Row, locks: &mut AccessLocks) {
        locks.set(self.bit, &self.slots[row.index].load().access, &self.name);
    }
}

impl<B> Objects<B> {
    /// The current object, made by `make` when the slot has none. `calls` is
    /// the number of calls of the run that have returned.
    pub(super) fn current_or(&mut self, calls: usize, make: impl FnOnce() -> B) -> &mut B {
        if self.current.is_none() {
            self.made_at = calls;
        }
        self.current.get_or_insert_with(make)
    }

    /// Adds `batch`, whose flush returned `Ok`, to the retired objects.
    pub(super) fn retire(&mut self, batch: B) {
        self.retired.0.push(batch);
    }
}

impl<B> Default for Slot<B> {
    fn default() -> Self {
        Self {
            access: Arc::default(),
            objects: SyncMutex::default(),
        }
    }
}

impl<B> Default for Objects<B> {
    fn default() -> Self {
        Self {
            current: None,
            made_at: 0,
            retired: Retired::default(),
        }
    }
}

impl<B> Default for Retired<B> {
    fn default() -> Self {
        Self(SmallVec::new())
    }
}
