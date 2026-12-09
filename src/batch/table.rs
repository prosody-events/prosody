//! The object tables of one subscription, and the rows that attempts claim.

use super::gate::AttemptView;
use super::merge::Merger;
use super::{
    AsyncFactory, Batch, BatchAccessError, BatchOpenError, Entry, Factory, Guard, Limit, Made,
    Opened,
};
use crate::error::{RetryAlert, log_at};
use arc_swap::ArcSwap;
use parking_lot::Mutex as SyncMutex;
use std::any::type_name;
use std::convert::Infallible;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard};

/// One slot of a table: the object of one definition for one attempt.
type Slot<B> = Mutex<Option<B>>;

/// The batch registration of one subscription: its free rows.
///
/// A row holds one slot for each definition. An attempt that can use batch
/// objects claims one row for its handler call and its phases, and returns it
/// when the attempt ends. A row never outlives its attempt, and a free row
/// holds no object.
///
/// The row count is the number of attempts that can hold a dispatch permit at
/// one time: `max_uncommitted` messages, and as many timers of each timer
/// type. A claim waits only when the row count is too small. The wait ends
/// when another attempt of the subscription ends, which needs no permit.
///
/// The subscription also counts the free member places of its mergers. The
/// members of all its mergers, including those in a group, never exceed the
/// place count.
pub struct BatchRegistration {
    rows: usize,
    free: SyncMutex<Vec<usize>>,
    freed: Notify,
    busy: RetryAlert,
    /// The member places of the subscription's mergers.
    places: usize,
    /// The member places that no member holds.
    unplaced: AtomicUsize,
}

/// One claimed row. Its drop returns the row to the subscription.
pub struct Row {
    subscription: Arc<BatchRegistration>,
    /// The row's position in each table of its subscription.
    pub(super) index: usize,
}

/// The slots of one definition: one slot for each row of its subscription.
///
/// Each slot holds at most one object, and only the attempt that claimed its
/// row reaches it. Each definition therefore has at most one object for each
/// attempt. `K` is the definition's kind, which holds its factory.
pub struct Table<K, B> {
    kind: K,
    subscription: Arc<BatchRegistration>,
    bit: u8,
    slots: Box<[ArcSwap<Slot<B>>]>,
    limit: Limit,
    /// The merger of a definition whose objects share flushes.
    merger: Option<Arc<Merger<B>>>,
}

impl BatchRegistration {
    /// A subscription with `rows` free rows and `places` free member places.
    pub(crate) fn new(rows: usize, places: usize) -> Arc<Self> {
        Arc::new(Self {
            rows,
            free: SyncMutex::new((0..rows).collect()),
            freed: Notify::new(),
            busy: RetryAlert::default(),
            places,
            unplaced: AtomicUsize::new(places),
        })
    }

    /// The member places of the subscription's mergers.
    pub(crate) fn places(&self) -> usize {
        self.places
    }

    /// The member places that no member holds.
    pub(crate) fn free_places(&self) -> usize {
        self.unplaced.load(Ordering::Relaxed)
    }

    /// Takes a free member place. Returns `false` when none is free. The
    /// count publishes no data: each member write is under the member mutex.
    pub(crate) fn take_place(&self) -> bool {
        self.unplaced
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |free| {
                free.checked_sub(1)
            })
            .is_ok()
    }

    /// Gives a member place back.
    pub(crate) fn free_place(&self) {
        self.unplaced.fetch_add(1, Ordering::Relaxed);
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

    /// Logs a refused access or commit of `batch` while its object was in
    /// use. The first one logs at error, and each later one at warn.
    pub(crate) fn busy(&self, batch: &'static str) {
        log_at!(
            self.busy.once(),
            batch,
            "A batch access or a commit found the object in use by a guard or by a commit, so it \
             failed. At a commit, the attempt fails too, and Prosody retries it. Drop each guard \
             before the next access and before a commit. Do not cancel a commit before it ends."
        );
    }
}

impl Row {
    /// Whether this row belongs to `subscription`.
    pub(crate) fn is_of(&self, subscription: &Arc<BatchRegistration>) -> bool {
        Arc::ptr_eq(&self.subscription, subscription)
    }
}

impl Drop for Row {
    fn drop(&mut self) {
        self.subscription.free.lock().push(self.index);
        self.subscription.freed.notify_one();
    }
}

impl<K, B: Batch> Table<K, B> {
    /// An empty table of `kind` at position `bit` of its subscription's
    /// definitions, with its size `limit`, and its `merger` if it has one.
    pub(crate) fn new(
        kind: K,
        subscription: &Arc<BatchRegistration>,
        bit: u8,
        limit: Limit,
        merger: Option<Arc<Merger<B>>>,
    ) -> Self {
        Self {
            kind,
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

    /// The size limit of the definition.
    pub(crate) fn limit(&self) -> Limit {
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

    /// Locks the attempt's slot under the gate mutex.
    pub(super) fn hold(
        &self,
        holds: &AttemptView<'_>,
    ) -> Result<OwnedMutexGuard<Option<B>>, BatchAccessError> {
        let locked = holds.lock(&self.subscription, self.bit, |row| {
            self.slot(row).try_lock_owned()
        });
        if matches!(locked, Err(BatchAccessError::Busy)) {
            self.subscription.busy(type_name::<B>());
        }
        locked
    }

    /// Locks the attempt's slot like [`hold`](Self::hold), but waits while
    /// another task holds the lock. The wait runs outside the gate mutex, so
    /// the lock counts only when the attempt is still open after the wait.
    /// The task must not hold a guard of the slot, because it then waits for
    /// itself.
    pub(super) async fn wait(
        &self,
        holds: &AttemptView<'_>,
    ) -> Result<OwnedMutexGuard<Option<B>>, BatchAccessError> {
        let slot = holds.lock(&self.subscription, self.bit, |row| {
            Ok::<_, Infallible>(self.slot(row))
        })?;
        let locked = slot.lock_owned().await;
        holds.lock(&self.subscription, self.bit, |_| Ok::<_, Infallible>(()))?;
        Ok(locked)
    }

    /// Locks the slot in `row` for the phases. A slot without an object gives
    /// `None`. A slot that a live guard locks gives the batch name.
    pub(crate) fn entry(&self, row: &Row) -> Result<Option<Entry<B>>, &'static str> {
        let slot = self
            .slot(row)
            .try_lock_owned()
            .map_err(|_| type_name::<B>())?;
        Ok((slot.is_some()).then(|| Entry::new(slot, self.merger.clone(), self.limit)))
    }

    /// Empties the slot in `row`, and drops its object. A slot that a leaked
    /// guard still locks is replaced by an empty one. The object then drops
    /// with its guard.
    pub(crate) fn clear(&self, row: &Row) {
        let slot = &self.slots[row.index];
        match slot.load().try_lock() {
            Ok(mut object) => drop(object.take()),
            Err(_) => slot.store(Arc::default()),
        }
    }

    /// The current slot in `row`. `row` is a row of the table's subscription.
    fn slot(&self, row: &Row) -> Arc<Slot<B>> {
        self.slots[row.index].load_full()
    }
}

impl<F: Factory> Table<Made<F>, F::Batch> {
    /// The attempt's object, made by the factory at its first access.
    pub(crate) fn get(&self, holds: &AttemptView<'_>) -> Result<Guard<F::Batch>, BatchAccessError> {
        let slot = self.hold(holds)?;
        Ok(OwnedMutexGuard::map(slot, |object| {
            object.get_or_insert_with(|| self.kind.0.make())
        }))
    }
}

impl<F: AsyncFactory> Table<Opened<F>, F::Batch> {
    /// The attempt's object, opened by the factory at its first access. The
    /// factory runs outside the gate mutex, under the slot's lock.
    pub(crate) async fn open(
        &self,
        holds: &AttemptView<'_>,
    ) -> Result<Guard<F::Batch>, BatchOpenError<<F::Batch as Batch>::Error>> {
        let mut slot = self.hold(holds)?;
        let object = match slot.take() {
            Some(object) => object,
            None => self.kind.0.open().await.map_err(BatchOpenError::Open)?,
        };
        Ok(OwnedMutexGuard::map(slot, |slot| slot.insert(object)))
    }
}
