//! The object tables of one subscription, and the rows that attempts claim.

use super::hold::Holds;
use super::{AsyncFactory, Batch, Entry, Factory, Guard, HoldError, OpenError};
use crate::error::{RetryAlert, log_at};
use arc_swap::ArcSwap;
use parking_lot::Mutex as SyncMutex;
use std::any::type_name;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Notify, OwnedMutexGuard};

/// One slot of a table: the object of one definition for one attempt.
type Slot<B> = Mutex<Option<B>>;

/// The batch registration of one subscription: its free rows and its phase
/// floor.
///
/// A row holds one slot for each definition. An attempt that can use batch
/// objects claims one row for its handler call and its phases, and returns it
/// when the attempt ends. So a row never outlives its attempt, and a free row
/// holds no object. The row count is the number of attempts that can hold a
/// dispatch permit at one time: `max_uncommitted` messages, and as many timers
/// of each timer type. A claim waits only when that count is wrong. The wait
/// ends when another attempt of the subscription ends, which needs no permit.
pub struct Subscription {
    rows: usize,
    free: SyncMutex<Vec<usize>>,
    freed: Notify,
    floor: Duration,
    busy: RetryAlert,
}

/// One claimed row. Its drop returns the row to the subscription.
pub struct Row {
    subscription: Arc<Subscription>,
    /// The row's position in each table of its subscription.
    pub(super) index: usize,
}

/// The slots of one definition: one slot for each row of its subscription.
///
/// Each slot holds at most one object, and only the attempt that claimed its
/// row reaches it. So each definition has at most one object for each
/// attempt.
pub struct Table<F, B> {
    factory: F,
    subscription: Arc<Subscription>,
    bit: u8,
    slots: Box<[ArcSwap<Slot<B>>]>,
}

impl Subscription {
    /// A subscription with `rows` free rows. The phases of its attempts get at
    /// least `floor` before their cancel signal fires.
    pub(crate) fn new(rows: usize, floor: Duration) -> Arc<Self> {
        Arc::new(Self {
            rows,
            free: SyncMutex::new((0..rows).collect()),
            freed: Notify::new(),
            floor,
            busy: RetryAlert::default(),
        })
    }

    /// The least time that the phases get before their cancel signal fires.
    pub(crate) fn floor(&self) -> Duration {
        self.floor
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
             failed. Drop each guard before the next access and before a commit. Do not cancel a \
             commit before it ends."
        );
    }
}

impl Row {
    /// Whether this row belongs to `subscription`.
    pub(crate) fn is_of(&self, subscription: &Arc<Subscription>) -> bool {
        Arc::ptr_eq(&self.subscription, subscription)
    }
}

impl Drop for Row {
    fn drop(&mut self) {
        self.subscription.free.lock().push(self.index);
        self.subscription.freed.notify_one();
    }
}

impl<F, B: Batch> Table<F, B> {
    /// An empty table at position `bit` of its subscription's definitions.
    pub(crate) fn new(factory: F, subscription: &Arc<Subscription>, bit: u8) -> Self {
        Self {
            factory,
            subscription: Arc::clone(subscription),
            bit,
            slots: (0..subscription.rows).map(|_| ArcSwap::default()).collect(),
        }
    }

    /// The subscription of the table.
    pub(crate) fn subscription(&self) -> &Arc<Subscription> {
        &self.subscription
    }

    /// The definition's bit in the used mask of an attempt.
    pub(crate) fn bit(&self) -> u8 {
        self.bit
    }

    /// The attempt's object, made by the factory at its first access.
    pub(crate) fn get(&self, holds: &Holds<'_>) -> Result<Guard<B>, HoldError>
    where
        F: Factory<Batch = B>,
    {
        let slot = self.hold(holds)?;
        Ok(OwnedMutexGuard::map(slot, |object| {
            object.get_or_insert_with(|| self.factory.make())
        }))
    }

    /// The attempt's object, opened by the factory at its first access. The
    /// factory runs outside the gate mutex, under the slot's lock.
    pub(crate) async fn open(&self, holds: &Holds<'_>) -> Result<Guard<B>, OpenError<B::Error>>
    where
        F: AsyncFactory<Batch = B>,
    {
        let mut slot = self.hold(holds)?;
        let object = match slot.take() {
            Some(object) => object,
            None => self.factory.open().await.map_err(OpenError::Open)?,
        };
        Ok(OwnedMutexGuard::map(slot, |slot| slot.insert(object)))
    }

    /// Locks the attempt's slot under the gate mutex.
    fn hold(&self, holds: &Holds<'_>) -> Result<OwnedMutexGuard<Option<B>>, HoldError> {
        let locked = holds.lock(&self.subscription, self.bit, |row| {
            self.slot(row).try_lock_owned()
        });
        if matches!(locked, Err(HoldError::Busy)) {
            self.subscription.busy(type_name::<B>());
        }
        locked
    }

    /// Locks the slot in `row` for the phases. A slot without an object gives
    /// `None`. A slot that a live guard locks gives the batch name.
    pub(crate) fn entry(&self, row: &Row) -> Result<Option<Entry<B>>, &'static str> {
        let slot = self
            .slot(row)
            .try_lock_owned()
            .map_err(|_| type_name::<B>())?;
        Ok(slot.is_some().then(|| Entry::new(slot)))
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
