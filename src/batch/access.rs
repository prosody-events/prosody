//! Scoped access to the current object of an attempt. A closure gets the
//! object, and the object never leaves the closure.
//!
//! A sync closure runs under the slot mutex. An async closure gets the object
//! out of its slot, and holds the slot's access lock while it runs. A commit
//! and the end of the attempt take that lock too, so they wait for the
//! closure. A commit takes it before the session gate, so the closure can
//! use keyed state. An access or a commit inside a closure of the same batch
//! would wait for itself. A task-local mask finds it first, and it fails
//! `Reentered`.

use super::gate::AttemptView;
use super::table::{Objects, Slot, Table};
use super::{AsyncFactory, AsyncHandle, Batch, BatchAccessError, BatchAsyncError, Factory, Handle};

tokio::task_local! {
    /// The definitions whose objects the current task holds in an access
    /// closure, as a mask of definition bits.
    static HELD: u8;
}

/// An async closure that accesses one batch object. Every `async` closure
/// whose future is `Send` implements it. Do not implement or name it.
pub trait AsyncAccess<'b, B: 'b>: sealed::Sealed<'b, B> + Send {
    /// The output of the closure.
    type Output;

    /// The future of the closure.
    type Future: Future<Output = Self::Output> + Send;

    /// Calls the closure on `batch`.
    fn call(self, batch: &'b mut B) -> Self::Future;
}

/// The object of one async access, out of its slot. Its drop puts the object
/// back, also when the access future drops. It drops before the access lock
/// that its access holds.
struct Lease<'s, B> {
    slot: &'s Slot<B>,
    object: Option<B>,
    /// The calls of the run that had returned when the factory made the
    /// object. `None` for an object that the slot held.
    made_at: Option<usize>,
}

mod sealed {
    /// Seals [`AsyncAccess`](super::AsyncAccess).
    pub trait Sealed<'b, B: 'b> {}

    impl<'b, B: 'b, F: FnOnce(&'b mut B) -> O, O> Sealed<'b, B> for F {}
}

impl<'b, B: 'b, F, O> AsyncAccess<'b, B> for F
where
    F: FnOnce(&'b mut B) -> O + Send,
    O: Future + Send,
{
    type Future = O;
    type Output = O::Output;

    fn call(self, batch: &'b mut B) -> O {
        self(batch)
    }
}

impl<F: Factory> Handle<F> {
    /// Runs `access` on the attempt's object, which the factory makes at the
    /// first access.
    pub(crate) fn access<R>(
        &self,
        view: &AttemptView<'_>,
        access: impl FnOnce(&mut F::Batch) -> R,
    ) -> Result<R, BatchAccessError> {
        let table = &*self.0;
        with_objects(table, view, |objects, calls, mask| {
            let object = objects.current_or(calls, || table.kind().0.make());
            held(mask, || access(object))
        })
    }
}

impl<F: AsyncFactory> AsyncHandle<F> {
    /// Runs `access` on the attempt's object, which the factory makes at the
    /// first access. The access waits while another async access of the
    /// object runs, and while a commit takes the object. The factory runs
    /// outside the slot mutex.
    pub(crate) async fn access<A, R>(
        &self,
        view: &AttemptView<'_>,
        access: A,
    ) -> Result<R, BatchAsyncError<<F::Batch as Batch>::Error>>
    where
        A: for<'b> AsyncAccess<'b, F::Batch, Output = R>,
    {
        let table = &*self.0;
        let (slot, calls) = view.claim(table.subscription(), table.bit(), |row| table.slot(row))?;
        let mask = enter(table)?;
        let _access = slot.access.lock().await;
        let current = {
            let mut objects = slot.objects.lock();
            view.check(table.bit())?;
            objects.current.take()
        };
        let (object, made_at) = match current {
            Some(object) => (object, None),
            None => (
                (table.kind().0.make().await).map_err(BatchAsyncError::Make)?,
                Some(calls),
            ),
        };
        let mut lease = Lease {
            slot: &slot,
            object: None,
            made_at,
        };
        let object = lease.object.insert(object);
        Ok(HELD.scope(mask, access.call(object)).await)
    }
}

impl<B> Drop for Lease<'_, B> {
    fn drop(&mut self) {
        let mut objects = self.slot.objects.lock();
        objects.current = self.object.take();
        if let Some(made_at) = self.made_at {
            objects.made_at = made_at;
        }
    }
}

/// Runs `access` on the objects of the attempt's slot in `table`, under the
/// slot mutex, and marks the definition used. `access` gets the calls of the
/// run that have returned, and the mask for [`held`].
///
/// # Errors
///
/// The errors of [`AttemptView::claim`], and `Reentered` inside a closure of
/// the same batch.
pub(super) fn with_objects<K, B: Batch, R>(
    table: &Table<K, B>,
    view: &AttemptView<'_>,
    access: impl FnOnce(&mut Objects<B>, usize, u8) -> R,
) -> Result<R, BatchAccessError> {
    let (slot, calls) = view.claim(table.subscription(), table.bit(), |row| table.slot(row))?;
    let mask = enter(table)?;
    let mut objects = slot.objects.lock();
    view.check(table.bit())?;
    Ok(access(&mut objects, calls, mask))
}

/// The mask of the definitions that the task holds, with the one of `table`.
///
/// # Errors
///
/// `Reentered` when the task holds an object of that definition.
fn enter<K, B: Batch>(table: &Table<K, B>) -> Result<u8, BatchAccessError> {
    let bit = 1 << table.bit();
    let held = HELD.try_with(|held| *held).unwrap_or(0);
    if held & bit != 0 {
        table.subscription().reentered(table.name());
        return Err(BatchAccessError::Reentered);
    }
    Ok(held | bit)
}

/// Runs the sync closure `access` with the definitions of `mask` held.
pub(super) fn held<R>(mask: u8, access: impl FnOnce() -> R) -> R {
    HELD.sync_scope(mask, access)
}

/// Whether the task holds an object in an access closure. A commit there
/// would wait for that closure.
pub(crate) fn holds_object() -> bool {
    HELD.try_with(|held| *held != 0).unwrap_or(false)
}
