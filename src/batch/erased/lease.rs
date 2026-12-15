//! The lease of a client batch object: the scope in which a language client
//! uses the object.

use super::{ClientObject, DynBatch, ErasedBatchError, ErasedHandle};
use crate::batch::gate::AttemptView;
use crate::batch::method::Scope;
use std::sync::Arc;
use tokio::sync::OwnedMutexGuard;

/// The use of the attempt's object of one client definition, for one scope of
/// the language client: a Python `async with`, a Ruby block, a JavaScript
/// callback, or a C# `await using`.
///
/// While the lease lives, it holds the access lock of the object. A second
/// lease of the same definition waits for it. A commit and the end of the
/// attempt wait for it too, so they never flush the object while the client
/// adds work. Drop the lease when the scope ends. Its drop takes no lock that
/// waits, so a binding can drop it while it holds its interpreter lock.
///
/// Close the client's reference to the object when the scope ends, so that a
/// later use raises an error in the client. A commit can retire the object
/// after the scope, and Prosody flushes no work that a client adds to a
/// retired object.
///
/// A commit inside the scope of a lease waits for that lease, so it never
/// ends. The Rust API fails such a commit with `Reentered`. A binding must
/// refuse it in the same way, with the async-local storage of its language.
pub struct ErasedLease {
    object: Arc<ClientObject>,
    _access: OwnedMutexGuard<()>,
}

impl ErasedLease {
    /// The client object. Downcast it through `&dyn Any` to the type of the
    /// binding.
    #[must_use]
    pub fn object(&self) -> &dyn DynBatch {
        &*self.object.object
    }
}

impl ErasedHandle {
    /// A lease on the attempt's object. The definition's factory makes the
    /// object at the first lease in the attempt, outside the access lock.
    /// Concurrent first leases can each make an object. The first object in
    /// the slot wins, and each other one ends by the rule of
    /// [`DynBatch::abort`].
    ///
    /// # Errors
    ///
    /// [`ErasedBatchError::Access`] for a refused access. The factory's
    /// error, or [`ErasedBatchError::MissingMethod`] when its object lacks a
    /// method that the definition needs.
    pub(crate) async fn lease(
        &self,
        view: &AttemptView<'_>,
    ) -> Result<ErasedLease, ErasedBatchError> {
        let table = &*self.0;
        let mut fresh = None;
        loop {
            let (slot, calls) =
                view.claim(table.subscription(), table.bit(), |row| table.slot(row))?;
            let access = Arc::clone(&slot.access).lock_owned().await;
            let object = {
                let mut objects = slot.objects.lock();
                view.check(table.bit())?;
                if objects.current.is_none()
                    && let Some(fresh) = fresh.take()
                {
                    objects.made_at = calls;
                    objects.current = Some(fresh);
                }
                let current = objects.current.as_ref().map(|current| &current.held);
                current.map(|held| {
                    held.mark_unflushed();
                    Arc::clone(held)
                })
            };
            if let Some(object) = object {
                return Ok(ErasedLease {
                    object,
                    _access: access,
                });
            }
            drop(access);
            fresh = Some(table.kind().spawn_make(Scope::Own).await?);
        }
    }
}
