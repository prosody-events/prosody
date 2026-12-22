//! The view of a session's attempt gate from one context clone. Each batch
//! access, held-work change, and commit of the clone goes through it.

use super::super::BatchAccessError;
use super::super::held::HeldWork;
use super::super::table::{BatchRegistration, Row};
use super::run::RunState;
use super::scope::{Lifecycle, Request};
use super::{Access, Accesses, AttemptGate, AttemptStatus, Emptied, HandleScope, RunView};
use crate::batch::error::PhaseFailure;
use crate::error::ErrorCategory;
use crate::producer::transaction::Transaction;
use crate::state::access::StateAccessError;
use crate::state::session::OpPermit;
use crate::state::session::sealed::StateLifecycle;
use std::marker::PhantomData;
use std::mem::replace;
use std::pin::pin;
use std::sync::Arc;
use tokio::sync::oneshot;

/// The view of a session's attempt gate from one context clone: the gate and
/// the scope of the clone.
pub struct AttemptView<'a> {
    pub(super) gate: &'a AttemptGate,
    pub(super) scope: HandleScope,
}

impl<'a> AttemptView<'a> {
    pub(crate) async fn flush_collection<'p>(
        &self,
        access: Accesses,
        permit: &'p OpPermit<'_>,
    ) -> Result<Emptied<'p>, StateAccessError> {
        let request = if self.gate.publisher.get().is_some() {
            Request::Collection
        } else {
            Request::Context
        };
        self.request(access, permit, request).await
    }

    /// A detached commit can lose its ticket after the serve takes the sends.
    /// Retry that attempt. Keep an explicit rejection permanent.
    pub(in crate::batch) async fn end_call<F>(
        &self,
        session: &impl StateLifecycle,
        failure: Option<PhaseFailure<F>>,
    ) -> Option<PhaseFailure<F>> {
        if self.gate.publisher.get().is_none() {
            return failure;
        }
        session.wait_for_commit().await;
        let category = match &*self.gate.transaction.lock() {
            Some(Transaction::Rejected) => ErrorCategory::Permanent,
            Some(Transaction::Held(_)) if failure.is_none() => ErrorCategory::Transient,
            _ => return failure,
        };
        Some(PhaseFailure::HeldWork {
            batch: "prosody::send",
            category,
        })
    }

    /// Only a successful publication releases a decided checkpoint.
    pub(crate) fn blocked(&self) -> bool {
        matches!(
            &*self.gate.transaction.lock(),
            Some(Transaction::Failed | Transaction::Decided(_) | Transaction::Published(_))
        )
    }

    pub(crate) async fn publish(&self) -> Result<(), StateAccessError> {
        let transaction = &self.gate.transaction;
        let pending = transaction.lock().take();
        if let Some(Transaction::Decided(promoted)) = pending {
            *transaction.lock() = Some(Transaction::Failed);
            let (ack, wait) = oneshot::channel();
            promoted
                .send(ack)
                .map_err(|_| StateAccessError::Terminated)?;
            let done = wait.await.map_err(|_| StateAccessError::Terminated)?;
            *transaction.lock() = Some(Transaction::Published(done));
        }
        Ok(())
    }

    pub(crate) fn retire(&self) {
        if let Some(Transaction::Published(done)) = self.gate.transaction.lock().take() {
            let _ = done.send(());
        }
    }

    /// The run view of the gate.
    pub(crate) fn run_view(&self) -> RunView<'a> {
        self.gate.run_view()
    }

    /// The gate itself, for the cleanup of an attempt or a run.
    pub(crate) fn gate(&self) -> &'a AttemptGate {
        self.gate
    }

    /// Reads one slot of the open attempt's row with `slot`, under the gate
    /// mutex, and marks the definition `bit` used by the attempt. Also
    /// returns the calls of the run that have returned, or zero outside a
    /// run. The access then locks the slot, and calls [`check`](Self::check)
    /// under that lock.
    ///
    /// # Errors
    ///
    /// `Unregistered` when no attempt of `subscription` opened the gate.
    /// `Terminated` for a use outside the open attempt.
    pub(in crate::batch) fn claim<R>(
        &self,
        subscription: &Arc<BatchRegistration>,
        bit: u8,
        slot: impl FnOnce(&Row) -> R,
    ) -> Result<(R, usize), BatchAccessError> {
        let mut state = self.gate.state.lock();
        if state.access(self.scope) == Access::Refused {
            return Err(BatchAccessError::Terminated);
        }
        let live = state.writes_in_call(self.scope);
        let calls = state.run.as_ref().map_or(0, |run| run.calls);
        let open = match &mut state.status {
            AttemptStatus::NotStarted => return Err(BatchAccessError::Unregistered),
            AttemptStatus::Phases { .. } => return Err(BatchAccessError::Terminated),
            AttemptStatus::Open(open) => open,
        };
        let Some(row) = open.row.as_ref().filter(|row| row.is_of(subscription)) else {
            return Err(BatchAccessError::Unregistered);
        };
        if !live {
            return Err(BatchAccessError::Terminated);
        }
        let slot = slot(row);
        open.used |= 1 << bit;
        Ok((slot, calls))
    }

    /// Checks again that the attempt of a [`claim`](Self::claim) is open, and
    /// marks the definition `bit` used by the running call. An access calls
    /// it under the slot mutex, after the access lock, so the end of the
    /// attempt takes each object that an access made. A serve takes the
    /// objects under the same locks, so it never clears the mark of a later
    /// use.
    ///
    /// # Errors
    ///
    /// `Terminated` for a use outside the open attempt.
    pub(in crate::batch) fn check(&self, bit: u8) -> Result<(), BatchAccessError> {
        let mut state = self.gate.state.lock();
        let live = state.writes_in_call(self.scope);
        match &mut state.status {
            AttemptStatus::Open(open) if live => {
                open.call_used |= 1 << bit;
                Ok(())
            }
            AttemptStatus::NotStarted | AttemptStatus::Open(_) | AttemptStatus::Phases { .. } => {
                Err(BatchAccessError::Terminated)
            }
        }
    }

    /// Changes the held work of the open attempt with `change`, under the
    /// gate mutex.
    ///
    /// # Errors
    ///
    /// `Terminated` for a use outside the open attempt.
    pub(in crate::batch) fn held_work<R, F>(&self, change: F) -> Result<R, BatchAccessError>
    where
        F: FnOnce(&mut HeldWork) -> R,
    {
        let mut state = self.gate.state.lock();
        let live = state.writes_in_call(self.scope);
        match state.status {
            AttemptStatus::Open(_) if live => Ok(change(&mut state.held)),
            AttemptStatus::NotStarted | AttemptStatus::Open(_) | AttemptStatus::Phases { .. } => {
                Err(BatchAccessError::Terminated)
            }
        }
    }

    /// Takes every access lock of the open attempt. A commit calls it before
    /// it takes the session gate. Without an open attempt, it holds nothing.
    pub(crate) async fn lock_accesses(&self) -> Accesses {
        let locks = {
            let state = self.gate.state.lock();
            match state.status {
                AttemptStatus::Open(_) => state.locks.clone(),
                AttemptStatus::NotStarted | AttemptStatus::Phases { .. } => {
                    return Accesses::default();
                }
            }
        };
        locks.lock().await
    }

    /// Flushes the held work and each object that the open attempt used so
    /// far, and waits until the flush ends. When the attempt used no object
    /// and holds no work, it waits only for the serve that is due. When no
    /// attempt opened the gate, it returns immediately.
    ///
    /// `access` holds every access lock of the attempt, so each access that
    /// started before the commit has ended. The flush gives the locks to the
    /// serve of its ticket, which releases them once it has taken the
    /// objects. The permit proves that the flush runs under the exclusive
    /// session-gate permit. Any permit serves, because write admission
    /// belongs to the write.
    ///
    /// # Errors
    ///
    /// `Terminated` for a commit outside the running call. It also fails this
    /// way when the call returns before the commit sees the serve of its
    /// ticket. [`StateAccessError::Flush`] when that serve or an earlier one
    /// failed.
    pub(crate) async fn flush<'p>(
        &self,
        access: Accesses,
        permit: &'p OpPermit<'_>,
    ) -> Result<Emptied<'p>, StateAccessError> {
        self.request(access, permit, Request::Context).await
    }

    async fn request<'p>(
        &self,
        access: Accesses,
        _permit: &'p OpPermit<'_>,
        request: Request,
    ) -> Result<Emptied<'p>, StateAccessError> {
        let gate = self.gate;
        if gate.publisher.get().is_some() && gate.transaction.lock().is_some() {
            return Err(StateAccessError::Terminated);
        }
        let mut ticket = None;
        let mut access = Some(access);
        loop {
            let mut served = pin!(gate.changed.notified());
            served.as_mut().enable();
            let replaced = {
                let mut guard = gate.state.lock();
                let write = guard.access(self.scope) == Access::Write;
                let state = &mut *guard;
                let emptied = || Emptied {
                    returned: state.run.as_ref().and_then(RunState::returned),
                    permit: PhantomData,
                };
                let open = match &mut state.status {
                    AttemptStatus::NotStarted => return Ok(emptied()),
                    AttemptStatus::Open(open) => open,
                    AttemptStatus::Phases { .. } => return Err(StateAccessError::Terminated),
                };
                let (true, Lifecycle::InCall(tickets)) = (write, &mut state.lifecycle) else {
                    return Err(StateAccessError::Terminated);
                };
                if let Some(error) = &open.failed {
                    return Err(error.clone().into());
                }
                let ticket = *ticket.get_or_insert_with(|| {
                    tickets.request = request;
                    if open.used != 0 || !state.held.is_empty() {
                        tickets.asked += 1;
                    }
                    tickets.asked
                });
                if tickets.request == Request::Refused {
                    return Err(super::super::FlushError::HeldSends.into());
                }
                if tickets.done >= ticket {
                    return Ok(emptied());
                }
                let locks = access.take().map(|access| (ticket, access));
                locks.map(|locks| replace(&mut state.access, locks))
            };
            drop(replaced);
            gate.asked.notify_waiters();
            served.await;
        }
    }
}
