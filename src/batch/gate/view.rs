//! The view of a session's attempt gate from one context clone. Each batch
//! access, held-work change, and commit of the clone goes through it.

use super::super::held::HeldWork;
use super::super::table::{BatchRegistration, Row};
use super::super::{BatchAccessError, FlushError};
use super::run::RunState;
use super::scope::Lifecycle;
use super::timers::{TimerCallback, TimerScope};
use super::{
    Access, Accesses, AttemptGate, AttemptStatus, CommitKind, Emptied, HandleScope, RunView,
};
use crate::state::access::StateAccessError;
use crate::state::session::OpPermit;
use std::marker::PhantomData;
use std::mem::replace;
use std::pin::pin;
use std::sync::Arc;

/// The view of a session's attempt gate from one context clone: the gate and
/// the scope of the clone.
pub struct AttemptView<'a> {
    pub(super) gate: &'a AttemptGate,
    pub(super) scope: HandleScope,
}

impl<'a> AttemptView<'a> {
    /// The run view of the gate.
    pub(crate) fn run_view(&self) -> RunView<'a> {
        self.gate.run_view()
    }

    /// The gate itself, for the cleanup of an attempt or a run.
    pub(in crate::batch) fn gate(&self) -> &'a AttemptGate {
        self.gate
    }

    pub(crate) fn timer_scope(&self) -> TimerScope {
        self.gate.state.lock().timer_scope
    }

    pub(crate) fn timer_callback(&self) -> TimerCallback<'a> {
        TimerCallback(self.gate)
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

    /// Fails a collection commit of a partition that sends transactionally
    /// while the attempt holds a send. It fails before the commit takes
    /// work, so the end of the attempt publishes the send.
    ///
    /// # Errors
    ///
    /// [`FlushError`] when the attempt holds a send.
    pub(crate) fn refuse_sends(&self) -> Result<(), FlushError> {
        self.gate.state.lock().held.refuse_sends()
    }

    /// Fails the attempt after a whole commit aborted the Kafka transaction
    /// of its serve before the decision. Each later commit of the attempt then
    /// fails with `error`, the discard of a call refuses, and the attempt
    /// fails when the call returns. The first failure of the attempt stays.
    pub(crate) fn abort_commit(&self, error: FlushError) {
        let mut state = self.gate.state.lock();
        if let AttemptStatus::Open(open) = &mut state.status {
            open.failed.get_or_insert(error);
        }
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
    /// belongs to the write. `kind` tells the serve whether a transaction
    /// can publish the held sends.
    ///
    /// # Errors
    ///
    /// `Terminated` for a commit outside the running call. It also fails this
    /// way when the call returns before the commit sees the serve of its
    /// ticket. [`StateAccessError::Flush`] when that serve, an earlier one,
    /// or an earlier commit failed.
    pub(crate) async fn flush<'p>(
        &self,
        access: Accesses,
        _permit: &'p OpPermit<'_>,
        kind: CommitKind,
    ) -> Result<Emptied<'p>, StateAccessError> {
        let gate = self.gate;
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
                    if open.used != 0 || !state.held.is_empty() {
                        tickets.asked += 1;
                        tickets.kind = kind;
                    }
                    tickets.asked
                });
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
