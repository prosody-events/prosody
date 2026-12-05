//! The hold gate: the session's record of the attempt that can use batch
//! objects and hold work, and the channel through which a mid-handler commit
//! asks that attempt to flush them.

use super::effects::Effects;
use super::table::{Row, Subscription};
use super::{ApplyError, HoldError};
use crate::state::access::StateAccessError;
use crate::state::session::AttemptEpoch;
use parking_lot::Mutex as SyncMutex;
use std::mem::{replace, take};
use std::pin::pin;
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};

/// The hold gate of one session.
///
/// The leaf arms the gate at the start of each attempt, and closes it when
/// the handler call returns. Between the two, the gate is open for the
/// attempt's epoch, and it holds the attempt's sends and timer calls. Every
/// access checks the gate under its mutex: a use from an ended call, a hook,
/// or a leaked task fails `Terminated`.
///
/// A slot lock starts only under the gate mutex while the gate is open. So
/// after the close, no new guard can appear, and the leaf sees each live
/// guard.
///
/// The gate mutex guards only plain data. It never awaits, logs, wakes a
/// task, or runs a hook or foreign code, because clients call it on a foreign
/// event loop or with an interpreter lock held.
#[derive(Default)]
pub(crate) struct HoldGate {
    state: SyncMutex<State>,
    asked: Notify,
    answered: Notify,
    /// Admits one commit at a time. A keyed-state commit holds only a read
    /// permit of the session gate, so two commits of one handler can run
    /// together.
    turn: Mutex<()>,
}

/// The view of a session's hold gate from one context clone: the gate and the
/// clone's attempt epoch.
pub struct Holds<'a> {
    gate: &'a HoldGate,
    pinned: AttemptEpoch,
}

/// The open attempt: its row and the definitions that it used. Only an
/// attempt of a subscription with definitions has a row. The leaf reads the
/// fields itself, because a shared lock method costs more lines than it saves.
pub(super) struct Armed {
    pub(super) row: Option<Row>,
    epoch: AttemptEpoch,
    pub(super) used: u8,
    /// Whether a commit's flush runs. Its commit can drop first, and the
    /// work that the flush took is then in neither `effects` nor a request.
    /// It is not a variant of `Request`, because a second commit can ask
    /// while the flush of a dropped commit runs.
    serving: bool,
}

#[derive(Default)]
struct State {
    hold: Hold,
    /// The held work of the open attempt. `arm` empties it, only a use in
    /// the open attempt changes it, and `close` takes it. It is not a field
    /// of `Armed`, because that variant then fails the enum size lint, and a
    /// box costs an allocation in each attempt.
    effects: Effects,
    request: Request,
}

#[derive(Default)]
enum Hold {
    /// No attempt ran on this session.
    #[default]
    Unarmed,
    /// The attempt's handler call runs.
    Open(Armed),
    /// The attempt's handler call returned.
    Closed,
}

/// The request of the commit that holds `turn`. Only that commit asks, so an
/// answer reaches only it.
#[derive(Default)]
enum Request {
    #[default]
    Idle,
    Asked,
    Serving,
    Answered(Result<(), StateAccessError>),
}

/// Clears the request of a commit that dropped.
struct Pending<'a>(&'a HoldGate);

impl HoldGate {
    /// The view from a context clone pinned at `pinned`.
    pub(crate) fn holds(&self, pinned: AttemptEpoch) -> Holds<'_> {
        Holds { gate: self, pinned }
    }

    /// Closes the gate and returns the attempt's row and its held work. Only
    /// the leaf calls it. A commit that still waits gets `Terminated`.
    pub(super) fn close(&self) -> Option<(Armed, Effects)> {
        let (hold, effects, waits) = {
            let mut state = self.state.lock();
            let waits = matches!(state.request, Request::Asked | Request::Serving);
            if waits {
                state.request = Request::Answered(Err(StateAccessError::Terminated));
            }
            (
                replace(&mut state.hold, Hold::Closed),
                take(&mut state.effects),
                waits,
            )
        };
        if waits {
            self.answered.notify_waiters();
        }
        match hold {
            Hold::Open(armed) => Some((armed, effects)),
            Hold::Unarmed | Hold::Closed => None,
        }
    }

    /// Waits for a commit's request. Then, under the gate mutex, takes the
    /// request, locks the used slots of the open row with `lock`, and takes
    /// the work that the commit flushes (see `Effects::committed`).
    pub(super) async fn asked<R, L>(&self, lock: L) -> (R, Effects)
    where
        L: Fn(&Row, u8) -> R,
        R: Default,
    {
        loop {
            let mut asked = pin!(self.asked.notified());
            asked.as_mut().enable();
            {
                let mut guard = self.state.lock();
                let state = &mut *guard;
                if let (Request::Asked, Hold::Open(armed)) = (&state.request, &mut state.hold) {
                    let held = armed
                        .row
                        .as_ref()
                        .map_or_else(R::default, |row| lock(row, armed.used));
                    armed.serving = true;
                    let effects = state.effects.committed();
                    state.request = Request::Serving;
                    return (held, effects);
                }
            }
            asked.await;
        }
    }

    /// Puts back the work that the commit's flush did not apply (see
    /// `Effects::restore`), and answers the request in service, unless its
    /// commit dropped it. The attempt that the flush served is still open,
    /// because the leaf ends each flush before it closes the gate.
    pub(super) fn answer(&self, result: Result<(), ApplyError>, flushed: Effects) {
        let mut guard = self.state.lock();
        let state = &mut *guard;
        if let Hold::Open(armed) = &mut state.hold {
            state.effects.restore(flushed, result.is_err());
            armed.serving = false;
        }
        if matches!(state.request, Request::Serving) {
            state.request = Request::Answered(result.map_err(StateAccessError::Apply));
            drop(guard);
            self.answered.notify_waiters();
        }
    }
}

impl Holds<'_> {
    /// Locks one slot of the open attempt's row with `lock`, under the gate
    /// mutex, and marks the definition `bit` used.
    ///
    /// # Errors
    ///
    /// `Unregistered` for a gate that no attempt of `subscription` armed,
    /// `Terminated` for a use outside the open attempt, and `Busy` when `lock`
    /// fails because the slot is locked.
    pub(super) fn lock<R, E, L>(
        &self,
        subscription: &Arc<Subscription>,
        bit: u8,
        lock: L,
    ) -> Result<R, HoldError>
    where
        L: FnOnce(&Row) -> Result<R, E>,
    {
        let mut state = self.gate.state.lock();
        let armed = match &mut state.hold {
            Hold::Unarmed => return Err(HoldError::Unregistered),
            Hold::Closed => return Err(HoldError::Terminated),
            Hold::Open(armed) => armed,
        };
        let Some(row) = armed.row.as_ref().filter(|row| row.is_of(subscription)) else {
            return Err(HoldError::Unregistered);
        };
        if armed.epoch != self.pinned {
            return Err(HoldError::Terminated);
        }
        let held = lock(row).map_err(|_| HoldError::Busy)?;
        armed.used |= 1 << bit;
        Ok(held)
    }

    /// Changes the held work of the open attempt with `change`, under the
    /// gate mutex.
    ///
    /// # Errors
    ///
    /// `Terminated` for a use outside the open attempt.
    pub(super) fn effects<R, F>(&self, change: F) -> Result<R, HoldError>
    where
        F: FnOnce(&mut Effects) -> R,
    {
        let mut state = self.gate.state.lock();
        match state.hold {
            Hold::Open(Armed { epoch, .. }) if epoch == self.pinned => {
                Ok(change(&mut state.effects))
            }
            Hold::Unarmed | Hold::Open(_) | Hold::Closed => Err(HoldError::Terminated),
        }
    }

    /// Asks the open attempt to run both phases on each object that it used
    /// so far and on its held work, and waits for the answer. A mid-handler
    /// commit calls it under the session gate, before it writes. So no other
    /// branch of the handler can change keyed state between the flush and the
    /// write. It takes the turn first. When no attempt armed the gate, or the
    /// open attempt used no object, holds no work, and runs no flush, it then
    /// returns. So a commit after a dropped commit waits for the flush that
    /// the dropped commit started.
    ///
    /// # Errors
    ///
    /// `Terminated` for a commit outside the open attempt or when the attempt
    /// ends before it answers, and [`StateAccessError::Apply`] when a phase
    /// failed or a guard is alive.
    pub(crate) async fn apply(&self) -> Result<(), StateAccessError> {
        let gate = self.gate;
        let _turn = gate.turn.lock().await;
        {
            let mut state = gate.state.lock();
            if !state.pending(self.pinned)? {
                return Ok(());
            }
            state.request = Request::Asked;
        };
        let _pending = Pending(gate);
        gate.asked.notify_waiters();
        loop {
            let mut answered = pin!(gate.answered.notified());
            answered.as_mut().enable();
            if let Some(result) = gate.state.lock().take_answer() {
                return result;
            }
            answered.await;
        }
    }

    /// Opens the gate for this view's attempt with its claimed `row`. Only
    /// the leaf calls it, at the start of an attempt. The leaf closes the
    /// gate on every exit, so no earlier attempt is open.
    pub(super) fn arm(&self, row: Option<Row>) {
        let mut state = self.gate.state.lock();
        state.hold = Hold::Open(Armed {
            row,
            epoch: self.pinned,
            used: 0,
            serving: false,
        });
        state.effects = Effects::default();
    }

    /// The gate.
    pub(super) fn gate(&self) -> &HoldGate {
        self.gate
    }
}

impl State {
    /// Takes the answer to the request, if it came.
    fn take_answer(&mut self) -> Option<Result<(), StateAccessError>> {
        match replace(&mut self.request, Request::Idle) {
            Request::Answered(result) => Some(result),
            other => {
                self.request = other;
                None
            }
        }
    }

    /// Whether the attempt of `pinned` used an object, holds work, or runs a
    /// flush. A gate that no attempt armed has nothing to flush.
    ///
    /// # Errors
    ///
    /// `Terminated` when the attempt of `pinned` is not open. The handler
    /// call returned, or a later attempt runs, so its batch work can no
    /// longer flush before a commit.
    fn pending(&self, pinned: AttemptEpoch) -> Result<bool, StateAccessError> {
        match &self.hold {
            Hold::Unarmed => Ok(false),
            Hold::Open(armed) if armed.epoch == pinned => {
                Ok(armed.used != 0 || armed.serving || !self.effects.is_empty())
            }
            Hold::Open(_) | Hold::Closed => Err(StateAccessError::Terminated),
        }
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.0.state.lock().request = Request::Idle;
    }
}
