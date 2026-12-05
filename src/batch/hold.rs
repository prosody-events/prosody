//! The hold gate: the session's record of the attempt that can use batch
//! objects, and the channel through which a mid-handler commit asks that
//! attempt to flush them.

use super::table::{Row, Subscription};
use super::{ApplyError, HoldError};
use crate::state::access::StateAccessError;
use crate::state::session::AttemptEpoch;
use parking_lot::Mutex as SyncMutex;
use std::mem::replace;
use std::pin::pin;
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};

/// The hold gate of one session.
///
/// The leaf arms the gate at the start of each attempt with batch
/// definitions, and closes it when the handler call returns. Between the two,
/// the gate is open for the attempt's epoch. Every access checks the gate
/// under its mutex: a use from an ended call, a hook, or a leaked task fails
/// `Terminated`.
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
    /// Admits one commit at a time. A keyed-state commit also holds the
    /// session gate, but `apply` does not require it, so `turn` stays.
    turn: Mutex<()>,
}

/// The view of a session's hold gate from one context clone: the gate and the
/// clone's attempt epoch.
pub struct Holds<'a> {
    gate: &'a HoldGate,
    pinned: AttemptEpoch,
}

/// The row of the open attempt and the definitions that it used.
pub(super) struct Armed {
    row: Row,
    epoch: AttemptEpoch,
    used: u8,
}

#[derive(Default)]
struct State {
    hold: Hold,
    request: Request,
}

#[derive(Default)]
enum Hold {
    /// No attempt with batch definitions ran on this session.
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

    /// Closes the gate and returns the attempt's row. Only the leaf calls it.
    /// A commit that still waits gets `Terminated`.
    pub(super) fn close(&self) -> Option<Armed> {
        let (hold, waits) = {
            let mut state = self.state.lock();
            let waits = matches!(state.request, Request::Asked | Request::Serving);
            if waits {
                state.request = Request::Answered(Err(StateAccessError::Terminated));
            }
            (replace(&mut state.hold, Hold::Closed), waits)
        };
        if waits {
            self.answered.notify_waiters();
        }
        match hold {
            Hold::Open(armed) => Some(armed),
            Hold::Unarmed | Hold::Closed => None,
        }
    }

    /// Waits for a commit's request. Then, under the gate mutex, takes the
    /// request and locks the used slots of the open row with `lock`.
    pub(super) async fn asked<R, L>(&self, lock: L) -> R
    where
        L: Fn(&Row, u8) -> R,
    {
        loop {
            let mut asked = pin!(self.asked.notified());
            asked.as_mut().enable();
            {
                let mut state = self.state.lock();
                if let (Request::Asked, Hold::Open(armed)) = (&state.request, &state.hold) {
                    let held = lock(&armed.row, armed.used);
                    state.request = Request::Serving;
                    return held;
                }
            }
            asked.await;
        }
    }

    /// Answers the request in service, unless its commit dropped it.
    pub(super) fn answer(&self, result: Result<(), ApplyError>) {
        let mut state = self.state.lock();
        if matches!(state.request, Request::Serving) {
            state.request = Request::Answered(result.map_err(StateAccessError::Apply));
            drop(state);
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
            Hold::Open(armed) if !armed.row.is_of(subscription) => {
                return Err(HoldError::Unregistered);
            }
            Hold::Open(armed) if armed.epoch != self.pinned => {
                return Err(HoldError::Terminated);
            }
            Hold::Open(armed) => armed,
        };
        let held = lock(&armed.row).map_err(|_| HoldError::Busy)?;
        armed.used |= 1 << bit;
        Ok(held)
    }

    /// Asks the open attempt to run both phases on each object that it used
    /// so far, and waits for the answer. A mid-handler commit calls it under
    /// the session gate, before it writes. So no other branch of the handler
    /// can change keyed state between the flush and the write. When no
    /// attempt armed the gate, or the open attempt used no object, it returns
    /// at once.
    ///
    /// # Errors
    ///
    /// `Terminated` for a commit outside the open attempt or when the attempt
    /// ends before it answers, and [`StateAccessError::Apply`] when a phase
    /// failed or a guard is alive.
    pub(crate) async fn apply(&self) -> Result<(), StateAccessError> {
        let gate = self.gate;
        if !gate.state.lock().used(self.pinned)? {
            return Ok(());
        }
        let _turn = gate.turn.lock().await;
        {
            let mut state = gate.state.lock();
            if !state.used(self.pinned)? {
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
    pub(super) fn arm(&self, row: Row) {
        self.gate.state.lock().hold = Hold::Open(Armed {
            row,
            epoch: self.pinned,
            used: 0,
        });
    }

    /// The gate.
    pub(super) fn gate(&self) -> &HoldGate {
        self.gate
    }
}

impl Armed {
    /// The row of the attempt.
    pub(super) fn row(&self) -> &Row {
        &self.row
    }

    /// The bits of the definitions that the attempt used.
    pub(super) fn used(&self) -> u8 {
        self.used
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

    /// Whether the attempt of `pinned` used an object. A gate that no attempt
    /// armed has no object to use.
    ///
    /// # Errors
    ///
    /// `Terminated` when the attempt of `pinned` is not open. The handler
    /// call returned, or a later attempt runs, so its batch work can no
    /// longer flush before a commit.
    fn used(&self, pinned: AttemptEpoch) -> Result<bool, StateAccessError> {
        match &self.hold {
            Hold::Unarmed => Ok(false),
            Hold::Open(armed) if armed.epoch == pinned => Ok(armed.used != 0),
            Hold::Open(_) | Hold::Closed => Err(StateAccessError::Terminated),
        }
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.0.state.lock().request = Request::Idle;
    }
}
