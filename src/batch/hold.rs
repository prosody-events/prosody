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
/// The gate mutex guards only plain data. It never awaits, logs, or runs a
/// hook or foreign code, because clients call it on a foreign event loop or
/// with an interpreter lock held.
pub struct HoldGate {
    state: SyncMutex<State>,
    asked: Notify,
    answered: Notify,
    turn: Mutex<()>,
}

/// The view of a session's hold gate from one context clone: the gate and the
/// clone's attempt epoch.
pub struct Holds<'a> {
    gate: &'a HoldGate,
    pinned: AttemptEpoch,
}

/// The row of the open attempt and the definitions that it used.
pub(crate) struct Armed {
    row: Row,
    epoch: AttemptEpoch,
    used: u8,
}

#[derive(Default)]
struct State {
    hold: Hold,
    request: Request,
    tickets: u64,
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

/// The state of a mid-handler commit's request. A ticket names each request,
/// so an answer reaches only the request that it answers.
#[derive(Default)]
enum Request {
    #[default]
    Idle,
    Asked(u64),
    Serving(u64),
    Answered(u64, Result<(), StateAccessError>),
}

/// Clears a request that its commit dropped.
struct Pending<'a> {
    gate: &'a HoldGate,
    ticket: u64,
}

impl HoldGate {
    /// An unarmed gate.
    pub(crate) fn new() -> Self {
        Self {
            state: SyncMutex::default(),
            asked: Notify::new(),
            answered: Notify::new(),
            turn: Mutex::new(()),
        }
    }

    /// The view from a context clone pinned at `pinned`.
    pub(crate) fn holds(&self, pinned: AttemptEpoch) -> Holds<'_> {
        Holds { gate: self, pinned }
    }

    /// Opens the gate for the attempt at `epoch` with its claimed `row`. Only
    /// the leaf calls it, at the start of an attempt. The leaf closes the gate
    /// on every exit, so no earlier attempt is open.
    pub(crate) fn arm(&self, row: Row, epoch: AttemptEpoch) {
        self.state.lock().hold = Hold::Open(Armed {
            row,
            epoch,
            used: 0,
        });
    }

    /// Closes the gate and returns the attempt's row. Only the leaf calls it.
    /// A commit that still waits gets `Terminated`.
    pub(crate) fn close(&self) -> Option<Armed> {
        let mut state = self.state.lock();
        if let Request::Asked(ticket) | Request::Serving(ticket) = state.request {
            state.request = Request::Answered(ticket, Err(StateAccessError::Terminated));
            self.answered.notify_waiters();
        }
        match replace(&mut state.hold, Hold::Closed) {
            Hold::Open(armed) => Some(armed),
            Hold::Unarmed | Hold::Closed => None,
        }
    }

    /// Asks the open attempt to run both phases on each object that it used
    /// so far, and waits for the answer. A mid-handler commit calls it before
    /// it writes. When the attempt of `pinned` is not open or used no object,
    /// it returns at once, and the commit's own gate decides.
    ///
    /// # Errors
    ///
    /// `Terminated` when the attempt ends before it answers, and
    /// [`StateAccessError::Apply`] when a phase failed or a guard is alive.
    pub(crate) async fn apply(&self, pinned: AttemptEpoch) -> Result<(), StateAccessError> {
        if !self.state.lock().used(pinned) {
            return Ok(());
        }
        let _turn = self.turn.lock().await;
        let ticket = {
            let mut state = self.state.lock();
            if !state.used(pinned) {
                return Ok(());
            }
            state.tickets += 1;
            state.request = Request::Asked(state.tickets);
            state.tickets
        };
        let _pending = Pending { gate: self, ticket };
        self.asked.notify_waiters();
        loop {
            let mut answered = pin!(self.answered.notified());
            answered.as_mut().enable();
            if let Some(result) = self.state.lock().take_answer(ticket) {
                return result;
            }
            answered.await;
        }
    }

    /// Waits for a commit's request. Then, under the gate mutex, takes the
    /// request and locks the used slots of the open row with `lock`.
    pub(crate) async fn asked<R, L>(&self, lock: L) -> (u64, R)
    where
        L: Fn(u32, u8) -> R,
    {
        loop {
            let mut asked = pin!(self.asked.notified());
            asked.as_mut().enable();
            {
                let mut state = self.state.lock();
                if let (Request::Asked(ticket), Hold::Open(armed)) = (&state.request, &state.hold) {
                    let (ticket, held) = (*ticket, lock(armed.row.index(), armed.used));
                    state.request = Request::Serving(ticket);
                    return (ticket, held);
                }
            }
            asked.await;
        }
    }

    /// Answers the request `ticket`, unless its commit dropped it.
    pub(crate) fn answer(&self, ticket: u64, result: Result<(), ApplyError>) {
        let mut state = self.state.lock();
        if matches!(state.request, Request::Serving(serving) if serving == ticket) {
            state.request = Request::Answered(ticket, result.map_err(StateAccessError::Apply));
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
    pub(crate) fn lock<R, E, L>(
        &self,
        subscription: &Arc<Subscription>,
        bit: u8,
        lock: L,
    ) -> Result<R, HoldError>
    where
        L: FnOnce(u32) -> Result<R, E>,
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
        let held = lock(armed.row.index()).map_err(|_| HoldError::Busy)?;
        armed.used |= 1 << bit;
        Ok(held)
    }

    /// See [`HoldGate::apply`].
    pub(crate) async fn apply(&self) -> Result<(), StateAccessError> {
        self.gate.apply(self.pinned).await
    }

    /// See [`HoldGate::arm`].
    pub(crate) fn arm(&self, row: Row) {
        self.gate.arm(row, self.pinned);
    }

    /// The gate.
    pub(crate) fn gate(&self) -> &HoldGate {
        self.gate
    }
}

impl Armed {
    /// The row of the attempt.
    pub(crate) fn row(&self) -> u32 {
        self.row.index()
    }

    /// The bits of the definitions that the attempt used.
    pub(crate) fn used(&self) -> u8 {
        self.used
    }
}

impl State {
    /// Takes the answer to the request `ticket`, if it came.
    fn take_answer(&mut self, ticket: u64) -> Option<Result<(), StateAccessError>> {
        match replace(&mut self.request, Request::Idle) {
            Request::Answered(answered, result) if answered == ticket => Some(result),
            other => {
                self.request = other;
                None
            }
        }
    }

    /// Whether the attempt of `pinned` is open and used an object.
    fn used(&self, pinned: AttemptEpoch) -> bool {
        matches!(&self.hold, Hold::Open(armed) if armed.epoch == pinned && armed.used != 0)
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock();
        if let Request::Asked(ticket) | Request::Serving(ticket) | Request::Answered(ticket, _) =
            state.request
            && ticket == self.ticket
        {
            state.request = Request::Idle;
        }
    }
}
