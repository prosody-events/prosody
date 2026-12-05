//! The hold gate: the session's record of the attempt that can use batch
//! objects and hold work, and the tickets through which a mid-handler commit
//! asks that attempt to flush them.

use super::effects::{Effects, Owed};
use super::table::{Row, Subscription};
use super::{ApplyError, HoldError};
use crate::state::access::StateAccessError;
use crate::state::session::{AttemptEpoch, OpPermit};
use parking_lot::Mutex;
use std::mem::{replace, take};
use std::pin::pin;
use std::sync::Arc;
use tokio::sync::Notify;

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
/// A mid-handler commit takes a ticket, and the leaf serves the tickets in
/// order. Each serve moves the held work out and flushes it with the used
/// objects. A commit returns `Ok` only after the serves up to its ticket
/// succeeded. The first failed serve fails the attempt, and each later commit
/// of the attempt fails with the same error. Two commits of one session never
/// run together, because each holds an exclusive session-gate permit. A
/// commit that drops cancels only its wait. Its serve still runs, and a later
/// commit waits for that serve.
///
/// The gate mutex guards only plain data. It never awaits, logs, wakes a
/// task, or runs a hook or foreign code, because clients call it on a foreign
/// event loop or with an interpreter lock held.
#[derive(Default)]
pub(crate) struct HoldGate {
    state: Mutex<State>,
    asked: Notify,
    answered: Notify,
}

/// The view of a session's hold gate from one context clone: the gate and the
/// clone's attempt epoch.
pub struct Holds<'a> {
    gate: &'a HoldGate,
    pinned: AttemptEpoch,
}

/// The ticket of the latest commit that asked for a serve. Only the gate mints
/// one, from the count of asked tickets, and a serve answers it by value. So a
/// serve answers only the ticket that it took, and only once.
pub(super) struct Ticket(u32);

/// The open attempt: its row, the definitions that it used, and its tickets.
/// Only an attempt of a subscription with definitions has a row. The leaf
/// reads the fields itself, because a shared lock method costs more lines
/// than it saves.
pub(super) struct Armed {
    pub(super) row: Option<Row>,
    epoch: AttemptEpoch,
    pub(super) used: u8,
    /// The last ticket that a commit took.
    asked: u32,
    /// The last ticket that a serve answered, or the error of the first serve
    /// that failed. It only grows, and an error never changes.
    done: Result<u32, ApplyError>,
}

#[derive(Default)]
struct State {
    hold: Hold,
    /// The held work of the open attempt. Only a use in the open attempt
    /// changes it. A serve moves its owed work out, and `close` empties it.
    /// It is not a field of `Armed`, because that variant then fails
    /// the enum size lint, and a box costs an allocation in each attempt.
    effects: Effects,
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

impl HoldGate {
    /// The view from a context clone pinned at `pinned`.
    pub(crate) fn holds(&self, pinned: AttemptEpoch) -> Holds<'_> {
        Holds { gate: self, pinned }
    }

    /// Closes the gate and returns the attempt's row and the work that no
    /// serve moved out. Only the leaf calls it. A commit that still waits
    /// gets `Terminated`.
    pub(super) fn close(&self) -> Option<(Armed, Owed)> {
        let (hold, owed) = {
            let mut state = self.state.lock();
            (
                replace(&mut state.hold, Hold::Closed),
                take(&mut state.effects).take_owed(),
            )
        };
        self.answered.notify_waiters();
        match hold {
            Hold::Open(armed) => Some((armed, owed)),
            Hold::Unarmed | Hold::Closed => None,
        }
    }

    /// Waits for a ticket that no serve answered. Then, under the gate
    /// mutex, locks the used slots of the open row with `lock` and moves the
    /// held work out. Returns the last ticket, which the serve answers.
    pub(super) async fn asked<R, L>(&self, lock: L) -> (R, Owed, Ticket)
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
                if let Hold::Open(armed) = &state.hold
                    && armed.done.is_ok_and(|done| done < armed.asked)
                {
                    let held = armed
                        .row
                        .as_ref()
                        .map_or_else(R::default, |row| lock(row, armed.used));
                    return (held, state.effects.take_owed(), Ticket(armed.asked));
                }
            }
            asked.await;
        }
    }

    /// Records the end of the serve of `ticket`, and its error if it
    /// `failed`, and wakes the commits that wait. The leaf ends each serve
    /// before it closes the gate, so the attempt is still open.
    pub(super) fn served(&self, Ticket(ticket): Ticket, failed: Option<ApplyError>) {
        if let Hold::Open(armed) = &mut self.state.lock().hold {
            armed.done = armed
                .done
                .and_then(|done| failed.map_or(Ok(done.max(ticket)), Err));
        }
        self.answered.notify_waiters();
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

    /// Flushes the held work and each object that the open attempt used so
    /// far, and waits until the flush ends. A mid-handler commit calls it
    /// before it writes. The permit proves that the cut runs under an
    /// exclusive hold of a session gate. Any permit serves, because write
    /// admission belongs to the write. The caller must hold this session's
    /// permit until its write ends. When no attempt armed the gate, it returns
    /// at once.
    /// When the open attempt used no object and holds no work, the commit waits
    /// only for the serve that is due.
    ///
    /// # Errors
    ///
    /// `Terminated` for a commit outside the open attempt, or when the
    /// handler call returns before the commit sees the serve of its ticket.
    /// [`StateAccessError::Apply`] when that serve or an earlier one failed
    /// or found a live guard.
    pub(crate) async fn commit(&self, _permit: &OpPermit<'_>) -> Result<(), StateAccessError> {
        let gate = self.gate;
        let mut ticket = None;
        loop {
            let mut answered = pin!(gate.answered.notified());
            answered.as_mut().enable();
            {
                let mut guard = gate.state.lock();
                let state = &mut *guard;
                let armed = match &mut state.hold {
                    Hold::Unarmed => return Ok(()),
                    Hold::Open(armed) if armed.epoch == self.pinned => armed,
                    Hold::Open(_) | Hold::Closed => return Err(StateAccessError::Terminated),
                };
                let done = armed.done?;
                let ticket = *ticket.get_or_insert_with(|| {
                    if armed.used != 0 || !state.effects.is_empty() {
                        armed.asked += 1;
                    }
                    armed.asked
                });
                if done >= ticket {
                    return Ok(());
                }
            }
            gate.asked.notify_waiters();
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
            asked: 0,
            done: Ok(0),
        });
    }

    /// The gate.
    pub(super) fn gate(&self) -> &HoldGate {
        self.gate
    }
}
