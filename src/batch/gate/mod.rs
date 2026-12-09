//! The attempt gate: the session's record of the attempt that can use batch
//! objects and hold work, and the tickets through which a checkpoint asks
//! that attempt to flush them.

use super::held::{HeldWork, Unflushed};
use super::table::{BatchRegistration, Row};
use super::tables::{Locked, Tables};
use super::{BatchAccessError, FlushError};
use crate::consumer::event_context::EventContext;
use crate::state::access::StateAccessError;
use crate::state::descriptor::Registered;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{AttemptEpoch, LifecycleAccess, OpPermit};
use futures::future::OptionFuture;
use parking_lot::Mutex;
use run::RunState;
use std::marker::PhantomData;
use std::mem::take;
use std::pin::pin;
use std::sync::Arc;
use tokio::sync::Notify;
use tokio::time::Instant;

/// The attempt gate of one session.
///
/// The leaf arms the gate at the start of each attempt, and closes it when
/// the handler call returns. Between the two, the gate is open for the
/// attempt's epoch, and it holds the attempt's sends and timer calls. Every
/// access checks the gate under its mutex: a use from an ended call, a hook,
/// or a leaked task fails `Terminated`.
///
/// A guard starts only under the gate mutex while the gate is open. An
/// access that waits for a slot lock checks the gate again after the wait.
/// So after the close, no new guard can appear, and the leaf sees each live
/// guard.
///
/// A checkpoint takes a ticket, and the leaf serves the tickets in order,
/// beside each call of a single attempt or a run. Each serve moves the held
/// work out and flushes it with the used objects. A checkpoint returns `Ok`
/// only after the serves up to its ticket succeeded. The first failed serve
/// fails the attempt, and each later checkpoint of the attempt fails with the
/// same error. Two checkpoints of one session never run together, because
/// each holds an exclusive session-gate permit. A checkpoint's steps run on
/// their own task, so its serve still runs when its caller drops it.
///
/// The gate records the phase start that [`phase_start`] reads.
///
/// The gate mutex guards only plain data. It never awaits, logs, wakes a
/// task, or runs a hook or client code, because clients call it on a client
/// event loop or with an interpreter lock held.
#[derive(Default)]
pub struct AttemptGate {
    state: Mutex<State>,
    asked: Notify,
    served: Notify,
}

/// Whether the objects of one pass of the phases may join a merger, and the
/// count of messages that gave them work.
///
/// Only the end of an attempt may join. An attempt with failure demand, one
/// that requests a result, and a checkpoint never join. So a failing
/// key does not fail each group, and an answer never waits for another key.
/// Do not exclude a key with a backlog. Under load most keys have one, and
/// their attempts gain most from a shared flush.
///
/// The default never joins. Only [`AttemptGate::close`] makes a `Sharing` that may
/// join, so a merger wait occurs only in the phases at the end of an attempt,
/// and never counts as handler time.
#[derive(Clone, Copy, Default)]
pub struct Sharing {
    /// The messages of the attempt: one for a single event, and the calls of
    /// a run.
    messages: Option<usize>,
}

/// The view of a session's attempt gate from one context clone: the gate and the
/// clone's attempt epoch.
pub struct AttemptView<'a> {
    gate: &'a AttemptGate,
    pinned: AttemptEpoch,
}

/// Shows that the held work of the running call flushed under a session-gate
/// hold. It borrows the permit, so the gate stays held until the checkpoint
/// that takes it ends. Only [`AttemptView::flush`] makes it.
#[must_use]
pub(crate) struct Emptied<'p> {
    /// The messages of the run whose calls returned, which the flush reads in
    /// the lock section that ends it. So they never include the running
    /// call. `None` outside a run, in its first call, and for a gate that no
    /// attempt armed.
    pub(crate) returned: Option<EarlierCalls>,
    permit: PhantomData<&'p ()>,
}

/// The ticket of the latest checkpoint that asked for a serve. Only the gate
/// mints one, from the count of asked tickets, and a serve answers it by value.
/// So a serve answers only the ticket that it took, and only once.
pub(super) struct Ticket(u32);

/// The open attempt: its row, the definitions that it used, and the tickets
/// of its running call. Only an attempt of a subscription with definitions
/// has a row.
pub(super) struct OpenAttempt {
    pub(super) row: Option<Row>,
    /// The epoch of the run's latest call.
    epoch: AttemptEpoch,
    pub(super) used: u8,
    /// The error of the first serve that failed. It never changes.
    failed: Option<FlushError>,
    /// The tickets of the call that runs. `None` from the return of a call to
    /// the start of the next call, so a use in that time fails `Terminated`.
    tickets: Option<Tickets>,
}

/// The tickets of one call.
#[derive(Default)]
struct Tickets {
    /// The last ticket that a checkpoint took.
    asked: u32,
    /// The last ticket that a serve answered. It only grows.
    done: u32,
}

#[derive(Default)]
struct State {
    status: AttemptStatus,
    /// The run of the session, from its first call to its end.
    run: Option<RunState>,
    /// The held work of the open attempt. Only a use in the open attempt
    /// changes it. A serve moves its owed work out, and `close` empties it.
    /// It is not a field of `OpenAttempt`, because that variant then fails
    /// the enum size lint, and a box costs an allocation in each attempt.
    effects: HeldWork,
}

#[derive(Default)]
enum AttemptStatus {
    /// No attempt ran on this session.
    #[default]
    NotStarted,
    /// The attempt's handler call runs.
    Open(OpenAttempt),
    /// The handler call of the attempt at `epoch` returned at `start`.
    Closed { epoch: AttemptEpoch, start: Instant },
}

impl AttemptGate {
    /// The view from a context clone pinned at `pinned`.
    pub(crate) fn attempt_view(&self, pinned: AttemptEpoch) -> AttemptView<'_> {
        AttemptView { gate: self, pinned }
    }

    /// The run view of the gate.
    pub(crate) fn run_view(&self) -> RunView<'_> {
        RunView(self)
    }

    /// Closes the gate of the open attempt, records the start of its phases,
    /// and returns the attempt's row, the work that no serve moved out, and
    /// the [`Sharing`] of its phases. A gate without an open attempt stays as
    /// it is. Only the leaf calls it. A checkpoint that still waits gets
    /// `Terminated`.
    pub(super) fn close(&self) -> Option<(OpenAttempt, Unflushed, Sharing)> {
        let closed = {
            let mut state = self.state.lock();
            let owed = take(&mut state.effects).take_unflushed();
            match take(&mut state.status) {
                AttemptStatus::Open(armed) => {
                    let (epoch, start) = (armed.epoch, Instant::now());
                    state.status = AttemptStatus::Closed { epoch, start };
                    let messages = Some(state.run.as_ref().map_or(1, |run| run.calls));
                    Some((armed, owed, Sharing { messages }))
                }
                hold => {
                    state.status = hold;
                    None
                }
            }
        };
        self.served.notify_waiters();
        closed
    }

    /// Waits for a ticket that no serve answered. Then, under the gate
    /// mutex, locks the used slots of the open row in `tables` and moves the
    /// held work out. Returns the last ticket, which the serve answers.
    pub(super) async fn asked<T: Tables>(&self, tables: &T) -> (Locked<T>, Unflushed, Ticket) {
        loop {
            let mut asked = pin!(self.asked.notified());
            asked.as_mut().enable();
            {
                let mut guard = self.state.lock();
                let state = &mut *guard;
                if let AttemptStatus::Open(armed) = &state.status
                    && armed.failed.is_none()
                    && let Some(tickets) = &armed.tickets
                    && tickets.done < tickets.asked
                {
                    let ticket = Ticket(tickets.asked);
                    return (armed.lock(tables), state.effects.take_unflushed(), ticket);
                }
            }
            asked.await;
        }
    }

    /// Records the end of the serve of `ticket`, and its error if it
    /// `failed`, and wakes the checkpoints that wait. The leaf ends each serve
    /// before it closes the gate, so the attempt is still open.
    pub(super) fn served(&self, Ticket(ticket): Ticket, failed: Option<FlushError>) {
        if let AttemptStatus::Open(armed) = &mut self.state.lock().status {
            armed.failed = armed.failed.or(failed);
            if let Some(tickets) = &mut armed.tickets {
                tickets.done = tickets.done.max(ticket);
            }
        }
        self.served.notify_waiters();
    }
}

impl OpenAttempt {
    /// Whether a use from a context pinned at `pinned` is a use of this
    /// attempt's running call.
    fn is_current_call(&self, pinned: AttemptEpoch) -> bool {
        self.epoch == pinned && self.tickets.is_some()
    }

    /// Locks the used slots of the attempt's row in `tables`. An attempt
    /// without a row locks nothing.
    pub(super) fn lock<T: Tables>(&self, tables: &T) -> Locked<T> {
        (self.row.as_ref()).map_or_else(Default::default, |row| tables.lock(row, self.used))
    }
}

impl<'a> AttemptView<'a> {
    /// The run view of the gate.
    pub(crate) fn run_view(&self) -> RunView<'a> {
        self.gate.run_view()
    }

    /// The gate itself, for the lease of an attempt or a run.
    pub(in crate::batch) fn gate(&self) -> &'a AttemptGate {
        self.gate
    }

    /// Whether the gate is open: a run's earlier call armed it, and its end
    /// has not closed it.
    pub(in crate::batch) fn is_open(&self) -> bool {
        matches!(self.gate.state.lock().status, AttemptStatus::Open(_))
    }

    /// Moves the open attempt to this view's epoch, the epoch of the run's
    /// next call. The permit witnesses the held session gate.
    pub(crate) fn next_call(&self, _permit: &OpPermit<'_>) {
        if let AttemptStatus::Open(armed) = &mut self.gate.state.lock().status {
            armed.epoch = self.pinned;
            armed.tickets = Some(Tickets::default());
        }
    }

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
        subscription: &Arc<BatchRegistration>,
        bit: u8,
        lock: L,
    ) -> Result<R, BatchAccessError>
    where
        L: FnOnce(&Row) -> Result<R, E>,
    {
        let mut state = self.gate.state.lock();
        let armed = match &mut state.status {
            AttemptStatus::NotStarted => return Err(BatchAccessError::Unregistered),
            AttemptStatus::Closed { .. } => return Err(BatchAccessError::Terminated),
            AttemptStatus::Open(armed) => armed,
        };
        let Some(row) = armed.row.as_ref().filter(|row| row.is_of(subscription)) else {
            return Err(BatchAccessError::Unregistered);
        };
        if !armed.is_current_call(self.pinned) {
            return Err(BatchAccessError::Terminated);
        }
        let held = lock(row).map_err(|_| BatchAccessError::Busy)?;
        armed.used |= 1 << bit;
        Ok(held)
    }

    /// Changes the held work of the open attempt with `change`, under the
    /// gate mutex.
    ///
    /// # Errors
    ///
    /// `Terminated` for a use outside the open attempt.
    pub(super) fn effects<R, F>(&self, change: F) -> Result<R, BatchAccessError>
    where
        F: FnOnce(&mut HeldWork) -> R,
    {
        let mut guard = self.gate.state.lock();
        let state = &mut *guard;
        match &state.status {
            AttemptStatus::Open(armed) if armed.is_current_call(self.pinned) => {
                Ok(change(&mut state.effects))
            }
            AttemptStatus::NotStarted | AttemptStatus::Open(_) | AttemptStatus::Closed { .. } => {
                Err(BatchAccessError::Terminated)
            }
        }
    }

    /// Flushes the held work and each object that the open attempt used so
    /// far, and waits until the flush ends. When the attempt used no object
    /// and holds no work, it waits only for the serve that is due. When no
    /// attempt armed the gate, it returns at once.
    ///
    /// The permit proves that the flush runs under an exclusive session-gate
    /// hold. Any permit serves, because write admission belongs to the write.
    ///
    /// # Errors
    ///
    /// `Terminated` for a checkpoint outside the running call, or when the
    /// call returns before the checkpoint sees the serve of its ticket.
    /// [`StateAccessError::Flush`] when that serve or an earlier one failed
    /// or found a live guard.
    pub(crate) async fn flush<'p>(
        &self,
        _permit: &'p OpPermit<'_>,
    ) -> Result<Emptied<'p>, StateAccessError> {
        let gate = self.gate;
        let mut ticket = None;
        loop {
            let mut served = pin!(gate.served.notified());
            served.as_mut().enable();
            {
                let mut guard = gate.state.lock();
                let state = &mut *guard;
                let emptied = || Emptied {
                    returned: state.run.as_ref().and_then(RunState::returned),
                    permit: PhantomData,
                };
                let armed = match &mut state.status {
                    AttemptStatus::NotStarted => return Ok(emptied()),
                    AttemptStatus::Open(armed) => armed,
                    AttemptStatus::Closed { .. } => return Err(StateAccessError::Terminated),
                };
                let Some(tickets) = armed
                    .tickets
                    .as_mut()
                    .filter(|_| armed.epoch == self.pinned)
                else {
                    return Err(StateAccessError::Terminated);
                };
                if let Some(error) = armed.failed {
                    return Err(error.into());
                }
                let ticket = *ticket.get_or_insert_with(|| {
                    if armed.used != 0 || !state.effects.is_empty() {
                        tickets.asked += 1;
                    }
                    tickets.asked
                });
                if tickets.done >= ticket {
                    return Ok(emptied());
                }
            }
            gate.asked.notify_waiters();
            served.await;
        }
    }

    /// Claims a row of the subscription of `tables`, and opens the gate for
    /// this view's attempt with it. Only the leaf calls it: at the start of a
    /// single attempt, and at the first call of a run. The attempt's end, a
    /// run's end, `abort`, or `clear` closes it, so no earlier attempt is open.
    pub(super) async fn start_attempt<T: Tables>(&self, tables: &T) {
        let row = OptionFuture::from(tables.subscription().map(BatchRegistration::claim)).await;
        let mut state = self.gate.state.lock();
        state.status = AttemptStatus::Open(OpenAttempt {
            row,
            epoch: self.pinned,
            used: 0,
            failed: None,
            tickets: Some(Tickets::default()),
        });
    }
}

impl Sharing {
    /// This share, which joins only when `join` also lets it.
    pub(super) fn only_if(self, join: bool) -> Self {
        Self {
            messages: self.messages.filter(|_| join),
        }
    }

    /// The count of messages of a share that may join a merger, or `None`.
    pub(super) fn messages(self) -> Option<usize> {
        self.messages
    }
}

/// When the phases of the attempt of `context` started: when its handler
/// call returned. `None` while the call runs, before the attempt, and for a
/// context without a session.
///
/// The phases at the end of the attempt are phase time. The handler timeout
/// never cuts them, and telemetry never counts them as handler time, because
/// both read this start. The epoch check keeps the phase start of an earlier
/// attempt of the session from counting for the next one.
pub(crate) fn phase_start<C: EventContext>(context: &C) -> Option<Instant> {
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        return None;
    };
    let holds = session.attempt_view();
    match holds.gate.state.lock().status {
        AttemptStatus::Closed { epoch, start } if epoch == holds.pinned => Some(start),
        AttemptStatus::NotStarted | AttemptStatus::Open(_) | AttemptStatus::Closed { .. } => None,
    }
}

mod run;

pub(crate) use run::{EarlierCalls, RunView, with_run_view};
