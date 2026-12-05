//! The hold gate: the session's record of the attempt that can use batch
//! objects and hold work, and the tickets through which a mid-handler commit
//! asks that attempt to flush them.

use super::effects::{Effects, Owed};
use super::table::{Row, Subscription};
use super::{ApplyError, HoldError};
use crate::consumer::event_context::EventContext;
use crate::state::access::StateAccessError;
use crate::state::descriptor::Registered;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{AttemptEpoch, LifecycleAccess, OpPermit};
use parking_lot::Mutex;
use std::mem::{replace, take};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, sleep_until};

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
/// The gate also counts lane time: the time in which an attempt of the
/// session waits on a lane. Lane time is the union of the waits, so two
/// concurrent waits count once. It only grows, so each reader subtracts the
/// lane time at its own start. Lane time never counts against a budget: see
/// [`budget`].
///
/// The gate mutex guards only plain data. It never awaits, logs, wakes a
/// task, or runs a hook or foreign code, because clients call it on a foreign
/// event loop or with an interpreter lock held.
#[derive(Default)]
pub struct HoldGate {
    state: Mutex<State>,
    asked: Notify,
    served: Notify,
    /// Wakes the budgets when the last live lane wait ends.
    left: Notify,
}

/// The lane access of one run of the phases: the gate that counts its lane
/// waits, and whether its objects may join a lane.
///
/// Only the end of an attempt may join. An attempt with failure demand, one
/// that requests a result, one that its key's queue held, and a mid-handler
/// commit never join. So a failing key does not fail each group, an answer
/// never waits for another key, and a key with a backlog never pays a linger.
#[derive(Clone, Copy)]
pub struct Share<'a> {
    gate: &'a HoldGate,
    join: bool,
}

/// One live lane wait. Its drop ends the wait.
pub(crate) struct LaneWait<'a>(&'a HoldGate);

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
    /// Whether the key's queue held the session's event.
    queued: bool,
    lane: LaneTime,
    /// The held work of the open attempt. Only a use in the open attempt
    /// changes it. A serve moves its owed work out, and `close` empties it.
    /// It is not a field of `Armed`, because that variant then fails
    /// the enum size lint, and a box costs an allocation in each attempt.
    effects: Effects,
}

/// The lane time of a session. The count and the start stay two fields: a
/// pair type grows the code and still needs a `None` arm in the drop.
#[derive(Default)]
struct LaneTime {
    /// The count of live waits.
    waits: u32,
    /// The start of the live waits.
    since: Option<Instant>,
    /// The total of the waits that ended.
    spent: Duration,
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
    /// The lane access of a run of the phases. `join` is whether the run may
    /// join a lane, per [`Share`].
    pub(super) fn share(&self, join: bool) -> Share<'_> {
        let join = join && !self.state.lock().queued;
        Share { gate: self, join }
    }

    /// Starts a lane wait. It ends when the guard drops.
    pub(super) fn wait(&self) -> LaneWait<'_> {
        let mut state = self.state.lock();
        let lane = &mut state.lane;
        if lane.waits == 0 {
            lane.since = Some(Instant::now());
        }
        lane.waits += 1;
        LaneWait(self)
    }

    /// The session's lane time so far.
    pub(crate) fn lane_time(&self) -> Duration {
        self.state.lock().lane.total(Instant::now())
    }

    /// Completes when `budget` of time outside lane waits passed since
    /// `start`, where the lane time at `start` was `base`. A deadline past
    /// the range of the clock never comes.
    async fn budget(&self, start: Instant, base: Duration, budget: Duration) {
        loop {
            let mut left = pin!(self.left.notified());
            left.as_mut().enable();
            let now = Instant::now();
            let (live, spent) = {
                let state = self.state.lock();
                (
                    state.lane.waits > 0,
                    state.lane.total(now).saturating_sub(base),
                )
            };
            match start.checked_add(budget.saturating_add(spent)) {
                Some(deadline) if now >= deadline => return,
                Some(deadline) if !live => sleep_until(deadline).await,
                // A live lane wait, or a deadline that never comes.
                _ => left.await,
            }
        }
    }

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
        self.served.notify_waiters();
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
        self.served.notify_waiters();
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
    /// far, and waits until the flush ends. When the attempt used no object
    /// and holds no work, it waits only for the serve that is due. When no
    /// attempt armed the gate, it returns at once.
    ///
    /// The permit proves that the cut runs under an exclusive session-gate
    /// hold. Any permit serves, because write admission belongs to the write.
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
            let mut served = pin!(gate.served.notified());
            served.as_mut().enable();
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
            served.await;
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

    /// Marks the session's event as one that the key's queue held.
    pub(crate) fn mark_queued(&self) {
        self.gate.state.lock().queued = true;
    }
}

impl<'a> Share<'a> {
    /// Whether the run may join a lane.
    pub(super) fn join(self) -> bool {
        self.join
    }

    /// Starts a lane wait. It ends when the guard drops.
    pub(super) fn wait(self) -> LaneWait<'a> {
        self.gate.wait()
    }
}

impl Drop for LaneWait<'_> {
    fn drop(&mut self) {
        let ended = {
            let mut state = self.0.state.lock();
            let lane = &mut state.lane;
            lane.waits = lane.waits.saturating_sub(1);
            let ended = lane.waits == 0;
            if ended && let Some(since) = lane.since.take() {
                lane.spent += since.elapsed();
            }
            ended
        };
        if ended {
            self.0.left.notify_waiters();
        }
    }
}

impl LaneTime {
    /// The lane time up to `now`.
    fn total(&self, now: Instant) -> Duration {
        self.spent + self.since.map_or(Duration::ZERO, |since| now - since)
    }
}

/// Measures the lane time of the session of `context` from the call on. A
/// context without a session has none.
pub(crate) fn lane_time<C: EventContext>(context: &C) -> impl Fn() -> Duration + Send + use<C> {
    let (session, base) = lane_start(context);
    move || {
        session.as_ref().map_or(Duration::ZERO, |session| {
            session.holds().gate.lane_time().saturating_sub(base)
        })
    }
}

/// Completes when `budget` of time outside the lane waits of the session of
/// `context` passed. It counts from the call. This is how lane time never
/// counts against the handler timeout or the phase floor.
pub(crate) fn budget<C: EventContext>(
    context: &C,
    budget: Duration,
) -> impl Future<Output = ()> + Send + use<C> {
    let start = Instant::now();
    let (session, base) = lane_start(context);
    async move {
        match session {
            Ok(session) => session.holds().gate.budget(start, base, budget).await,
            // A terminated context has no session, so it counts all time.
            Err(_) => sleep(budget.saturating_sub(start.elapsed())).await,
        }
    }
}

/// Runs `work` inside one lane wait of the session of `context`.
#[cfg(test)]
pub(crate) async fn in_lane<C: EventContext, F: Future>(context: &C, work: F) -> F::Output {
    let session = context.state(Registered::new(LifecycleAccess));
    let _wait = session.as_ref().map(|session| session.holds().gate.wait());
    work.await
}

/// The session of `context`, and its lane time now.
fn lane_start<C: EventContext>(context: &C) -> (Result<C::State, StateAccessError>, Duration) {
    let session = context.state(Registered::new(LifecycleAccess));
    let base = session
        .as_ref()
        .map_or(Duration::ZERO, |session| session.holds().gate.lane_time());
    (session, base)
}
