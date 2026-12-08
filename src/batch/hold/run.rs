//! The run state of a hold gate: what the calls of a run report to the fold,
//! and the run's clock.
//!
//! A run keeps its gate open from its first call to its end. Between two
//! calls, [`super::Holds::next_call`] moves the open attempt to the next
//! call's epoch, so a handle of an earlier call fails `Terminated`.

use super::{Hold, HoldGate};
use crate::batch::tables::{Locked, Tables};
use crate::consumer::event_context::EventContext;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use std::time::Duration;

/// The state of the session's run.
///
/// The calls of a run leave at least half of the handler timeout to the end.
/// A call after the first starts only while two sums stay under half the
/// budget: the time of the calls so far, and one more call as long as the
/// longest.
///
/// The run state lives on the hold gate, because every handle and the timeout
/// layer reach that gate. A typed run session would add a second session type
/// to every handle, and a budget argument would pass through every run layer.
#[derive(Default)]
pub(super) struct RunState {
    /// Whether a call asked for a mid-handler `commit()` or `rollback()`.
    pub(super) refused: bool,
    /// Whether a used batch object reached its limit.
    at_limit: bool,
    /// The calls of the run that returned.
    pub(super) calls: usize,
    /// The handler timeout, which the first call sets.
    budget: Option<Duration>,
    /// The time of the calls so far.
    spent: Duration,
    /// The time of the longest call so far.
    longest: Duration,
}

/// The run view of a hold gate.
#[derive(Clone, Copy)]
pub(crate) struct RunGate<'a>(pub(super) &'a HoldGate);

impl RunGate<'_> {
    /// Puts the session in a run. The fold of a run calls it once, before
    /// the run's first call.
    pub(crate) fn open_run(self) {
        self.0.state.lock().run = Some(RunState::default());
    }

    /// Marks a refused `commit()` or `rollback()`. Returns whether the
    /// session is in a run.
    pub(crate) fn refuse_in_run(self) -> bool {
        self.with_run(|run| run.refused = true).is_some()
    }

    /// Whether a call of the run asked for a mid-handler `commit()` or
    /// `rollback()`.
    pub(crate) fn run_refused(self) -> bool {
        self.with_run(|run| run.refused).unwrap_or(false)
    }

    /// Counts one call of the run that returned, and locks the used slots of
    /// the open attempt in `tables`. Gives the calls of the run so far, or
    /// zero outside a run.
    pub(in crate::batch) fn end_call<T: Tables>(self, tables: &T) -> (Locked<T>, usize) {
        let mut state = self.0.state.lock();
        let calls = state.run.as_mut().map_or(0, |run| {
            run.calls += 1;
            run.calls
        });
        let locked = match &state.hold {
            Hold::Open(armed) => armed.lock(tables),
            Hold::Unarmed | Hold::Closed { .. } => Default::default(),
        };
        (locked, calls)
    }

    /// Marks that a used batch object of the run reached its limit.
    pub(in crate::batch) fn reach_limit(self) {
        self.with_run(|run| run.at_limit = true);
    }

    /// Whether a used batch object of the run reached its limit.
    pub(crate) fn at_limit(self) -> bool {
        self.with_run(|run| run.at_limit).unwrap_or(false)
    }

    /// The time that the next call of the run may take. The first call sets
    /// the run's budget to `timeout` and gets all of it. A later call gets
    /// what is left of half the budget.
    pub(crate) fn call_allowance(self, timeout: Duration) -> Duration {
        self.with_run(|run| match run.budget {
            None => *run.budget.insert(timeout),
            Some(budget) => (budget / 2).saturating_sub(run.spent),
        })
        .unwrap_or(timeout)
    }

    /// The time that the end of the run may take: what is left of the
    /// budget.
    pub(crate) fn end_allowance(self, timeout: Duration) -> Duration {
        self.with_run(|run| run.budget.unwrap_or(timeout).saturating_sub(run.spent))
            .unwrap_or(timeout)
    }

    /// Adds the time of one call of the run.
    pub(crate) fn record_call(self, elapsed: Duration) {
        self.with_run(|run| {
            run.spent += elapsed;
            run.longest = run.longest.max(elapsed);
        });
    }

    /// Whether the run admits another call, per [`RunState`].
    pub(crate) fn admits_call(self) -> bool {
        self.with_run(|run| {
            run.budget
                .is_none_or(|budget| run.spent + run.longest < budget / 2)
        })
        .unwrap_or(true)
    }

    /// Calls `f` on the session's run under the gate mutex. A session outside
    /// a run gets `None`.
    fn with_run<R>(self, f: impl FnOnce(&mut RunState) -> R) -> Option<R> {
        self.0.state.lock().run.as_mut().map(f)
    }
}

/// Calls `read` on the run view of the session of `context`. A context
/// without a session has no gate, and gets `None`.
pub(crate) fn with_gate<C: EventContext, R>(
    context: &C,
    read: impl FnOnce(RunGate<'_>) -> R,
) -> Option<R> {
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        return None;
    };
    Some(read(session.holds().run_gate()))
}
