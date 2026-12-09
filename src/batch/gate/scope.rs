//! The lifecycle of one event's state, and the check that every handle takes.

use super::{AttemptGate, State};

/// The lifecycle of one event's keyed state and batch work. The attempt gate
/// holds it under its mutex. Only the named transitions on [`AttemptGate`]
/// change it.
///
/// A handle works only while its [`HandleScope`] allows it:
///
/// - A handle from the handler's context works only during the call that got
///   it. The call ends when the handler returns, fails, or drops.
/// - A handle from a middleware's context works until the state closes. After
///   the close it can still read, so the apply hooks see the settled state.
/// - A handle from an earlier attempt, or of an ended event, never works.
///
/// An operation checks its handle when it starts and again before its writes
/// apply. An operation that passed both checks before the call returned can
/// finish after the return.
///
/// `CallLive` occurs only while the batch status is `Open`. A call start sets
/// both, and [`AttemptGate::take_attempt`] ends a live call first.
#[derive(Default)]
pub(super) enum Lifecycle {
    /// A handler call runs. It holds the tickets of its commits.
    CallLive(Tickets),
    /// No handler call runs, and the state is open.
    #[default]
    Idle,
    /// The end of an attempt or settle closed the state.
    Closed,
    /// The event ended. Nothing opens it again.
    Ended,
}

/// When the handles of one context clone work. See [`Lifecycle`].
#[derive(Clone, Copy, Debug)]
pub(crate) enum HandleScope {
    /// A handle of the handler call that started at this epoch.
    Call(Epoch),
    /// A handle of a middleware in the attempt that opened at this epoch.
    Dispatch(Epoch),
}

/// The scope of one handler call. Only [`LiveCall`] makes it, so only the
/// leaf gives a context the call scope.
#[derive(Clone, Copy, Debug)]
pub struct CallScope(Epoch);

/// What a handle of one scope may do now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Access {
    /// The handle may read and write.
    Write,
    /// The handle may only read: the state closed.
    Read,
    /// The handle's scope ended.
    Refused,
}

/// A value of the gate's one counter. It advances at the start of each
/// handler call and at each reset. Only the gate advances it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Epoch(u64);

/// The tickets of one call.
#[derive(Default)]
pub(super) struct Tickets {
    /// The last ticket that a commit took.
    pub(super) asked: u32,
    /// The last ticket that a serve answered. It only grows.
    pub(super) done: u32,
}

/// The guard of one handler call. Its drop returns the call on every exit:
/// a return, an error, a dropped future, or a panic.
pub(crate) struct LiveCall<'a> {
    pub(super) gate: &'a AttemptGate,
    pub(super) call: Epoch,
}

impl Epoch {
    /// The next epoch. It wraps, because 2^64 steps never occur, and a
    /// checked add would be a reachable panic.
    pub(super) fn next(self) -> Self {
        Self(self.0.wrapping_add(1))
    }
}

impl From<CallScope> for HandleScope {
    fn from(CallScope(call): CallScope) -> Self {
        Self::Call(call)
    }
}

impl State {
    /// What a handle of `scope` may do now. See [`Lifecycle`].
    pub(super) fn access(&self, scope: HandleScope) -> Access {
        match (&self.lifecycle, scope) {
            (Lifecycle::CallLive(_), HandleScope::Call(call)) if call == self.epoch => {
                Access::Write
            }
            (Lifecycle::CallLive(_) | Lifecycle::Idle, HandleScope::Dispatch(attempt))
                if attempt == self.opened =>
            {
                Access::Write
            }
            (Lifecycle::Closed, HandleScope::Dispatch(attempt)) if attempt == self.opened => {
                Access::Read
            }
            _ => Access::Refused,
        }
    }

    /// The tickets of the live call, when a handle of `scope` may write in
    /// it.
    pub(super) fn live_tickets(&mut self, scope: HandleScope) -> Option<&mut Tickets> {
        let write = self.access(scope) == Access::Write;
        match &mut self.lifecycle {
            Lifecycle::CallLive(tickets) if write => Some(tickets),
            _ => None,
        }
    }
}

impl LiveCall<'_> {
    /// The scope of the handles of this call.
    pub(crate) fn scope(&self) -> CallScope {
        CallScope(self.call)
    }

    /// The gate of this call.
    pub(in crate::batch) fn gate(&self) -> &AttemptGate {
        self.gate
    }
}

impl Drop for LiveCall<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock();
        if state.epoch == self.call && matches!(state.lifecycle, Lifecycle::CallLive(_)) {
            state.lifecycle = Lifecycle::Idle;
        }
        drop(state);
        self.gate.changed.notify_waiters();
    }
}
