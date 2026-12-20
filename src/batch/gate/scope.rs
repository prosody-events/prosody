//! The lifecycle of one event's state, and the check that every handle takes.

use super::serve::CommitKind;
use super::{AttemptGate, State};
use std::mem::take;

/// The lifecycle of one event's keyed state and batch work. The attempt gate
/// holds it under its mutex. Only the transitions on [`AttemptGate`] and the
/// drop of [`LiveCall`] change it.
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
/// `InCall` occurs only while the batch status is `Open`. A call start sets
/// both, and the leaf drops each [`LiveCall`] before it takes the attempt.
#[derive(Default)]
pub(super) enum Lifecycle {
    /// A handler call runs. It holds the tickets of its commits.
    InCall(Tickets),
    /// No handler call runs. A middleware handle may write.
    #[default]
    Idle,
    /// The end of an attempt or settle closed the state.
    Closed,
    /// The event ended. No transition changes it after this.
    Ended,
}

/// When the handles of one context clone work. See [`Lifecycle`].
#[derive(Clone, Copy, Debug)]
pub(crate) enum HandleScope {
    /// A handle of one handler call.
    Call(CallScope),
    /// A handle of a middleware in one attempt.
    Middleware(MiddlewareScope),
}

/// The scope of one handler call. Only [`LiveCall`] makes it, so only the
/// leaf gives a context the call scope.
#[derive(Clone, Copy, Debug)]
pub struct CallScope(pub(super) Epoch);

/// The middleware scope of the attempt that started at this epoch. Only the
/// gate makes it: for a new session, or with a `DispatchProof`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct MiddlewareScope(pub(super) Epoch);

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
pub(super) struct Epoch(u64);

/// The tickets of one call.
#[derive(Default)]
pub(super) struct Tickets {
    /// The last ticket that a commit took.
    pub(super) asked: u32,
    /// The last ticket that a serve answered. It only grows.
    pub(super) done: u32,
    /// The commit of the last ticket. The session gate lets one commit
    /// flush at a time, so each ticket has one kind.
    pub(super) kind: CommitKind,
    /// Whether the serve of the last ticket left an open Kafka transaction
    /// that its commit did not take yet. The commit takes it at once when it
    /// sees the serve. A call that returns before then fails the attempt.
    pub(super) untaken: bool,
}

/// The guard of one handler call. Its drop ends the call on every exit: a
/// return, an error, a dropped future, or a panic.
pub(crate) struct LiveCall<'a> {
    pub(in crate::batch) gate: &'a AttemptGate,
    pub(super) call: Epoch,
}

impl Epoch {
    /// The next epoch. It wraps without a check, because it never reaches
    /// 2^64 steps.
    pub(super) fn next(self) -> Self {
        Self(self.0.wrapping_add(1))
    }
}

impl State {
    /// What a handle of `scope` may do now. See [`Lifecycle`].
    pub(super) fn access(&self, scope: HandleScope) -> Access {
        match (&self.lifecycle, scope) {
            (Lifecycle::InCall(_), HandleScope::Call(CallScope(call))) if call == self.epoch => {
                Access::Write
            }
            (
                Lifecycle::InCall(_) | Lifecycle::Idle,
                HandleScope::Middleware(MiddlewareScope(attempt)),
            ) if attempt == self.opened => Access::Write,
            (Lifecycle::Closed, HandleScope::Middleware(MiddlewareScope(attempt)))
                if attempt == self.opened =>
            {
                Access::Read
            }
            _ => Access::Refused,
        }
    }

    /// Whether a handle of `scope` may write in a live call.
    pub(super) fn writes_in_call(&self, scope: HandleScope) -> bool {
        matches!(self.lifecycle, Lifecycle::InCall(_)) && self.access(scope) == Access::Write
    }
}

impl LiveCall<'_> {
    /// The scope of the handles of this call.
    pub(crate) fn scope(&self) -> CallScope {
        CallScope(self.call)
    }
}

/// The end of a call releases the access locks of a commit that the call left
/// in flight. No serve of the call runs after it, so a later commit of the
/// run would otherwise wait for those locks forever.
impl Drop for LiveCall<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock();
        let current = state.epoch == self.call;
        if current && matches!(state.lifecycle, Lifecycle::InCall(_)) {
            state.lifecycle = Lifecycle::Idle;
        }
        let access = current.then(|| take(&mut state.access));
        drop(state);
        drop(access);
        self.gate.changed.notify_waiters();
    }
}
