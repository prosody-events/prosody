//! One application timer writer per event, independent of the state permit
//! that a commit holds while it flushes timers.

use super::{AttemptGate, AttemptView, Epoch, Lifecycle};
use crate::state::session::sealed::StateLifecycle;

/// A callback and its clones share this scope. A retry can call the abort
/// hook with an expired state handle, so timers have their own scope.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TimerScope(Epoch);

pub(crate) struct TimerCallback<'a>(&'a AttemptGate);

/// Only the task that applies the change holds the writer. A suspended
/// caller can neither reserve the next turn nor block the end of a callback.
pub(crate) struct TimerWriter<S: StateLifecycle>(S);

impl<'a> AttemptView<'a> {
    pub(crate) fn timer_scope(&self) -> TimerScope {
        self.gate.state.lock().timer_scope
    }

    pub(crate) fn timer_callback(&self) -> TimerCallback<'a> {
        TimerCallback(self.gate)
    }
}

impl TimerCallback<'_> {
    /// Close admission before the wait. The next callback can then use
    /// the key as soon as the admitted writer returns.
    pub(crate) async fn finish(self) {
        let gate = self.0;
        drop(self);
        loop {
            let changed = gate.changed.notified();
            if !gate.state.lock().timer_writer {
                return;
            }
            changed.await;
        }
    }
}

impl Drop for TimerCallback<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        state.timer_scope = TimerScope(state.timer_scope.0.next());
        let busy = state.timer_writer;
        drop(state);
        if busy {
            self.0.changed.notify_waiters();
        }
    }
}

impl TimerScope {
    pub(crate) async fn writer<S: StateLifecycle>(self, session: S) -> Option<TimerWriter<S>> {
        let gate = session.attempt_view().gate;
        loop {
            let changed = gate.changed.notified();
            {
                let mut state = gate.state.lock();
                if self != state.timer_scope || matches!(state.lifecycle, Lifecycle::Ended) {
                    return None;
                }
                if !state.timer_writer {
                    state.timer_writer = true;
                    break;
                }
            }
            changed.await;
        }
        Some(TimerWriter(session))
    }
}

impl<S: StateLifecycle> TimerWriter<S> {
    pub(crate) fn session(&self) -> &S {
        &self.0
    }
}

impl<S: StateLifecycle> Drop for TimerWriter<S> {
    fn drop(&mut self) {
        let gate = self.0.attempt_view().gate;
        gate.state.lock().timer_writer = false;
        gate.changed.notify_waiters();
    }
}
