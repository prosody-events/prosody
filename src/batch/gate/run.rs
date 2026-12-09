//! The run state of an attempt gate: the call count, the handler timeout, and
//! the dedup ids of a run.
//!
//! A run keeps its gate open from its first call to its end. Between two
//! calls, [`super::AttemptView::next_call`] moves the open attempt to the epoch
//! of the next call, so a handle of an earlier call fails `Terminated`.

use super::{AttemptGate, AttemptStatus};
use crate::batch::tables::{Locked, Tables};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::RecordedAll;
use crate::consumer::middleware::run::RunIds;
use crate::state::descriptor::Registered;
use crate::state::marker::LaterIds;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::{MessageMarker, StateLifecycle};
use std::num::NonZeroUsize;
use std::time::Duration;

/// The state of the session's run.
///
/// The calls of a run leave at least half of the handler timeout to the end.
/// A call after the first starts only while the time of the earlier calls plus
/// the longest call stays under half the timeout.
///
/// The run state lives on the attempt gate, because every handle and the
/// timeout layer reach that gate. A session writes the call layer of the
/// buffer when [`RunView::writes_call_layer`] returns `true`. Only a run makes
/// [`RunIds`], so only a session in a run writes the call layer.
pub(super) struct RunState {
    /// The dedup ids of the run's messages.
    ids: RunIds,
    /// The messages, from the head, whose dedup ids a commit recorded.
    recorded: usize,
    /// Whether an object with work has reached its limit.
    at_limit: bool,
    /// The calls of the run that have returned.
    pub(super) calls: usize,
    /// The handler timeout, which the first call sets.
    timeout: Option<Duration>,
    /// The time of the calls so far.
    spent: Duration,
    /// The time of the longest call so far.
    longest: Duration,
}

/// The run view of a attempt gate.
#[derive(Clone, Copy)]
pub(crate) struct RunView<'a>(pub(super) &'a AttemptGate);

impl RunState {
    /// The [`EarlierCalls`] messages of this run. `None` in the first call.
    pub(super) fn returned(&self) -> Option<EarlierCalls> {
        (self.calls > 0).then(|| EarlierCalls {
            ids: self.ids.clone(),
            calls: self.calls,
            recorded: self.recorded,
        })
    }
}

impl RunView<'_> {
    /// Puts the session in the run whose messages have the dedup ids `ids`.
    /// The dedup filter of a run calls it once, before the first call of the
    /// run.
    pub(crate) fn open_run(self, ids: &RunIds) {
        self.0.state.lock().run = Some(RunState {
            ids: ids.clone(),
            recorded: 0,
            at_limit: false,
            calls: 0,
            timeout: None,
            spent: Duration::ZERO,
            longest: Duration::ZERO,
        });
    }

    /// Whether the session writes the call layer of the buffer: in a run,
    /// after its first call.
    pub(crate) fn writes_call_layer(self) -> bool {
        self.with_run(|run| run.calls > 0).unwrap_or(false)
    }

    /// Notes that Prosody recorded the dedup ids of `returned`, so a later
    /// commit of the run records only the ids after them. The [`RecordedAll`]
    /// proof shows that a record call succeeded.
    pub(crate) fn recorded(self, EarlierCalls { calls, .. }: EarlierCalls, _: RecordedAll) {
        self.with_run(|run| run.recorded = calls);
    }

    /// Counts one call of the run that returned, and locks the used slots of
    /// the open attempt in `tables`. Returns the calls of the run so far, or
    /// zero outside a run.
    ///
    /// The end of the call drops its tickets, so a commit that still waits
    /// wakes and gets `Terminated`. No serve answers a ticket of the call
    /// after it returns.
    pub(in crate::batch) fn end_call<T: Tables>(self, tables: &T) -> (Locked<T>, usize) {
        let mut state = self.0.state.lock();
        let calls = state.run.as_mut().map_or(0, |run| {
            run.calls += 1;
            run.calls
        });
        let locked = match &mut state.status {
            AttemptStatus::Open(armed) => {
                armed.tickets = None;
                armed.lock(tables)
            }
            AttemptStatus::NotStarted | AttemptStatus::Closed { .. } => Default::default(),
        };
        drop(state);
        self.0.served.notify_waiters();
        (locked, calls)
    }

    /// Marks that an object with work has reached its limit.
    pub(in crate::batch) fn reach_limit(self) {
        self.with_run(|run| run.at_limit = true);
    }

    /// Whether an object with work has reached its limit.
    pub(crate) fn at_limit(self) -> bool {
        self.with_run(|run| run.at_limit).unwrap_or(false)
    }

    /// The time that the next call of the run may take. The first call sets
    /// the timeout of the run to `timeout` and gets all of it. A later call
    /// gets what is left of half the timeout.
    pub(crate) fn call_allowance(self, timeout: Duration) -> Duration {
        self.with_run(|run| match run.timeout {
            None => *run.timeout.insert(timeout),
            Some(timeout) => (timeout / 2).saturating_sub(run.spent),
        })
        .unwrap_or(timeout)
    }

    /// The time that the end of the run may take: what is left of the
    /// timeout.
    pub(crate) fn end_allowance(self, timeout: Duration) -> Duration {
        self.with_run(|run| run.timeout.unwrap_or(timeout).saturating_sub(run.spent))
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
            run.timeout
                .is_none_or(|timeout| run.spent + run.longest < timeout / 2)
        })
        .unwrap_or(true)
    }

    /// Calls `f` on the session's run under the gate mutex. A session outside
    /// a run gets `None`.
    fn with_run<R>(self, f: impl FnOnce(&mut RunState) -> R) -> Option<R> {
        self.0.state.lock().run.as_mut().map(f)
    }
}

/// The messages 1 to `calls` of a run, whose calls have returned. A later call
/// of the run is running. Only the flush of a commit makes it, in its
/// [`Emptied`](super::Emptied) proof, so the head and the later ids always
/// come from one run.
pub struct EarlierCalls {
    ids: RunIds,
    calls: usize,
    /// The messages, from the head, whose dedup ids an earlier commit
    /// recorded. It is at most `calls`.
    recorded: usize,
}

impl EarlierCalls {
    /// The head's dedup id, and the dedup ids of messages 2 to `calls`.
    pub(crate) fn evidence(&self) -> (MessageMarker, LaterIds) {
        (
            MessageMarker::new(self.ids.head()),
            self.ids.list(self.calls),
        )
    }

    /// The dedup ids that no earlier commit recorded, in offset order,
    /// and their count. `None` when every id has a record.
    pub(crate) fn unrecorded(
        &self,
    ) -> Option<(
        impl Iterator<Item = MessageMarker> + Send + '_,
        NonZeroUsize,
    )> {
        let count = NonZeroUsize::new(self.calls - self.recorded)?;
        let ids = self.ids.iter().take(self.calls).skip(self.recorded);
        Some((ids.map(MessageMarker::new), count))
    }
}

/// Calls `read` on the run view of the session of `context`. A context
/// without a session has no gate, and gets `None`.
pub(crate) fn with_run_view<C: EventContext, R>(
    context: &C,
    read: impl FnOnce(RunView<'_>) -> R,
) -> Option<R> {
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        return None;
    };
    Some(read(session.attempt_view().run_view()))
}
