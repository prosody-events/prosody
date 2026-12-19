//! The run state of an attempt gate: the call count, the handler timeout, and
//! the dedup ids of a run.
//!
//! A run keeps its gate open from its first call to its end.

use super::{AttemptGate, AttemptStatus};
use crate::batch::table::Used;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::RecordedAll;
use crate::consumer::partition::RunBuf;
use crate::state::descriptor::Registered;
use crate::state::marker::LaterIds;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::{MessageMarker, StateLifecycle};
use std::iter::once;
use std::num::NonZeroUsize;
use std::time::Duration;
use uuid::Uuid;

/// The state of the session's run.
///
/// A call of the run starts with the dedup id of its record. The run moves
/// that id to `returned` only when the call returns `Ok`. So `returned` names
/// exactly the calls that returned `Ok`, in offset order, and the stage and
/// each checkpoint name only those ids. A discarded call adds no id.
///
/// The calls of a run leave at least half of the handler timeout to the end.
/// A call after the first starts only while the time of the earlier calls plus
/// the longest call stays under half the timeout.
///
/// The run state lives on the attempt gate, because every handle and the
/// timeout layer reach that gate. A session writes the call layer of the
/// buffer when [`RunView::writes_call_layer`] returns `true`. Only the dedup
/// fold opens a run, so only a session in a run writes the call layer.
pub(super) struct RunState {
    /// The dedup ids of the calls that returned `Ok`, from the head.
    returned: RunBuf<Uuid>,
    /// The dedup id of the call that runs.
    running: Option<Uuid>,
    /// The records, from the head, whose dedup ids a commit recorded.
    recorded: usize,
    /// Whether an object with work has reached its limit.
    at_limit: bool,
    /// The handler timeout, which the first call sets.
    timeout: Option<Duration>,
    /// The time of the calls so far.
    spent: Duration,
    /// The time of the longest call so far.
    longest: Duration,
}

/// The run view of an attempt gate.
#[derive(Clone, Copy)]
pub(crate) struct RunView<'a>(pub(super) &'a AttemptGate);

impl RunState {
    /// The calls of the run that returned `Ok`.
    pub(super) fn calls(&self) -> usize {
        self.returned.len()
    }

    /// Starts the call of the record with the dedup id `id`.
    pub(super) fn start_call(&mut self, id: Uuid) {
        self.running = Some(id);
    }

    /// The [`EarlierCalls`] records of this run. `None` in the first call.
    /// The copy stays inline for a run of 16 records or fewer.
    pub(super) fn returned(&self) -> Option<EarlierCalls> {
        let (&head, later) = self.returned.split_first()?;
        Some(EarlierCalls {
            head,
            later: later.into(),
            recorded: self.recorded,
        })
    }
}

impl RunView<'_> {
    /// Puts the session in a run. The dedup filter of a run calls it once,
    /// before the first call of the run.
    ///
    /// It reserves no room for the ids. A reserve of the run limit would
    /// move the ids of every run to the heap.
    pub(crate) fn open_run(self) {
        self.0.state.lock().run = Some(RunState {
            returned: RunBuf::new(),
            running: None,
            recorded: 0,
            at_limit: false,
            timeout: None,
            spent: Duration::ZERO,
            longest: Duration::ZERO,
        });
    }

    /// Whether a call of the run returned `Ok` for a record with the dedup id
    /// `id`. `false` outside a run.
    pub(crate) fn holds(self, id: Uuid) -> bool {
        self.with_run(|run| run.returned.contains(&id))
            .unwrap_or(false)
    }

    /// The dedup ids of calls 2 to m of the run, for the stage of its end.
    /// Only the end calls it, so a run builds this list once. Empty outside a
    /// run.
    pub(crate) fn later(self) -> LaterIds {
        self.with_run(|run| LaterIds::new(run.returned.iter().skip(1).copied()))
            .unwrap_or_default()
    }

    /// Whether the session writes the call layer of the buffer: in a run,
    /// after its first call.
    pub(crate) fn writes_call_layer(self) -> bool {
        self.with_run(|run| !run.returned.is_empty())
            .unwrap_or(false)
    }

    /// Notes that Prosody recorded the dedup ids of `returned`, so a later
    /// commit of the run records only the ids after them. The [`RecordedAll`]
    /// proof shows that a record call succeeded.
    pub(crate) fn recorded(self, returned: &EarlierCalls, _: RecordedAll) {
        self.with_run(|run| run.recorded = returned.calls());
    }

    /// Counts the call that runs as a call that returned `Ok`, per
    /// [`RunState`], and closes its held work into the attempt. A discard
    /// after it then drops only the work of a later call. Returns the used
    /// slots of the open attempt, and the calls of the run so far, or zero
    /// outside a run.
    ///
    /// No layer between the fold and the leaf turns an `Ok` call into an
    /// error, so the fold keeps each call that reached this point.
    pub(in crate::batch) fn end_call(self) -> (Option<Used>, usize) {
        let mut guard = self.0.state.lock();
        let state = &mut *guard;
        let calls = state.run.as_mut().map_or(0, |run| {
            run.returned.extend(run.running.take());
            run.calls()
        });
        state.held.close_call();
        let used = match &mut state.status {
            AttemptStatus::Open(open) => {
                open.call_used = 0;
                open.used()
            }
            AttemptStatus::NotStarted | AttemptStatus::Phases { .. } => None,
        };
        (used, calls)
    }

    /// The records, from the head, whose dedup ids a commit of the run
    /// recorded. Zero outside a run.
    pub(crate) fn recorded_count(self) -> usize {
        self.with_run(|run| run.recorded).unwrap_or(0)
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

/// The records 1 to `calls` of a run, whose calls have returned. A later call
/// of the run runs. Only the flush of a commit makes it, in its
/// [`Emptied`](super::Emptied) proof, so the head and the later ids always
/// come from one run.
pub struct EarlierCalls {
    /// The head's dedup id.
    head: Uuid,
    /// The dedup ids of records 2 to `calls`.
    later: RunBuf<Uuid>,
    /// The records, from the head, whose dedup ids an earlier commit
    /// recorded. It is at most `calls`.
    recorded: usize,
}

impl EarlierCalls {
    /// The count of records, the head included.
    fn calls(&self) -> usize {
        self.later.len() + 1
    }

    /// The head's dedup id, and the dedup ids of records 2 to `calls`.
    ///
    /// The later ids allocate once. Only a whole checkpoint calls it, and a
    /// checkpoint is a durable write that the handler asks for.
    pub(crate) fn evidence(&self) -> (MessageMarker, LaterIds) {
        let later = LaterIds::new(self.later.iter().copied());
        (MessageMarker::new(self.head), later)
    }

    /// The dedup ids that no earlier commit recorded, in offset order,
    /// and their count. `None` when every id has a record.
    pub(crate) fn unrecorded(
        &self,
    ) -> Option<(
        impl Iterator<Item = MessageMarker> + Send + '_,
        NonZeroUsize,
    )> {
        let count = NonZeroUsize::new(self.calls() - self.recorded)?;
        let ids = once(self.head).chain(self.later.iter().copied());
        Some((ids.skip(self.recorded).map(MessageMarker::new), count))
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
