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
use smallvec::smallvec;
use std::iter::once;
use std::num::NonZeroUsize;
use std::time::Duration;
use uuid::Uuid;

/// The state of the session's run.
///
/// The run collects one dedup id for each call that started: the head's id
/// when it opens, and the id of each later record just before its call. A
/// discarded call never counts in `calls`. So the first `calls` ids name
/// exactly the calls that returned `Ok`, and the stage and each checkpoint
/// name only those ids.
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
    /// The dedup ids of the head and of each later record whose call
    /// started, in offset order.
    ids: RunBuf<Uuid>,
    /// The records, from the head, whose dedup ids a commit recorded.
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

/// The run view of an attempt gate.
#[derive(Clone, Copy)]
pub(crate) struct RunView<'a>(pub(super) &'a AttemptGate);

impl RunState {
    /// The dedup id of the record of the running call.
    pub(super) fn current(&self) -> Option<Uuid> {
        self.ids.get(self.calls).copied()
    }

    /// The [`EarlierCalls`] records of this run. `None` in the first call.
    /// The copy stays inline for a run of 16 records or fewer.
    pub(super) fn returned(&self) -> Option<EarlierCalls> {
        let (&head, later) = self.returned_ids().split_first()?;
        Some(EarlierCalls {
            head,
            later: later.into(),
            recorded: self.recorded,
        })
    }

    /// The ids of the calls that returned `Ok`, per [`RunState`]. When the
    /// gate holds fewer ids than calls, it gives every id that it holds.
    fn returned_ids(&self) -> &[Uuid] {
        &self.ids[..self.calls.min(self.ids.len())]
    }
}

impl RunView<'_> {
    /// Puts the session in a run whose head has the dedup id `head`. The
    /// dedup filter of a run calls it once, before the first call of the run.
    ///
    /// It reserves no room for later ids. A reserve of the run limit would
    /// move the ids of every run to the heap.
    pub(crate) fn open_run(self, head: Uuid) {
        self.0.state.lock().run = Some(RunState {
            ids: smallvec![head],
            recorded: 0,
            at_limit: false,
            calls: 0,
            timeout: None,
            spent: Duration::ZERO,
            longest: Duration::ZERO,
        });
    }

    /// Adds the dedup id of the record whose call starts next. The fold calls
    /// it after every cut, just before the call. Returns `false`, and adds
    /// nothing, when the run already holds `id`. Outside a run, it adds
    /// nothing and returns `true`.
    pub(crate) fn add(self, id: Uuid) -> bool {
        self.with_run(|run| {
            let fresh = !run.ids.contains(&id);
            if fresh {
                run.ids.push(id);
            }
            fresh
        })
        .unwrap_or(true)
    }

    /// The dedup ids of calls 2 to m of the run, for the stage of its end.
    /// Only the end calls it, so a run builds this list once. Empty outside a
    /// run.
    pub(crate) fn later(self) -> LaterIds {
        self.with_run(|run| LaterIds::new(run.returned_ids().iter().skip(1).copied()))
            .unwrap_or_default()
    }

    /// Whether the session writes the call layer of the buffer: in a run,
    /// after its first call.
    pub(crate) fn writes_call_layer(self) -> bool {
        self.with_run(|run| run.calls > 0).unwrap_or(false)
    }

    /// Notes that Prosody recorded the dedup ids of `returned`, so a later
    /// commit of the run records only the ids after them. The [`RecordedAll`]
    /// proof shows that a record call succeeded.
    pub(crate) fn recorded(self, returned: &EarlierCalls, _: RecordedAll) {
        self.with_run(|run| run.recorded = returned.calls());
    }

    /// Counts one call of the run that returned `Ok`, and closes its held
    /// work into the attempt. A discard after it then drops only the work of
    /// a later call. Returns the used slots of the open attempt, and the
    /// calls of the run so far, or zero outside a run.
    ///
    /// No layer between the fold and the leaf turns an `Ok` call into an
    /// error, so the fold keeps each call that reached this point.
    pub(in crate::batch) fn end_call(self) -> (Option<Used>, usize) {
        let mut guard = self.0.state.lock();
        let state = &mut *guard;
        let calls = state.run.as_mut().map_or(0, |run| {
            run.calls += 1;
            run.calls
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
