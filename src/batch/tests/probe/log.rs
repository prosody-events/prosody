//! The log of the probe objects: every call on them, the stage of each
//! attempt, and each broken rule that a probe saw.

use crate::state::session::StageStatus;
use crate::state::tests::support::UnavailableState;
use parking_lot::Mutex;
use serde_json::Value;
use std::pin::pin;
use std::sync::Arc;
use tokio::sync::Notify;
use tokio::time::Instant;

/// One call on an object, or its end.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Call {
    Made,
    Merged,
    PreFlush,
    Flush,
    Abort,
    PostFlush,
    Dropped,
}

/// One logged call, with the object as it was at the call. The log keeps the
/// entries in the order in which the calls began.
#[derive(Clone, Debug)]
pub(crate) struct Entry {
    pub(crate) object: usize,
    pub(crate) def: usize,
    pub(crate) call: Call,
    /// Whether a step returned `Ok`. `None` for a step that has not
    /// returned, and for each other call.
    pub(crate) ok: Option<bool>,
    /// The records of the object at the call.
    pub(crate) records: Vec<usize>,
    /// The objects that merged into the object before the call.
    pub(crate) members: Vec<usize>,
    pub(crate) at: Instant,
}

/// The calls on every probe object, the stage of each attempt, and each
/// broken rule that a probe saw.
#[derive(Clone, Default)]
pub(crate) struct Log {
    pub(super) state: Arc<Mutex<State>>,
    /// Wakes each wait at each change of the state.
    changed: Arc<Notify>,
}

/// The logged calls, the count of made objects, the stages, and the broken
/// rules.
#[derive(Default)]
pub(super) struct State {
    pub(super) objects: usize,
    pub(super) entries: Vec<Entry>,
    pub(super) stages: Vec<Option<(UnavailableState<Value>, StageStatus)>>,
    violations: Vec<String>,
}

impl Entry {
    /// Whether the entry is a flush that returned `Ok`.
    pub(crate) fn ok_flush(&self) -> bool {
        self.call == Call::Flush && self.ok == Some(true)
    }
}

impl Log {
    /// Adds the stage of attempt `attempt`.
    pub(crate) fn stage(
        &self,
        attempt: usize,
        session: UnavailableState<Value>,
        status: StageStatus,
    ) {
        let stages = &mut self.state.lock().stages;
        if stages.len() <= attempt {
            stages.resize_with(attempt + 1, || None);
        }
        stages[attempt] = Some((session, status));
    }

    /// Every logged call, in order.
    pub(crate) fn entries(&self) -> Vec<Entry> {
        self.state.lock().entries.clone()
    }

    /// The calls on the objects of definition `def`.
    pub(crate) fn calls(&self, def: usize) -> Vec<Call> {
        let state = self.state.lock();
        let calls = state.entries.iter().filter(|entry| entry.def == def);
        calls.map(|entry| entry.call).collect()
    }

    /// The calls on each object of definition `def`, in the order of their
    /// make.
    pub(crate) fn objects(&self, def: usize) -> Vec<Vec<Call>> {
        let state = self.state.lock();
        let calls = state.entries.iter().filter(|entry| entry.def == def);
        let mut ids: Vec<usize> = calls.clone().map(|entry| entry.object).collect();
        ids.sort_unstable();
        ids.dedup();
        let of = |id| calls.clone().filter(move |entry| entry.object == id);
        ids.into_iter()
            .map(|id| of(id).map(|entry| entry.call).collect())
            .collect()
    }

    /// The calls on the latest object of definition `def`.
    pub(crate) fn latest(&self, def: usize) -> Vec<Call> {
        let state = self.state.lock();
        let calls = state.entries.iter().filter(|entry| entry.def == def);
        let latest = calls.clone().map(|entry| entry.object).max();
        let calls = calls.filter(|entry| Some(entry.object) == latest);
        calls.map(|entry| entry.call).collect()
    }

    /// The number of logged calls of `call`.
    pub(crate) fn count(&self, call: Call) -> usize {
        let state = self.state.lock();
        state
            .entries
            .iter()
            .filter(|entry| entry.call == call)
            .count()
    }

    /// Checks that each object of definition `def` flushes at most once, and
    /// that an object whose flush returned `Ok` never aborts. With `all`, each
    /// object also flushed with `Ok`. Returns the first object that breaks a
    /// rule.
    pub(crate) fn flushes_once(&self, def: usize, all: bool) -> Result<(), String> {
        let state = self.state.lock();
        let calls = state.entries.iter().filter(|entry| entry.def == def);
        for object in calls.clone().map(|entry| entry.object) {
            let of = || calls.clone().filter(|entry| entry.object == object);
            let flushes = of().filter(|entry| entry.call == Call::Flush).count();
            let ok = of().any(Entry::ok_flush);
            let aborted = of().any(|entry| entry.call == Call::Abort);
            if flushes > 1 || (ok && aborted) || (all && !ok) {
                let calls: Vec<Call> = of().map(|entry| entry.call).collect();
                return Err(format!("object {object} ran {calls:?}"));
            }
        }
        Ok(())
    }

    /// Every broken rule that a probe saw.
    pub(crate) fn violations(&self) -> Vec<String> {
        self.state.lock().violations.clone()
    }

    /// Clears the logged calls. The stages and the violations stay.
    pub(crate) fn clear(&self) {
        self.state.lock().entries.clear();
    }

    /// Completes when an object of definition `def` receives `call`.
    pub(crate) async fn called(&self, def: usize, call: Call) {
        let called = |entry: &Entry| entry.def == def && entry.call == call;
        self.until(|state| state.entries.iter().any(called)).await;
    }

    /// Completes when a probe saw a broken rule.
    pub(crate) async fn violated(&self) {
        self.until(|state| !state.violations.is_empty()).await;
    }

    async fn until(&self, done: impl Fn(&State) -> bool) {
        loop {
            let mut changed = pin!(self.changed.notified());
            changed.as_mut().enable();
            if done(&self.state.lock()) {
                return;
            }
            changed.await;
        }
    }

    /// Runs `change` on the state, and wakes each wait.
    pub(super) fn change<R>(&self, change: impl FnOnce(&mut State) -> R) -> R {
        let changed = change(&mut self.state.lock());
        self.changed.notify_waiters();
        changed
    }

    /// Adds `entry`, and returns its index.
    pub(super) fn push(&self, entry: Entry) -> usize {
        self.change(|state| {
            state.entries.push(entry);
            state.entries.len() - 1
        })
    }

    pub(super) fn violate(&self, violation: String) {
        self.change(|state| state.violations.push(violation));
    }
}
