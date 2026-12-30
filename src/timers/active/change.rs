//! What an operation changes in timer memory around its row change, and how
//! the row change ended.

use crate::Key;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use smallvec::SmallVec;

/// How an insert changes memory.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Insert {
    /// Queues the timer. A waiting attempt keeps its tag.
    Schedule,
    /// As `Schedule`, and removes the other timers of the key and type.
    Clear,
    /// Queues the attempt of the key row with the tag of that row.
    Repair,
}

/// How the row change of an operation ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The row change never started.
    Unchanged,
    /// The row change failed or stopped, so the row may or may not have
    /// changed.
    Unknown,
    /// The row change succeeded.
    Done,
}

/// What an operation changes: its rows, and memory around the row change. Only
/// [`Timers`](super::Timers) makes one, and [`Timers::end`](super::Timers::end)
/// uses it.
#[derive(Debug)]
pub(crate) struct Change {
    pub(super) key: Key,
    pub(super) timer_type: TimerType,
    /// The row that an insert writes.
    pub(super) write: Option<Write>,
    /// The times to delete.
    ///
    /// The key rows alone do not decide this. A replace during a delivery
    /// removes the key row of the timer that fires and keeps its slab row.
    /// A row change that failed or stopped can leave such a slab row too. Only
    /// memory knows it. So the start of a clear picks the times in memory, and
    /// its caller adds the times of the key rows.
    pub(super) picked: SmallVec<[CompactDateTime; 2]>,
    /// The picked times that keep their rows: the ones that the caller keeps,
    /// and each one whose delivery runs.
    pub(super) spared: SmallVec<[CompactDateTime; 2]>,
    /// The attempts that the start took, to put back if the rows stay.
    pub(super) restore: SmallVec<[Trigger; 1]>,
}

/// The row that an insert writes.
#[derive(Debug)]
pub(super) struct Write {
    pub(super) trigger: Trigger,
    /// Whether the start made the entry.
    pub(super) created: bool,
}

impl Change {
    /// A change of no row.
    pub(super) fn new(key: Key, timer_type: TimerType) -> Self {
        Self {
            key,
            timer_type,
            write: None,
            picked: SmallVec::new(),
            spared: SmallVec::new(),
            restore: SmallVec::new(),
        }
    }

    /// The times whose rows the operation deletes.
    pub(crate) fn deletes(&self) -> SmallVec<[CompactDateTime; 2]> {
        let mut times = self.picked.clone();
        times.retain(|time| !self.spared.contains(time));
        times.sort_unstable();
        times.dedup();
        times
    }

    /// The key and timer type of the operation. The actor runs one operation
    /// at a time on them.
    pub(crate) fn lane(&self) -> (Key, TimerType) {
        (self.key.clone(), self.timer_type)
    }
}

/// Adds the times of key rows to a clear.
impl Extend<CompactDateTime> for Change {
    fn extend<I: IntoIterator<Item = CompactDateTime>>(&mut self, times: I) {
        self.picked.extend(times);
    }
}
