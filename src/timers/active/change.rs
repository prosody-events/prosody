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

/// What an operation changes in memory around its row change. Only
/// [`Timers`](super::Timers) makes one, and [`Timers::end`](super::Timers::end)
/// uses it.
#[derive(Debug)]
pub(crate) struct Change {
    pub(super) key: Key,
    pub(super) timer_type: TimerType,
    pub(super) rows: Rows,
    /// The attempts that the start took, to put back if the rows stay.
    pub(super) restore: SmallVec<[Trigger; 1]>,
}

/// The rows of the key and type that an operation changes.
#[derive(Debug)]
pub(super) enum Rows {
    /// Writes the row of `trigger`. A clear also deletes every other row.
    Write {
        trigger: Trigger,
        insert: Insert,
        /// Whether the start made the entry.
        created: bool,
    },
    /// Deletes the row at this time. Only a commit deletes the row of a
    /// delivery that runs, so a done delete also ends that delivery.
    Remove {
        time: CompactDateTime,
        /// Whether the entry was [`replaced`](super::entry::Entry::replaced).
        replaced: bool,
    },
    /// Deletes every row whose delivery does not run, except the rows at
    /// these times. A slab load during the change can add entries for the
    /// deleted rows, so the end of a done change drops each of them.
    RemoveAll(SmallVec<[CompactDateTime; 1]>),
}

/// Which rows of a key and type a clear deletes.
///
/// The key rows alone do not decide this. A replace during a delivery removes
/// the key row of the timer that fires and keeps its slab row. After a crash,
/// or a delete that failed, only memory knows such a slab row.
#[derive(Debug, Default)]
pub(crate) struct Clear {
    /// The times that keep their rows: the ones that the caller keeps, and each
    /// one whose delivery runs.
    pub(super) spared: SmallVec<[CompactDateTime; 2]>,
    /// The other times in memory, those of aborted deliveries included.
    pub(super) held: SmallVec<[CompactDateTime; 2]>,
}

impl Clear {
    /// The times whose rows the clear deletes, where `stored` holds the times
    /// of the key rows.
    pub(crate) fn deletes(
        self,
        stored: impl IntoIterator<Item = CompactDateTime>,
    ) -> SmallVec<[CompactDateTime; 2]> {
        let Self { spared, held } = self;
        let mut times = held;
        times.extend(stored);
        times.retain(|time| !spared.contains(time));
        times.sort_unstable();
        times.dedup();
        times
    }
}

impl Change {
    /// The key and timer type of the operation. The actor runs one operation
    /// at a time on them.
    pub(crate) fn lane(&self) -> (Key, TimerType) {
        (self.key.clone(), self.timer_type)
    }

    /// Whether the change deletes only a slab row, because a replace removed
    /// the key row.
    pub(crate) fn slab_only(&self) -> bool {
        matches!(self.rows, Rows::Remove { replaced: true, .. })
    }
}
