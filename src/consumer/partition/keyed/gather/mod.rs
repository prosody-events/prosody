//! How a key takes its next unit of work when it becomes free: one event, or
//! a run of the records in its queue.

use std::collections::VecDeque;
use std::fmt::{self, Debug, Formatter};
use std::num::NonZeroUsize;

use educe::Educe;
use smallvec::{SmallVec, smallvec};

use crate::consumer::Keyed;

/// How a free key takes its next unit of work.
pub(crate) trait Gather<M>: Copy {
    /// The unit that one dispatch processes. An event that found its key free
    /// is a unit of one.
    type Unit: From<M>;

    /// The unit of the queue head `head`, which may take entries from the
    /// front of the rest of the key's `queue`.
    fn gather(self, head: M, queue: &mut VecDeque<M>) -> Self::Unit;
}

/// One event for each attempt. It contains no run code.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Singles;

/// Up to `limit` queued records of one key for each attempt. A run holds its
/// head and at least one later record, so the type holds a limit of 2 or
/// more.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Runs {
    /// The most records of a run after its head.
    later: NonZeroUsize,
}

/// A queue entry that can join a run: a record of a key, which is a message
/// or an excise, as opposed to a timer.
pub(crate) trait QueueEntry: Keyed<Key: PartialEq> + From<Self::Member> + Sized {
    /// The run member of an entry that can join a run.
    type Member: Keyed<Key = Self::Key>;

    /// The run member of this entry, or the entry when it cannot join a run.
    fn into_member(self) -> Result<Self::Member, Self>;
}

/// The unit of work of a key under [`Runs`].
#[derive(Educe)]
#[educe(Debug(bound(M: Debug, M::Key: Debug)))]
pub(crate) enum Unit<M: QueueEntry> {
    /// One entry, processed alone.
    One(M),
    /// Two or more records of one key.
    Run(Run<M::Member>),
}

/// Two or more records of one key, in offset order.
///
/// A run is a prefix of its key's queue. Every record has the exact key of
/// the head, not only its hash. Only [`Runs::gather`] and [`Run::cut`] make a
/// run, so every run holds these rules.
pub(crate) struct Run<T> {
    records: RunBuf<T>,
}

/// The buffer of the records of a run. It holds 16 records inline, which
/// keeps the futures that hold a run small. A longer run moves its records to
/// the heap once.
pub(crate) type RunBuf<T> = SmallVec<[T; 16]>;

/// The records of a run after a cut: one record, or a run.
pub(crate) enum Rest<T> {
    /// One record, processed alone.
    One(T),
    /// Two or more records.
    Run(Run<T>),
}

impl<M> Gather<M> for Singles {
    type Unit = M;

    fn gather(self, head: M, _queue: &mut VecDeque<M>) -> M {
        head
    }
}

impl Runs {
    /// The run strategy for `max_run_length`, or `None` at 1, where the
    /// partition dispatches singles. The configuration's range rule rejects
    /// 0, and it runs before this constructor.
    pub(crate) fn new(max_run_length: usize) -> Option<Self> {
        let later = NonZeroUsize::new(max_run_length.saturating_sub(1))?;
        Some(Self { later })
    }

    /// The most records of a run.
    pub(crate) fn limit(self) -> usize {
        self.later.get() + 1
    }

    /// The most records of a run after its head.
    pub(crate) fn later(self) -> NonZeroUsize {
        self.later
    }
}

impl<M: QueueEntry> Gather<M> for Runs {
    type Unit = Unit<M>;

    fn gather(self, head: M, queue: &mut VecDeque<M>) -> Unit<M> {
        let head = match head.into_member() {
            Ok(head) => head,
            Err(head) => return Unit::One(head),
        };
        let Some(second) = next::<M>(queue, &head) else {
            return Unit::One(head.into());
        };
        let mut records: RunBuf<_> = smallvec![head, second];
        while records.len() < self.limit()
            && let Some(record) = next::<M>(queue, &records[0])
        {
            records.push(record);
        }
        Unit::Run(Run { records })
    }
}

impl<M: QueueEntry> From<M> for Unit<M> {
    fn from(entry: M) -> Self {
        Self::One(entry)
    }
}

impl<T> Run<T> {
    /// The records, in offset order.
    pub(crate) fn records(&self) -> &[T] {
        &self.records
    }

    /// The records, in offset order.
    pub(crate) fn into_records(self) -> RunBuf<T> {
        self.records
    }

    /// Splits the run after its first `count` records: those records, and
    /// the rest, if any. A suffix of a run is a run of the same key, so the
    /// rest keeps every rule of a run.
    pub(crate) fn cut(mut self, count: usize) -> (RunBuf<T>, Option<Rest<T>>) {
        let count = count.min(self.records.len());
        let rest = self.records.drain(count..).collect();
        (self.records, Rest::of(rest))
    }

    /// The head of the run, and the rest. A run has two or more records, so
    /// the rest is never empty.
    pub(crate) fn split_first(self) -> (T, Option<Rest<T>>) {
        let mut records = self.records;
        let head = records.remove(0);
        (head, Rest::of(records))
    }
}

impl<T> IntoIterator for Run<T> {
    type IntoIter = <RunBuf<T> as IntoIterator>::IntoIter;
    type Item = T;

    fn into_iter(self) -> Self::IntoIter {
        self.records.into_iter()
    }
}

impl<T> Rest<T> {
    /// The records of a suffix of a run, or `None` when it is empty.
    fn of(mut records: RunBuf<T>) -> Option<Self> {
        match records.len() {
            0 => None,
            1 => records.pop().map(Self::One),
            _ => Some(Self::Run(Run { records })),
        }
    }

    /// The records, in offset order.
    pub(crate) fn into_records(self) -> RunBuf<T> {
        match self {
            Self::One(record) => smallvec![record],
            Self::Run(run) => run.records,
        }
    }
}

/// Logs the length and the key, never a payload.
impl<T: Keyed<Key: Debug>> Debug for Run<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Run")
            .field("len", &self.records.len())
            .field("key", &self.records.first().map(Keyed::key))
            .finish()
    }
}

/// Takes the queue front when it is a record with the exact key of `head`.
/// Any other entry stays at the front.
fn next<M: QueueEntry>(queue: &mut VecDeque<M>, head: &M::Member) -> Option<M::Member> {
    let entry = match queue.pop_front()?.into_member() {
        Ok(record) if record.key() == head.key() => return Some(record),
        Ok(record) => record.into(),
        Err(entry) => entry,
    };
    queue.push_front(entry);
    None
}

mod event;
#[cfg(test)]
mod tests;
