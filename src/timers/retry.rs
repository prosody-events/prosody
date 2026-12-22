//! A deferred retry wakes a key. Its slot can also name a previous delivery.
//! Only the matching Kafka decision or committed stage authorizes that work.

use crate::consumer::middleware::defer::timer::store::Next;
use crate::state::TimerEventRef;
use crate::state::marker::StageId;
use crate::timers::{CompactDateTime, Trigger};

/// One snapshot of the inline retry. Slab entries hold only the wakeup.
#[derive(Clone, Debug)]
pub struct RetrySlot {
    pub(crate) trigger: Trigger,
    pub(crate) completion: Option<Completion>,
    pub(crate) expires: CompactDateTime,
}

/// The proof that allows recovery to finish a deferred delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Authority {
    Kafka,
    State(StageId),
}

/// The fired retry and its selected timer have independent times and tags.
#[derive(Clone, Debug)]
pub(crate) struct Completion {
    pub(crate) retry: TimerEventRef,
    pub(crate) original: TimerEventRef,
    pub(crate) authority: Authority,
    pub(crate) successor: Option<Next>,
}

/// Which entries change when a retry moves or recovers.
#[derive(Clone, Copy, Debug)]
pub enum RetryWrite {
    /// Write the slot and move its slab entry from the previous time, if any.
    Replace(Option<CompactDateTime>),
    /// Add the instruction for a drain. The current retry stays in place.
    Keep,
    /// Restore the slot's wakeup before discarding this stale slab entry.
    Repair(CompactDateTime),
}

impl RetryWrite {
    pub(super) fn previous(self) -> Option<CompactDateTime> {
        match self {
            Self::Replace(old) => old,
            Self::Repair(stale) => Some(stale),
            Self::Keep => None,
        }
    }
}

impl RetrySlot {
    pub(crate) fn matches(&self, retry: TimerEventRef) -> bool {
        self.trigger.timer_type == retry.timer_type
            && self.trigger.time == retry.time
            && self.trigger.tag == retry.tag
    }
}
