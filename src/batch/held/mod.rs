//! Prosody's own batches: the sends and the application timer calls that a
//! handler makes through its context. The leaf handler holds them while the
//! handler runs, and flushes them in phase 1 beside the user's objects.

mod send;

pub(crate) use send::Sends;
pub use send::{EnqueueError, Outbox, Record};

use super::CancelSignal;
use super::error::PhaseFailure;
use super::method::flush_held;
use crate::consumer::event_context::EventContext;
use crate::error::ClassifyError;
use crate::timers::TimerChange;
use crate::timers::datetime::CompactDateTime;
use futures::future::{OptionFuture, join};
use std::mem::take;

/// The held work of one attempt.
///
/// A commit moves the work since the last commit out as one [`Unflushed`]
/// value, which one flush takes by value. No held call or record can flush
/// twice, and a call during that flush joins the next value.
///
/// The attempt keeps all of its timer calls, because `scheduled()` reads
/// through them. That read is exact while an [`Unflushed`] value flushes. A
/// held timer call changes the scheduled state of its time. A clear changes
/// the state of every time.
#[derive(Default)]
pub(crate) struct HeldWork {
    unflushed: Unflushed,
    attempt_timers: TimerChange,
}

/// The work that one flush writes: the records and the timer calls since the
/// last commit. `timers` is `None` when the handler made no timer call.
///
/// Do not put the work of a failed flush back: the attempt fails, and a
/// retry holds the work again.
#[derive(Default)]
pub(crate) struct Unflushed {
    sends: Sends,
    timers: Option<TimerChange>,
}

impl HeldWork {
    /// Holds `record` after the others.
    pub(crate) fn push(&mut self, record: Record) {
        self.unflushed.sends.push(record);
    }

    /// Holds a timer call. `call` adds it to the change of the attempt and to
    /// the change that the next flush writes. Each change keeps its own
    /// entries. Most attempts hold one timer, so both stay inline.
    pub(crate) fn hold_timer<F: Fn(&mut TimerChange)>(&mut self, call: F) {
        call(&mut self.attempt_timers);
        call(self.unflushed.timers.get_or_insert_default());
    }

    /// Applies every held timer call of the attempt to `times`, a read of
    /// the store.
    pub(crate) fn read(&self, times: &mut Vec<CompactDateTime>) {
        self.attempt_timers.read(times);
    }

    /// Whether no work waits for a flush.
    pub(crate) fn is_empty(&self) -> bool {
        self.unflushed.sends.is_empty() && self.unflushed.timers.is_none()
    }

    /// Moves out the work since the last commit.
    pub(crate) fn take_unflushed(&mut self) -> Unflushed {
        take(&mut self.unflushed)
    }
}

impl Unflushed {
    /// Flushes the sends and the timer calls concurrently. A part with no
    /// work does not run. Returns the more severe failure.
    pub(crate) async fn flush<C, O, F>(
        self,
        context: &C,
        outbox: &O,
        signal: CancelSignal<'_>,
    ) -> Option<PhaseFailure<F>>
    where
        C: EventContext,
        O: Outbox<C::Payload>,
    {
        let Self { sends, timers } = self;
        let sends = (!sends.is_empty())
            .then(|| flush_held("prosody::send", signal, sends.flush(outbox, signal)));
        let timers = timers
            .as_ref()
            .map(|timers| flush_held("prosody::timer", signal, context.apply_timers(timers)));
        let (sends, timers) = join(OptionFuture::from(sends), OptionFuture::from(timers)).await;
        sends
            .flatten()
            .into_iter()
            .chain(timers.flatten())
            .max_by_key(|failure| failure.classify_error().severity())
    }
}
