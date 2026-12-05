//! Prosody's own batches: the sends and the application timer calls that a
//! handler makes through its context. The leaf holds them while the handler
//! runs, and flushes them in phase 1 beside the user's objects.

mod send;

pub(crate) use send::Sends;
pub use send::{Enqueue, Outbox, Record};

use super::Signal;
use super::error::PhaseFailure;
use super::tables::effect;
use crate::consumer::event_context::EventContext;
use crate::error::ClassifyError;
use crate::timers::TimerChange;
use crate::timers::datetime::CompactDateTime;
use futures::future::{OptionFuture, join};
use std::mem::take;

/// The batch name of the held sends.
const SENDS: &str = "prosody::send";

/// The batch name of the held timers.
const TIMERS: &str = "prosody::timer";

/// The held work of one attempt.
///
/// A mid-handler commit moves the work since the last commit out as one
/// [`Owed`] value, which one flush takes by value. So no held call or record
/// can flush twice, and a call during that flush joins the next value. The
/// timer calls of the whole attempt also stay, because `scheduled()` reads
/// through them. That read is exact while an [`Owed`] value flushes, because
/// each held call sets whether its time is scheduled, and a clear sets every
/// time.
#[derive(Default)]
pub(crate) struct Effects {
    owed: Owed,
    seen: TimerChange,
}

/// The work that one flush owes: the records and the timer calls since the
/// last commit. `timers` is `None` when no timer call came.
///
/// Do not put the work of a failed flush back: the attempt fails, and a
/// retry holds the work again.
#[derive(Default)]
pub(crate) struct Owed {
    sends: Sends,
    timers: Option<TimerChange>,
}

impl Effects {
    /// Holds `record` after the others.
    pub(crate) fn push(&mut self, record: Record) {
        self.owed.sends.push(record);
    }

    /// Holds a timer call: `call` applies it to every call of the attempt
    /// and to the calls that the next flush owes. Each change keeps its own
    /// entries. Most attempts hold one timer, so both stay inline.
    pub(crate) fn hold_timer<F: Fn(&mut TimerChange)>(&mut self, call: F) {
        call(&mut self.seen);
        call(self.owed.timers.get_or_insert_default());
    }

    /// Applies every held timer call of the attempt to `times`, a read of
    /// the store.
    pub(crate) fn read(&self, times: &mut Vec<CompactDateTime>) {
        self.seen.read(times);
    }

    /// Whether no flush owes work.
    pub(crate) fn is_empty(&self) -> bool {
        self.owed.sends.is_empty() && self.owed.timers.is_none()
    }

    /// Moves out the work since the last commit.
    pub(crate) fn take_owed(&mut self) -> Owed {
        take(&mut self.owed)
    }
}

impl Owed {
    /// Flushes the sends and the timer calls concurrently. A part with no
    /// work does not run. Returns the more severe failure.
    pub(crate) async fn flush<C, O, F>(
        self,
        context: &C,
        outbox: &O,
        signal: Signal<'_>,
    ) -> Option<PhaseFailure<F>>
    where
        C: EventContext,
        O: Outbox<C::Payload>,
    {
        let Self { sends, timers } = self;
        let sends = (!sends.is_empty()).then(|| effect(SENDS, signal, sends.flush(outbox, signal)));
        let timers = timers
            .as_ref()
            .map(|timers| effect(TIMERS, signal, context.apply_timers(timers)));
        let (sends, timers) = join(OptionFuture::from(sends), OptionFuture::from(timers)).await;
        sends
            .flatten()
            .into_iter()
            .chain(timers.flatten())
            .max_by_key(|failure| failure.classify_error().severity())
    }
}
