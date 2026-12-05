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
use futures::future::{OptionFuture, join};
use std::mem::take;

/// The batch name of the held sends.
const SENDS: &str = "prosody::send";

/// The batch name of the held timers.
const TIMERS: &str = "prosody::timer";

/// The held work of one attempt.
///
/// A commit's flush removes the records that it sent. The timer change stays
/// for the whole attempt, because `scheduled()` reads through it and a repeat
/// of its flush changes nothing.
#[derive(Default)]
pub(crate) struct Effects {
    pub(crate) sends: Sends,
    pub(crate) timers: TimerChange,
}

impl Effects {
    /// Whether the attempt holds no work.
    pub(crate) fn is_empty(&self) -> bool {
        self.sends.is_empty() && self.timers.is_empty()
    }

    /// The work that a mid-handler commit flushes: the held records, and a
    /// copy of the timer change.
    pub(crate) fn committed(&mut self) -> Self {
        Self {
            sends: take(&mut self.sends),
            timers: self.timers.clone(),
        }
    }

    /// Flushes the held sends and timers concurrently. A part with no work
    /// does not run. Returns the more severe failure.
    pub(crate) async fn flush<C, O, F>(
        &mut self,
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
        let timers =
            (!timers.is_empty()).then(|| effect(TIMERS, signal, context.apply_timers(timers)));
        let (sends, timers) = join(OptionFuture::from(sends), OptionFuture::from(timers)).await;
        sends
            .flatten()
            .into_iter()
            .chain(timers.flatten())
            .max_by_key(|failure| failure.classify_error().severity())
    }
}
