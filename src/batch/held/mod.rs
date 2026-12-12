//! Prosody's own batches: the sends and the application timer calls that a
//! handler makes through its context, and the answers of its calls. The leaf
//! handler holds them while the handler runs, and flushes them in phase 1
//! beside the user's objects.

mod answer;
mod send;

pub use answer::Answer;
pub(crate) use answer::{Unsent, hold_answer};
pub(crate) use send::Sends;
pub use send::{EnqueueError, Outbox, Record};

use super::CancelSignal;
use super::error::PhaseFailure;
use super::method::flush_held;
use crate::consumer::event_context::EventContext;
use crate::error::ClassifyError;
use crate::record::RecordId;
use crate::state::session::sealed::MessageMarker;
use crate::timers::TimerChange;
use crate::timers::datetime::CompactDateTime;
use crate::{Key, Topic};
use answer::{Answers, deliver_all};
use futures::future::{OptionFuture, join3};
use smallvec::SmallVec;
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
    call: CallSends,
}

/// The sends of the running handler call, which derive the identities of its
/// records. One call handles one event, so a retry or a split replays the
/// same sends from zero. The derived identities then repeat.
#[derive(Default)]
struct CallSends {
    /// The dedup id of the call's event. `None` for a pure timer, whose
    /// records carry only the payload's event id.
    source: Option<MessageMarker>,
    /// The count of records for each topic and key so far. A call sends to
    /// few keys, so a scan finds the count.
    counts: SmallVec<[(Topic, Key, u32); 1]>,
}

/// The work that one flush applies: the records, the timer calls, and the
/// answers since the last commit. `timers` is `None` when the handler made no
/// timer call.
///
/// Do not put the work of a failed flush back: the attempt fails, and a
/// retry holds the work again.
#[derive(Default)]
pub(crate) struct Unflushed {
    sends: Sends,
    timers: Option<TimerChange>,
    answers: Answers,
}

impl HeldWork {
    /// Starts the call of the event `source`.
    pub(crate) fn start_call(&mut self, source: Option<MessageMarker>) {
        self.call = CallSends {
            source,
            counts: SmallVec::new(),
        };
    }

    /// Holds `record` after the others. A record without the payload's event
    /// id gets the [`RecordId::derived`] identity of the call's event.
    pub(crate) fn push(&mut self, mut record: Record) {
        let sends = self.call.count(&record);
        if record.id.is_none() {
            record.id = (self.call.source).map(|source| {
                RecordId::derived(source.into_uuid(), record.topic, &record.key, sends)
            });
        }
        self.unflushed.sends.push(record);
    }

    /// Holds the answer of a call after the others.
    pub(crate) fn answer(&mut self, answer: Answer) {
        self.unflushed.answers.push(answer);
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
        let unflushed = &self.unflushed;
        unflushed.sends.is_empty() && unflushed.timers.is_none() && unflushed.answers.is_empty()
    }

    /// Moves out the work since the last commit.
    pub(crate) fn take_unflushed(&mut self) -> Unflushed {
        take(&mut self.unflushed)
    }
}

impl CallSends {
    /// Counts `record`. Returns the count of earlier records of the call to
    /// its topic and key.
    fn count(&mut self, record: &Record) -> u32 {
        let same =
            |(topic, key, _): &&mut (Topic, Key, u32)| *topic == record.topic && *key == record.key;
        match self.counts.iter_mut().find(same) {
            Some((.., sends)) => {
                *sends += 1;
                *sends - 1
            }
            None => {
                self.counts.push((record.topic, record.key.clone(), 1));
                0
            }
        }
    }
}

impl Unflushed {
    /// Delivers only the answers, and drops the other work. An attempt whose
    /// commit failed after an `Ok` call calls it, so that call still answers.
    pub(crate) async fn answer<P, O>(self, outbox: &O, cancel: CancelSignal<'_>)
    where
        O: Outbox<P>,
    {
        if !self.answers.is_empty() {
            deliver_all(self.answers, outbox, cancel).await;
        }
    }

    /// Flushes the sends, the timer calls, and the answers concurrently. A
    /// part with no work does not run. Returns the more severe failure. An
    /// answer that does not arrive is no failure of the flush.
    pub(crate) async fn flush<C, O, F>(
        self,
        context: &C,
        outbox: &O,
        cancel: CancelSignal<'_>,
    ) -> Option<PhaseFailure<F>>
    where
        C: EventContext,
        O: Outbox<C::Payload>,
    {
        let Self {
            sends,
            timers,
            answers,
        } = self;
        let sends = (!sends.is_empty())
            .then(|| flush_held("prosody::send", cancel, sends.flush(outbox, cancel)));
        let timers = timers
            .as_ref()
            .map(|timers| flush_held("prosody::timer", cancel, context.apply_timers(timers)));
        let answers = (!answers.is_empty()).then(|| deliver_all(answers, outbox, cancel));
        let (sends, timers, _answers) = join3(
            OptionFuture::from(sends),
            OptionFuture::from(timers),
            OptionFuture::from(answers),
        )
        .await;
        sends
            .flatten()
            .into_iter()
            .chain(timers.flatten())
            .max_by_key(|failure| failure.classify_error().severity())
    }
}
