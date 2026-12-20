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
use super::error::{FlushError, PhaseFailure};
use super::method::flush_held;
use crate::Topic;
use crate::consumer::event_context::EventContext;
use crate::coordinator::Transactional;
use crate::error::{ClassifyError, ErrorCategory};
use crate::record::Sender;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use crate::timers::TimerChange;
use crate::timers::datetime::CompactDateTime;
use answer::{Answers, deliver_all};
use futures::future::{OptionFuture, join3};
use smallvec::SmallVec;
use std::future::ready;
use std::hash::Hasher;
use std::mem::take;
use std::sync::Arc;
use thiserror::Error;
use uuid::Uuid;
use xxhash_rust::xxh3::Xxh3Default;

/// The held work of one attempt.
///
/// A commit moves the work since the last commit out as one [`Unflushed`]
/// value, which one flush takes by value. No held call or record can flush
/// twice, and a call during that flush joins the next value.
///
/// The work of the running handler call is a layer apart from the work of
/// the earlier calls, so a discard can drop the work of one failed call
/// whole. The layer closes into the attempt when a call of a run returns
/// `Ok` or a flush takes the work. So a call that fails before it starts
/// finds an empty layer.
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
    layer: CallLayer,
}

/// The work of the running handler call that a discard drops: the records
/// and the answers of `unflushed` from these positions, and the call's own
/// timer calls. `timers` is `None` when the call made no timer call.
#[derive(Default)]
struct CallLayer {
    sends: usize,
    answers: usize,
    timers: Option<TimerChange>,
}

/// The sends of the running handler call, which give the positions of its
/// records. One call handles one event, so a retry or a split counts its
/// sends from zero. An identical record at the same position then repeats its
/// derived identity.
#[derive(Default)]
struct CallSends {
    /// The send source of the call's event. See
    /// [`MarkerIdentity::send_source`](crate::state::session::sealed::MarkerIdentity::send_source).
    source: Uuid,
    /// The count of records for each hash of a topic and key so far. A call
    /// sends to few keys, so a scan finds the count. Two keys whose hashes
    /// match share a count. Their positions still repeat on a retry, and
    /// their identities still differ, because each identity hashes its topic
    /// and key.
    counts: SmallVec<[(u64, u32); 1]>,
}

/// The name of the held sends in spans, logs, and failures.
pub(in crate::batch) const SEND: &str = "prosody::send";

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
    pub(crate) fn start_call(&mut self, source: Uuid) {
        self.call = CallSends {
            source,
            counts: SmallVec::new(),
        };
    }

    /// The [`Sender`] of the next send of the call to `topic` and `key`. Each
    /// send of the call takes one, also a send whose payload has an event id.
    pub(crate) fn next_sender(&mut self, topic: Topic, key: &str) -> Sender {
        let sends = self.call.count(topic, key);
        Sender::Handler {
            source: self.call.source,
            sends,
        }
    }

    /// Holds `record` after the others.
    pub(crate) fn push(&mut self, record: Record) {
        self.unflushed.sends.push(record);
    }

    /// Holds the answer of a call after the others.
    pub(crate) fn answer(&mut self, answer: Answer) {
        self.unflushed.answers.push(answer);
    }

    /// Holds a timer call in the layer of the running call. Most calls hold
    /// one timer, so the change stays inline.
    pub(crate) fn hold_timer<F: FnOnce(&mut TimerChange)>(&mut self, call: F) {
        call(self.layer.timers.get_or_insert_default());
    }

    /// Applies every held timer call of the attempt to `times`, a read of
    /// the store.
    pub(crate) fn read(&self, times: &mut Vec<CompactDateTime>) {
        self.attempt_timers.read(times);
        if let Some(timers) = &self.layer.timers {
            timers.read(times);
        }
    }

    /// Whether no work waits for a flush.
    pub(crate) fn is_empty(&self) -> bool {
        let unflushed = &self.unflushed;
        unflushed.sends.is_empty()
            && unflushed.timers.is_none()
            && unflushed.answers.is_empty()
            && self.layer.timers.is_none()
    }

    /// Refuses a commit that no transaction can publish when the work holds
    /// a send. The work stays held for the end of the attempt.
    ///
    /// # Errors
    ///
    /// The failure of [`CommitWithSends`], when the work holds a send.
    pub(crate) fn refuse_sends(&self) -> Result<(), FlushError> {
        if self.unflushed.sends.is_empty() {
            return Ok(());
        }
        Err(FlushError::Batch {
            batch: Arc::from(SEND),
            category: CommitWithSends.classify_error(),
        })
    }

    /// Moves out the work since the last commit, with the work of the
    /// running call so far.
    pub(crate) fn take_unflushed(&mut self) -> Unflushed {
        self.close_call();
        self.layer = CallLayer::default();
        take(&mut self.unflushed)
    }

    /// Drops the work that the running call held since it started or since
    /// the last flush. The work of the earlier calls stays.
    pub(crate) fn discard_call(&mut self) {
        let CallLayer {
            sends,
            answers,
            timers,
        } = &mut self.layer;
        self.unflushed.sends.truncate(*sends);
        self.unflushed.answers.truncate(*answers);
        *timers = None;
    }

    /// Closes the layer of the running call: its timer calls join the
    /// change of the attempt and the change of the next flush, and the next
    /// layer starts after its records and answers.
    pub(crate) fn close_call(&mut self) {
        if let Some(timers) = self.layer.timers.take() {
            self.attempt_timers.merge(&timers);
            (self.unflushed.timers.get_or_insert_default()).merge(&timers);
        }
        self.layer.sends = self.unflushed.sends.len();
        self.layer.answers = self.unflushed.answers.len();
    }
}

/// A collection commit found held sends of a partition that sends
/// transactionally. Only a whole commit or the end of an attempt can publish
/// them, so the call cannot run any other way.
#[derive(Debug, Error)]
#[error("a collection commit cannot publish the held sends of a transactional input")]
struct CommitWithSends;

impl ClassifyError for CommitWithSends {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Permanent
    }
}

/// Flushes `sends`. A partition that sends transactionally sends them in a
/// transaction, which settle or the whole commit then publishes. Any other
/// partition sends them through `outbox`. `publishes` is whether a
/// transaction can follow this flush.
async fn send<C, O, F>(
    context: &C,
    outbox: &O,
    sends: Sends,
    cancel: CancelSignal<'_>,
    publishes: bool,
) -> Option<PhaseFailure<F>>
where
    C: EventContext,
    O: Outbox<C::Payload>,
{
    let Ok(lifecycle) = context.state(Registered::new(LifecycleAccess)) else {
        return flush_held(SEND, cancel, sends.flush(outbox, cancel)).await;
    };
    if !publishes && lifecycle.transactional().selected() {
        return flush_held(SEND, cancel, ready(Err(CommitWithSends))).await;
    }
    match lifecycle.prepare(sends, cancel) {
        Ok(prepare) => flush_held(SEND, cancel, prepare).await,
        Err(sends) => flush_held(SEND, cancel, sends.flush(outbox, cancel)).await,
    }
}

impl CallSends {
    /// Counts a send to `topic` and `key`. Returns the count of earlier
    /// sends of the call to them.
    fn count(&mut self, topic: Topic, key: &str) -> u32 {
        let mut hasher = Xxh3Default::new();
        for part in [topic.as_bytes(), key.as_bytes()] {
            hasher.write_u32(part.len() as u32);
            hasher.write(part);
        }
        let hash = hasher.finish();
        if let Some((_, sends)) = self.counts.iter_mut().find(|(held, _)| *held == hash) {
            *sends += 1;
            return *sends - 1;
        }
        self.counts.push((hash, 1));
        0
    }
}

impl Unflushed {
    /// Whether settle publishes the sends in a transaction: the partition of
    /// `context` sends transactionally, and the work holds a send.
    pub(crate) fn transactional<C: EventContext>(&self, context: &C) -> bool {
        !self.sends.is_empty()
            && (context.state(Registered::new(LifecycleAccess)))
                .is_ok_and(|lifecycle| lifecycle.transactional().selected())
    }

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
    ///
    /// `publishes` is whether a transaction can follow this flush: the end of
    /// an attempt and a whole commit. Only then can the sends of a partition
    /// that sends transactionally flush.
    pub(crate) async fn flush<C, O, F>(
        self,
        context: &C,
        outbox: &O,
        cancel: CancelSignal<'_>,
        publishes: bool,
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
        let sends = (!sends.is_empty()).then(|| send(context, outbox, sends, cancel, publishes));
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
