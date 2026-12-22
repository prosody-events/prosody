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

use super::error::{Cause, PhaseFailure};
use super::method::flush_held;
use super::{BatchAccessError, CancelSignal};
use crate::Topic;
use crate::consumer::event_context::EventContext;
use crate::error::{ClassifyError, ErrorCategory};
use crate::producer::transaction::{MAX_BYTES, Output, Transaction, too_large, weight};
use crate::record::Sender;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use crate::timers::TimerChange;
use crate::timers::datetime::CompactDateTime;
use answer::{Answers, deliver_all};
use futures::future::{OptionFuture, join3};
use nohash_hasher::IntMap;
use smallvec::SmallVec;
use std::hash::Hasher;
use std::mem::take;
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
    pub(super) limit: Option<usize>,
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
    topics: usize,
    bytes: usize,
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
    /// Keep one key inline. A new call drops the index for larger fanouts.
    first: Option<(u64, u32)>,
    counts: IntMap<u64, u32>,
    total: usize,
    bytes: usize,
}

/// The work that one flush applies: the records, the timer calls, and the
/// answers since the last commit. `timers` is `None` when the handler made no
/// timer call.
///
/// Do not put the work of a failed flush back: the attempt fails, and a
/// retry holds the work again.
#[derive(Default)]
pub(crate) struct Unflushed {
    bytes: usize,
    exceeded: bool,
    topics: SmallVec<[Topic; 1]>,
    sends: Sends,
    timers: Option<TimerChange>,
    answers: Answers,
}

impl HeldWork {
    /// Starts the call of the event `source`.
    pub(crate) fn start_call(&mut self, source: Uuid) {
        self.call = CallSends {
            source,
            ..Default::default()
        };
    }

    /// The [`Sender`] of the next send of the call to `topic` and `key`. Each
    /// send of the call takes one, also a send whose payload has an event id.
    pub(crate) fn next_sender(&mut self, topic: Topic, key: &str) -> Sender {
        let sends = if self.unflushed.exceeded {
            0
        } else {
            self.call.count(topic, key)
        };
        Sender::Handler {
            source: self.call.source,
            sends,
        }
    }

    /// Holds `record` after the others.
    pub(crate) fn push(&mut self, record: Record) -> Result<(), BatchAccessError> {
        let work = &mut self.unflushed;
        if let Some(limit) = self.limit {
            let size = record.key.len() + record.payload.as_ref().map_or(0, |p| p.len());
            self.call.total += 1;
            self.call.bytes += size;
            work.bytes += size;
            if !work.topics.contains(&record.topic) {
                work.topics.push(record.topic);
            }
            if work.exceeded
                || work.topics.len() > 32
                || self.call.total > limit
                || self.call.bytes > MAX_BYTES
                || work.bytes > MAX_BYTES
                || (self.layer.sends != 0 && work.sends.len() >= 1024)
            {
                self.discard_call();
                self.unflushed.exceeded = true;
                return Err(BatchAccessError::TransactionLimit);
            }
        }
        work.sends.push(record);
        Ok(())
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

    pub(super) fn at_send_limit(&self) -> bool {
        self.limit.is_some()
            && (self.unflushed.exceeded
                || self.unflushed.sends.len() >= 1024
                || self.unflushed.bytes >= MAX_BYTES)
    }

    pub(super) fn has_sends(&self) -> bool {
        !self.unflushed.sends.is_empty()
    }

    /// Whether no work waits for a flush.
    pub(crate) fn is_empty(&self) -> bool {
        let unflushed = &self.unflushed;
        !unflushed.exceeded
            && unflushed.sends.is_empty()
            && unflushed.timers.is_none()
            && unflushed.answers.is_empty()
            && self.layer.timers.is_none()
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
            topics,
            timers,
            bytes,
        } = &mut self.layer;
        self.unflushed.sends.truncate(*sends);
        self.unflushed.topics.truncate(*topics);
        self.unflushed.exceeded = false;
        self.unflushed.bytes = *bytes;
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
        self.layer.bytes = self.unflushed.bytes;
        self.layer.topics = self.unflushed.topics.len();
        self.layer.answers = self.unflushed.answers.len();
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
        if self.counts.is_empty() {
            let (first, count) = self.first.get_or_insert((hash, 0));
            if *first == hash {
                *count += 1;
                return *count - 1;
            }
            self.counts.insert(*first, *count);
        }
        let count = self.counts.entry(hash).or_default();
        *count += 1;
        *count - 1
    }
}

impl Unflushed {
    pub(super) fn has_sends(&self) -> bool {
        !self.sends.is_empty()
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
            exceeded,
            ..
        } = self;
        if exceeded {
            return Some(PhaseFailure::HeldWork {
                batch: "prosody::send",
                category: ErrorCategory::Permanent,
            });
        }
        let sends = (!sends.is_empty()).then(|| {
            flush_held("prosody::send", cancel, async {
                let session = context
                    .state(Registered::new(LifecycleAccess))
                    .map_err(|_| Cause::Head(outbox.stopped()))?;
                let gate = session.attempt_view().gate();
                if gate.publisher.get().is_none() {
                    return sends.flush(outbox, cancel).await.map_err(Cause::Head);
                }
                let mut batch = Vec::with_capacity(sends.len());
                for record in sends.0 {
                    let headers = outbox
                        .prepare(&record, &record.span())
                        .map_err(Cause::Head)?
                        .headers;
                    batch.push(Output {
                        topic: record.topic,
                        key: record.key,
                        value: record.payload,
                        headers,
                        partition: None,
                    });
                }
                if weight(&batch) > MAX_BYTES {
                    return Err(Cause::Tail(too_large()));
                }
                let mut pending = gate.transaction.lock();
                if pending.is_some() {
                    return Err(Cause::Head(outbox.stopped()));
                }
                *pending = Some(Transaction::Held(batch));
                Ok(())
            })
        });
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
