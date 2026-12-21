//! Prosody's own batches: the sends and the application timer calls that a
//! handler makes through its context, and the answers of its calls. The leaf
//! handler holds them while the handler runs, and flushes them in phase 1
//! beside the user's objects.

mod admission;
mod answer;
mod call;
mod send;
#[cfg(test)]
mod tests;

pub use admission::CallLimitError;
pub(crate) use admission::{Admission, Size, admit, check_call};
pub use answer::Answer;
pub(crate) use answer::{Unsent, hold_answer};
pub(crate) use call::Weight;
pub(crate) use send::Sends;
pub use send::{EnqueueError, Outbox, Record};

use super::error::{FlushError, PhaseFailure};
use super::method::flush_held;
use super::{BatchAccessError, CancelSignal};
use crate::Topic;
use crate::consumer::event_context::EventContext;
use crate::coordinator::{Plan, Transactional};
use crate::decision::limits::TRANSACTION;
use crate::error::{ClassifyError, ErrorCategory};
use crate::record::Sender;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use crate::timers::TimerChange;
use crate::timers::change::Flush;
use crate::timers::datetime::CompactDateTime;
use answer::{Answers, deliver_all};
use call::{CallSends, Held, Mark};
use futures::future::{OptionFuture, join3};
use std::future::ready;
use std::mem::take;
use std::sync::Arc;
use thiserror::Error;
use uuid::Uuid;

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
    /// The count of the sends of `unflushed`, which one transaction
    /// publishes together. A call of a run can add sends to the sends of the
    /// earlier calls. Only a partition that sends transactionally counts
    /// them.
    open: Held,
    attempt_timers: TimerChange,
    call: CallSends,
    layer: CallLayer,
}

/// The work of the running handler call that a discard drops: the records
/// and the answers of `unflushed` from these positions, the count of `open`
/// before them, and the call's own timer calls. `timers` is `None` when the
/// call made no timer call.
#[derive(Default)]
struct CallLayer {
    sends: usize,
    answers: usize,
    /// A prior call counts even if it sent no records.
    open: Option<Mark>,
    timers: Option<TimerChange>,
}

/// The name of the held sends in spans, logs, and failures.
pub(in crate::batch) const SEND: &str = "prosody::send";

/// The work that one flush applies: the records, the timer calls, and the
/// answers since the last commit. `timers` is `None` when the handler made no
/// timer call. `refused` is the limit that a call broke, which fails the
/// flush before any send.
///
/// Do not put the work of a failed flush back: the attempt fails, and a
/// retry holds the work again.
#[derive(Default)]
pub(crate) struct Unflushed {
    sends: Sends,
    timers: Option<TimerChange>,
    answers: Answers,
    refused: Option<CallLimitError>,
}

impl HeldWork {
    /// Starts the call of the event `source`.
    pub(crate) fn start_call(&mut self, source: Uuid) {
        self.call = CallSends::new(source);
    }

    /// The [`Sender`] of the next send of the call to `topic` and `key`. Each
    /// send of the call takes one, also a send whose payload has an event id.
    ///
    /// # Errors
    ///
    /// [`BatchAccessError::CallLimit`] when the call is refused. It then
    /// counts no more sends.
    pub(crate) fn next_sender(
        &mut self,
        topic: Topic,
        key: &str,
    ) -> Result<Sender, BatchAccessError> {
        match self.call.refused {
            Some(error) => Err(BatchAccessError::CallLimit(error)),
            None => Ok(self.call.sender(topic, key)),
        }
    }

    /// Holds `record` after the others. Check the call limit first.
    /// Only one call can exceed the grouping target. A later call that
    /// crosses it must run again alone.
    ///
    /// # Errors
    ///
    /// [`BatchAccessError::CallLimit`] when the record does not fit, or an
    /// earlier record of the call did not. The call then drops its records
    /// since the layer started, and holds no more.
    pub(crate) fn push(
        &mut self,
        record: Record,
        limit: Option<(Weight, usize)>,
    ) -> Result<(), BatchAccessError> {
        if let Some((limit, bytes)) = limit {
            let admitted = self.call.admit(&record, bytes, limit).and_then(|()| {
                let combined = if self.layer.open.is_some() {
                    Weight {
                        records: limit.records.min(TRANSACTION.records),
                        bytes: limit.bytes.min(TRANSACTION.bytes),
                    }
                } else {
                    limit
                };
                self.open
                    .add(record.topic, bytes, combined)
                    .map_err(|_| CallLimitError::Run)
            });
            if let Err(error) = admitted {
                self.unflushed.sends.truncate(self.layer.sends);
                self.open.restore(self.layer.open.unwrap_or_default());
                self.call.clear();
                self.call.refused = Some(error);
                return Err(BatchAccessError::CallLimit(error));
            }
        }
        self.unflushed.sends.push(record);
        Ok(())
    }

    /// A call above the target closes the run before another call can join.
    pub(in crate::batch) fn above_target(&self) -> bool {
        let Weight { records, bytes } = self.open.weight;
        records > TRANSACTION.records || bytes > TRANSACTION.bytes
    }

    /// The failure of the running call when it was refused. A call of a run
    /// fails with it, also when its handler ignored the refusal.
    pub(crate) fn refusal<F>(&self) -> Option<PhaseFailure<F>> {
        self.call.refused.map(|error| PhaseFailure::HeldWork {
            batch: SEND,
            category: BatchAccessError::from(error).classify_error(),
        })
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

    /// Whether no work waits for a flush. A refused call waits for the flush
    /// that fails.
    pub(crate) fn is_empty(&self) -> bool {
        let unflushed = &self.unflushed;
        unflushed.sends.is_empty()
            && unflushed.timers.is_none()
            && unflushed.answers.is_empty()
            && unflushed.refused.is_none()
            && self.layer.timers.is_none()
            && self.call.refused.is_none()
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
        self.open.restore(Mark::default());
        take(&mut self.unflushed)
    }

    /// Drops the work that the running call held since it started or since
    /// the last flush, and its count. The work of the earlier calls stays.
    pub(crate) fn discard_call(&mut self) {
        let CallLayer {
            sends,
            answers,
            open,
            timers,
        } = &mut self.layer;
        self.unflushed.sends.truncate(*sends);
        self.unflushed.answers.truncate(*answers);
        self.open.restore(open.unwrap_or_default());
        *timers = None;
        self.call.clear();
        self.call.refused = None;
    }

    /// Closes the layer of the running call: its timer calls join the
    /// change of the attempt and the change of the next flush, and the next
    /// layer starts after its records and answers. A refused call fails the
    /// next flush.
    pub(crate) fn close_call(&mut self) {
        if let Some(timers) = self.layer.timers.take() {
            self.attempt_timers.merge(&timers);
            (self.unflushed.timers.get_or_insert_default()).merge(&timers);
        }
        self.layer.sends = self.unflushed.sends.len();
        self.layer.answers = self.unflushed.answers.len();
        self.layer.open = Some(self.open.mark());
        self.unflushed.refused = self.unflushed.refused.or(self.call.refused);
    }
}

/// A collection commit found held sends of a partition that sends
/// transactionally. Only a whole commit or the end of an attempt can publish
/// them, so the call cannot run any other way.
#[derive(Debug, Error)]
#[error("a collection commit cannot publish the held sends of a transactional input")]
struct CommitWithSends;

/// A collection commit with held sends is an error in the handler code, not
/// corrupt data. The attempt retries, so the key stops and the alert names
/// the error, but no event is lost.
impl ClassifyError for CommitWithSends {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Transient
    }
}

/// Flushes `sends`. A partition that sends transactionally sends them in a
/// transaction, which settle or the whole commit then publishes. Any other
/// partition sends them through `outbox`. `publish` names the calls that a
/// transaction of this flush completes, and is `None` when no transaction
/// can follow this flush. A `refused` flush fails before any send.
async fn send<C, O, F>(
    context: &C,
    outbox: &O,
    sends: Sends,
    refused: Option<CallLimitError>,
    cancel: CancelSignal<'_>,
    publish: Option<Plan>,
) -> Option<PhaseFailure<F>>
where
    C: EventContext,
    O: Outbox<C::Payload>,
{
    if let Some(error) = refused {
        return flush_held(SEND, cancel, ready(Err(BatchAccessError::CallLimit(error)))).await;
    }
    let Ok(lifecycle) = context.state(Registered::new(LifecycleAccess)) else {
        return flush_held(SEND, cancel, sends.flush(outbox, cancel)).await;
    };
    let plan = match publish {
        Some(plan) => plan,
        None if lifecycle.transactional().selected() => {
            return flush_held(SEND, cancel, ready(Err(CommitWithSends))).await;
        }
        None => return flush_held(SEND, cancel, sends.flush(outbox, cancel)).await,
    };
    match lifecycle.prepare(sends, plan, cancel) {
        Ok(prepare) => flush_held(SEND, cancel, prepare).await,
        Err(sends) => flush_held(SEND, cancel, sends.flush(outbox, cancel)).await,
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
    /// `publish` names the calls that a transaction of this flush completes.
    /// It is `None` when no transaction can follow this flush: only the end
    /// of an attempt and a whole commit can publish. Only then can the sends
    /// of a partition that sends transactionally flush.
    pub(crate) async fn flush<C, O, F>(
        self,
        context: &C,
        outbox: &O,
        cancel: CancelSignal<'_>,
        publish: Option<Plan>,
    ) -> Option<PhaseFailure<F>>
    where
        C: EventContext,
        O: Outbox<C::Payload>,
    {
        let Self {
            sends,
            mut timers,
            answers,
            refused,
        } = self;
        if let Some(change) = &mut timers
            && matches!(publish, Some(Plan::Attempt { .. }))
        {
            change.1 = Flush::Final;
        }
        let sends = (refused.is_some() || !sends.is_empty())
            .then(|| send(context, outbox, sends, refused, cancel, publish));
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
