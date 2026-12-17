//! The run path: how the middleware stack processes several records of one
//! key in one attempt.
//!
//! A run gets one handler call for each record, in offset order, on one
//! keyed-state session. Each call reads what the calls before it wrote. The
//! run ends its attempt once, so its batch objects flush once and its stage
//! settles once. The single-event path does not use these traits.
//!
//! The stack takes the records of a run from a [`RunSource`]. Two traits
//! split the stack at the dedup filter. A layer at or above the filter
//! implements [`RunHandler`], and it decides whether the run goes on as one
//! attempt. The filter folds the calls: it pulls each record from the source
//! after the call before it settled its event. A layer below the filter
//! implements [`CallHandler`], which carries each call and the one end. The
//! stack returns the source in its [`RunOutcome`], and the dispatch that made
//! the source settles its records.

use std::future::Future;

use crate::batch::CallDiscarded;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerRecord;
use crate::consumer::middleware::SettlementHandler;
use crate::error::RetryAlert;
use uuid::Uuid;

pub(crate) use outcome::{Cut, Outputs, RunOutcome, SplitCause, Stop, abandons};
pub(crate) use source::{Remaining, RunRecords, RunSource};

mod outcome;
mod source;

/// A layer at or above the dedup filter on the run path.
///
/// Each layer states its own rule. There is no default, so a new layer cannot
/// skip a gate by omission.
pub(crate) trait RunHandler: SettlementHandler {
    /// Processes `run` as one attempt, or refuses it with a split.
    fn on_run<C, R>(
        &self,
        context: C,
        run: R,
    ) -> impl Future<Output = RunOutcome<R, Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>,
        R: RunSource<Payload = Self::Payload>;

    /// The partition's alert for a message that a terminal error aborts. The
    /// outermost retry layer owns it, so a run and a single message share
    /// one alert. A stack with no retry layer has none.
    fn abort_alert(&self) -> Option<&RetryAlert>;
}

/// A layer below the dedup filter on the run path.
///
/// The calls queue their batch work, sends, and timer changes, and
/// [`end`](Self::end) applies all of it once. Do not fold [`call`](Self::call)
/// into `on_message`. The leaf, timeout, and telemetry layers would then read
/// session state, and the single-event path would contain run code.
pub(crate) trait CallHandler: SettlementHandler {
    /// One call of a run for `record`, whose dedup id is `id`, with the
    /// demand that the source gives it. The leaf calls the handler method of
    /// the record's kind. The id is the send source of the call, and the end
    /// stages it when the call returns `Ok`.
    fn call<C>(
        &self,
        context: C,
        record: ConsumerRecord<Self::Payload>,
        id: Uuid,
        demand: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>;

    /// Ends the attempt for the first `ran` calls of `run`. Runs both phases
    /// once. Stages keyed state with the dedup ids that the gate collected
    /// for those calls. `first` is call 1's output. On success, the returned
    /// output carries the run's flushed objects.
    fn end<C, R>(
        &self,
        context: C,
        run: &R,
        ran: usize,
        first: Self::Output,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>,
        R: RunSource;

    /// Discards the call that returned last, after it failed. The leaf
    /// drops the call's held work and keyed-state call layer, and keeps the
    /// work of the calls before it. Returns `None`, and discards nothing,
    /// when a current batch object can hold work of the call or a commit
    /// failed. Each layer between the fold and the leaf forwards it.
    fn discard<C>(&self, context: C) -> impl Future<Output = Option<CallDiscarded>> + Send
    where
        C: EventContext<Payload = Self::Payload>;

    /// Aborts each batch object of a run that splits before its end.
    fn abort<C>(&self, context: C) -> impl Future<Output = ()> + Send
    where
        C: EventContext<Payload = Self::Payload>;

    /// Empties the run's slots when the run's future drops. It never blocks.
    fn clear<C: EventContext>(&self, context: &C);
}
