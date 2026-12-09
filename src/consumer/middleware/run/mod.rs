//! The run path: how the middleware stack processes several messages of one
//! key in one attempt.
//!
//! A run gets one handler call for each message, in offset order, on one
//! keyed-state session. Each call reads what the calls before it wrote. The
//! run ends its attempt once, so its batch objects flush once and its stage
//! settles once. The single-event path does not use these traits.
//!
//! Two traits split the stack at the dedup filter. A layer at or above the
//! filter implements [`RunHandler`], and it decides whether the run goes on
//! as one attempt. The filter folds the calls. A layer below the filter
//! implements [`CallHandler`], which carries each call and the one end.

use std::future::Future;
use std::iter::once;

use strum::IntoStaticStr;
use tokio::sync::watch;
use uuid::Uuid;

use super::deduplication::{DedupIdentity, dedup_uuid_for_message};
use super::{Many, SettlementHandler};
use crate::consumer::Keyed;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, UncommittedMessage};
use crate::consumer::partition::{Rest, Run, RunBuf, ShutdownPhase};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::state::marker::LaterIds;
use crate::{EventIdentity, Key};

/// The messages of one [`Run`] and their dedup ids, in offset order.
///
/// Only a run makes it, so it holds the run's rules: it is never empty, and
/// every message has the head's key. The ids match the messages one to one.
/// The stack takes it by value, so the fold can pair each message with the
/// output of its own call.
pub(crate) struct RunMessages<P> {
    run: Run<UncommittedMessage<P>>,
    ids: RunIds,
    shutdown: watch::Receiver<ShutdownPhase>,
}

/// The dedup ids of a run: the head's id, and the ids of messages 2 to N.
#[derive(Clone, Debug)]
pub(crate) struct RunIds {
    head: Uuid,
    list: LaterIds,
}

/// How the calls of one run ended in the stack.
///
/// Each variant holds the sources of the run and one result for each call
/// that ran, in offset order. The settlement boundary calls exactly one apply
/// hook for each result.
///
/// The outputs stay in a `Vec` that is sized once. An output holds the
/// flushed objects of the run, and a measured output was 112 bytes. An
/// inline array would copy each output at each layer that maps it.
pub(crate) enum RunOutcome<P, O, E> {
    /// Every call that ran returned an output that settles its event, and
    /// the calls ended their attempt. Each source holds the output of its own
    /// call. A cut leaves the messages after the calls for a new attempt.
    Ended(Many<Source<P>, O>, Option<(Cut, Rest<Source<P>>)>),
    /// Every message of the run processes again, alone.
    Split(SplitCause, RunBuf<Source<P>>, Vec<Result<O, E>>),
    /// A terminal error or shutdown stopped the run. Every source aborts.
    Abandoned(RunBuf<Source<P>>, Vec<Result<O, E>>),
}

/// The source of a message of a run: its offset guard.
pub(crate) type Source<P> = UncommittedMessage<P>;

/// Why a run stopped before its last message. The calls that ran settle.
/// The variant name in snake case is the `end` attribute of the run length
/// metric.
#[derive(Clone, Copy, Debug, PartialEq, Eq, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub(crate) enum Cut {
    /// The next call could exceed half of the handler timeout.
    Timeout,
    /// A used batch object reached its limit.
    Limit,
    /// The partition drains, so the rest of the run waits for a new owner.
    Draining,
}

/// Why a run processes each of its messages again, alone. The variant name
/// in snake case is the `end` attribute of the run length metric.
///
/// A cause only labels the split: every split settles its sources and the
/// results of its calls the same way. So the causes before a call and the
/// causes after a call share one enum. A cause before a call holds no call.
/// The stack splits through [`RunOutcome::split`], and the partition splits a
/// repeated run before the stack.
#[derive(Clone, Copy, Debug, PartialEq, Eq, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub(crate) enum SplitCause {
    /// The key has deferred messages or deferred timers.
    Deferred,
    /// The dedup store holds an id of the run, or its read failed.
    Dedup,
    /// The context of the run has no keyed-state session.
    NoSession,
    /// A call failed.
    CallFailed,
    /// A call returned an output that does not settle the event.
    Bypassed,
    /// The end of the attempt failed.
    EndFailed,
    /// The store rejected the run's stage.
    StageRejected,
    /// The key was over the monopolization threshold when the run started.
    Monopolized,
    /// Two messages of the run have the same dedup id.
    RepeatedId,
}

/// A layer at or above the dedup filter on the run path.
///
/// Each layer states its own rule. There is no default, so a new layer cannot
/// skip a gate by omission.
pub(crate) trait RunHandler: SettlementHandler {
    /// Processes `run` as one attempt, or refuses it with a split.
    fn on_run<C>(
        &self,
        context: C,
        run: RunMessages<Self::Payload>,
    ) -> impl Future<Output = RunOutcome<Self::Payload, Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>;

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
    /// One call of a run.
    fn call<C>(
        &self,
        context: C,
        message: ConsumerMessage<Self::Payload>,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>;

    /// Ends the attempt for the first `ran` messages of `run`. Runs both
    /// phases once. Stages keyed state with the dedup ids of those messages.
    /// `first` is call 1's output. On success, the returned output carries
    /// the run's flushed objects.
    fn end<C>(
        &self,
        context: C,
        run: &RunMessages<Self::Payload>,
        ran: usize,
        first: Self::Output,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>;

    /// Aborts each batch object of a run that splits before its end.
    fn abort<C>(&self, context: C) -> impl Future<Output = ()> + Send
    where
        C: EventContext<Payload = Self::Payload>;

    /// Empties the run's slots when the run's future drops. It never blocks.
    fn clear<C: EventContext>(&self, context: &C);
}

impl<P: EventIdentity> RunMessages<P> {
    /// The messages of `run`, with the ids that `identity` derives.
    pub(crate) fn new(
        run: Run<UncommittedMessage<P>>,
        identity: DedupIdentity<'_>,
        shutdown: watch::Receiver<ShutdownPhase>,
    ) -> Self {
        let messages = run.messages();
        let id = |message: &Source<P>| dedup_uuid_for_message(identity, message.message());
        let ids = RunIds {
            head: id(&messages[0]),
            list: LaterIds::new(messages[1..].iter().map(id)),
        };
        Self { run, ids, shutdown }
    }
}

impl<P> RunMessages<P> {
    /// The key of the run.
    pub(crate) fn key(&self) -> &Key {
        self.head().key()
    }

    /// The first message.
    pub(crate) fn head(&self) -> &Source<P> {
        &self.messages()[0]
    }

    /// The messages, in offset order.
    pub(crate) fn messages(&self) -> &[Source<P>] {
        self.run.messages()
    }

    /// The dedup ids, in offset order.
    pub(crate) fn ids(&self) -> &RunIds {
        &self.ids
    }

    /// Whether the partition drains.
    pub(crate) fn draining(&self) -> bool {
        *self.shutdown.borrow() >= ShutdownPhase::Draining
    }

    /// The sources, in offset order.
    pub(crate) fn into_sources(self) -> RunBuf<Source<P>> {
        self.run.into_messages()
    }

    /// The run that ended after its calls. Pairs the head with `first`, and
    /// each output of `rest` with the next message. Each output is the output
    /// of its own message's call. A `cut` leaves the messages after the calls
    /// for a new attempt. `cut` is `Some` exactly when the calls stopped
    /// before the last message.
    pub(crate) fn ended<O, E>(
        self,
        first: O,
        rest: Vec<O>,
        cut: Option<Cut>,
    ) -> RunOutcome<P, O, E> {
        let calls = rest.len() + 1;
        let later = self.ids.list(calls);
        let (mut sources, after) = self.run.cut(calls);
        // A run is never empty, so the cut keeps its head.
        let first = (sources.remove(0), first);
        let rest = sources.into_iter().zip(rest).collect();
        RunOutcome::Ended(Many { first, rest, later }, cut.zip(after))
    }
}

impl RunIds {
    /// The ids of a run of one message, for tests that open a run without
    /// its messages.
    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self {
            head: Uuid::nil(),
            list: LaterIds::EMPTY,
        }
    }

    /// The head's id.
    pub(crate) fn head(&self) -> Uuid {
        self.head
    }

    /// Every id, in offset order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = Uuid> + '_ {
        once(self.head).chain(self.list.ids())
    }

    /// The ids of messages 2 to `calls`.
    pub(crate) fn list(&self, calls: usize) -> LaterIds {
        self.list.prefix(calls.saturating_sub(1))
    }
}

impl<P, O, E> RunOutcome<P, O, E> {
    /// A run that splits before any call ran.
    pub(crate) fn split(cause: SplitCause, run: RunMessages<P>) -> Self {
        Self::Split(cause, run.into_sources(), Vec::new())
    }

    /// Maps each call's result into an outer layer's shape.
    pub(crate) fn map<O2, E2>(
        self,
        ok: impl Fn(O) -> O2,
        err: impl Fn(E) -> E2,
    ) -> RunOutcome<P, O2, E2> {
        let calls = |calls: Vec<Result<O, E>>| {
            calls
                .into_iter()
                .map(|result| result.map(&ok).map_err(&err))
                .collect()
        };
        let pair = |(source, output)| (source, ok(output));
        match self {
            Self::Ended(Many { first, rest, later }, cut) => {
                let first = pair(first);
                let rest = rest.into_iter().map(&pair).collect();
                RunOutcome::Ended(Many { first, rest, later }, cut)
            }
            Self::Split(cause, sources, results) => {
                RunOutcome::Split(cause, sources, calls(results))
            }
            Self::Abandoned(sources, results) => RunOutcome::Abandoned(sources, calls(results)),
        }
    }
}

/// Whether a call's result stops the run: a terminal error abandons it.
pub(crate) fn abandons<O, E: ClassifyError>(result: &Result<O, E>) -> bool {
    result
        .as_ref()
        .is_err_and(|error| error.classify_error() == ErrorCategory::Terminal)
}
