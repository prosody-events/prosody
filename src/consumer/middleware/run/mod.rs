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
//! implements [`RunCall`], which carries each call and the one end.

use std::future::Future;
use std::iter::once;

use tokio::sync::watch;
use uuid::Uuid;

use super::SettlementHandler;
use super::deduplication::{DedupIdentity, dedup_uuid_for_message};
use crate::consumer::Keyed;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, UncommittedMessage};
use crate::consumer::partition::{Run, ShutdownPhase};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::state::marker::RunList;
use crate::{EventIdentity, Key};

/// The messages of one [`Run`] and their dedup ids, in offset order.
///
/// Only a run makes it, so it holds the run's rules: it is never empty, and
/// every message has the head's key. The ids match the messages one to one.
pub(crate) struct RunMessages<P> {
    messages: Vec<ConsumerMessage<P>>,
    ids: RunIds,
    shutdown: watch::Receiver<ShutdownPhase>,
}

/// The dedup ids of a run: the head's id, and the ids of messages 2 to N.
#[derive(Clone, Debug)]
pub(crate) struct RunIds {
    head: Uuid,
    list: RunList,
}

/// How the calls of one run ended in the stack.
///
/// Each variant holds one result for each call that ran, in offset order.
/// The run settle gives each of them exactly one apply hook.
pub(crate) enum Ran<O, E> {
    /// Every call that ran returned an output that settles its event, and
    /// the calls ended their attempt. `first` is the output of the end, which
    /// carries the run's flushed objects. `rest` holds the outputs of calls 2
    /// onward. A cut leaves the messages after the calls for a new attempt.
    Ended {
        first: O,
        rest: Vec<O>,
        cut: Option<Cut>,
    },
    /// Every message of the run processes again, alone.
    Split(SplitCause, Vec<Result<O, E>>),
    /// A terminal error or shutdown stopped the run. Every source aborts.
    Abandoned(Vec<Result<O, E>>),
}

/// Why a run stopped before its last message. The calls that ran settle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cut {
    /// The next call could exceed half of the handler timeout.
    Budget,
    /// A batch object asked to flush.
    Flush,
    /// The partition drains, so the rest of the run waits for a new owner.
    Draining,
}

/// Why a run processes each of its messages again, alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SplitCause {
    /// The key has deferred messages or deferred timers.
    Deferred,
    /// The dedup store holds an id of the run, or its read failed.
    Seen,
    /// The context of the run has no keyed-state session.
    Session,
    /// A call failed.
    Call,
    /// A call returned an output that does not settle the event.
    Output,
    /// A call asked for a mid-handler `commit()` or `rollback()`.
    Commit,
    /// The end of the attempt failed.
    Phase,
    /// The store rejected the run's stage.
    Stage,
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
        run: &RunMessages<Self::Payload>,
    ) -> impl Future<Output = Ran<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>;

    /// The partition's alert for a message that a terminal error aborts. The
    /// outermost retry layer owns it, so a run and a single message share
    /// one alert. A stack with no retry layer has none.
    fn abort_alert(&self) -> Option<&RetryAlert>;
}

/// A layer below the dedup filter on the run path.
///
/// [`call`](Self::call) carries one call of a run. The calls hold their batch
/// work, sends, and timer changes, and [`end`](Self::end) applies all of it
/// once. A run that splits before its end calls [`abort`](Self::abort). A run
/// future that drops calls [`clear`](Self::clear).
pub(crate) trait RunCall: SettlementHandler {
    /// One call of a run.
    fn call<C>(
        &self,
        context: C,
        message: ConsumerMessage<Self::Payload>,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>;

    /// Ends the attempt of the calls of the first `ran` messages of `run`:
    /// runs both phases once, and stages keyed state with their ids.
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
        run: &Run<UncommittedMessage<P>>,
        identity: DedupIdentity<'_>,
        shutdown: watch::Receiver<ShutdownPhase>,
    ) -> Self {
        let messages: Vec<_> = run
            .messages()
            .iter()
            .map(|message| message.message().clone())
            .collect();
        let id = |message| dedup_uuid_for_message(identity, message);
        let ids = RunIds {
            head: id(&messages[0]),
            list: RunList::new(messages[1..].iter().map(id)),
        };
        Self {
            messages,
            ids,
            shutdown,
        }
    }
}

impl<P> RunMessages<P> {
    /// The key of the run.
    pub(crate) fn key(&self) -> &Key {
        self.head().key()
    }

    /// The first message.
    pub(crate) fn head(&self) -> &ConsumerMessage<P> {
        &self.messages[0]
    }

    /// The messages, in offset order.
    pub(crate) fn messages(&self) -> &[ConsumerMessage<P>] {
        &self.messages
    }

    /// The dedup ids, in offset order.
    pub(crate) fn ids(&self) -> &RunIds {
        &self.ids
    }

    /// Whether the partition drains.
    pub(crate) fn draining(&self) -> bool {
        *self.shutdown.borrow() >= ShutdownPhase::Draining
    }
}

impl RunIds {
    /// The head's id.
    pub(crate) fn head(&self) -> Uuid {
        self.head
    }

    /// Every id, in offset order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = Uuid> + '_ {
        once(self.head).chain(self.list.ids())
    }

    /// The ids of messages 2 to `calls`.
    pub(crate) fn list(&self, calls: usize) -> RunList {
        self.list.prefix(calls.saturating_sub(1))
    }
}

impl<O, E> Ran<O, E> {
    /// A run that splits before any call ran.
    pub(crate) fn split(cause: SplitCause) -> Self {
        Self::Split(cause, Vec::new())
    }

    /// The count of calls of a run that ended, and its cut.
    pub(crate) fn ended(&self) -> Option<(usize, Option<Cut>)> {
        match self {
            Self::Ended { rest, cut, .. } => Some((rest.len() + 1, *cut)),
            Self::Split(..) | Self::Abandoned(_) => None,
        }
    }

    /// Maps each call's result into an outer layer's shape.
    pub(crate) fn map<O2, E2>(self, ok: impl Fn(O) -> O2, err: impl Fn(E) -> E2) -> Ran<O2, E2> {
        let calls = |calls: Vec<Result<O, E>>| {
            calls
                .into_iter()
                .map(|result| result.map(&ok).map_err(&err))
                .collect()
        };
        match self {
            Self::Ended { first, rest, cut } => Ran::Ended {
                first: ok(first),
                rest: rest.into_iter().map(&ok).collect(),
                cut,
            },
            Self::Split(cause, results) => Ran::Split(cause, calls(results)),
            Self::Abandoned(results) => Ran::Abandoned(calls(results)),
        }
    }
}

/// Whether a call's result stops the run: a terminal error abandons it.
pub(crate) fn abandons<O, E: ClassifyError>(result: &Result<O, E>) -> bool {
    result
        .as_ref()
        .is_err_and(|error| error.classify_error() == ErrorCategory::Terminal)
}
