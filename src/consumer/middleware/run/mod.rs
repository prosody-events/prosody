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
use crate::Key;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::partition::ShutdownPhase;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::marker::RunList;

/// The messages of one run of a key and their dedup ids, in offset order. A
/// run is never empty.
pub(crate) struct RunMessages<P> {
    key: Key,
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

/// The calls of one run and how the run ended.
///
/// `calls` holds one result for each call that ran, in offset order. Every
/// call that ran gets exactly one apply hook from the run settle.
pub(crate) struct Ran<O, E> {
    /// The result of each call that ran.
    pub(crate) calls: Vec<Result<O, E>>,
    /// How the run ended.
    pub(crate) end: RunEnd,
}

/// How a run ended in the stack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunEnd {
    /// The calls that ran ended their attempt. A cut leaves the rest of the
    /// run for a new attempt.
    Ended(Option<Cut>),
    /// Every message of the run processes again, alone.
    Split(SplitCause),
    /// A terminal error or shutdown stopped the run. Every source aborts.
    Abandoned,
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
    /// A layer above the calls refused the run.
    Gate(&'static str),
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

impl<P> RunMessages<P> {
    /// The messages of a run of `key`, with their ids. The dispatch of a run
    /// is the only caller.
    pub(crate) fn new(
        key: Key,
        messages: Vec<ConsumerMessage<P>>,
        ids: RunIds,
        shutdown: watch::Receiver<ShutdownPhase>,
    ) -> Self {
        Self {
            key,
            messages,
            ids,
            shutdown,
        }
    }

    /// The key of the run.
    pub(crate) fn key(&self) -> &Key {
        &self.key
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
    /// The ids of a run whose head has `head` and whose later messages have
    /// the ids of `list`.
    pub(crate) fn new(head: Uuid, list: RunList) -> Self {
        Self { head, list }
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
        Self {
            calls: Vec::new(),
            end: RunEnd::Split(cause),
        }
    }

    /// Maps each call's result into an outer layer's shape.
    pub(crate) fn map<O2, E2>(self, ok: impl Fn(O) -> O2, err: impl Fn(E) -> E2) -> Ran<O2, E2> {
        Ran {
            calls: self
                .calls
                .into_iter()
                .map(|result| result.map(&ok).map_err(&err))
                .collect(),
            end: self.end,
        }
    }
}

/// Whether a call's result stops the run: a terminal error abandons it.
pub(crate) fn abandons<O, E: ClassifyError>(result: &Result<O, E>) -> bool {
    result
        .as_ref()
        .is_err_and(|error| error.classify_error() == ErrorCategory::Terminal)
}
