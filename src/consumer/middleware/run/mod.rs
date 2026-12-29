//! The run path: how the middleware stack processes several records of one
//! key in one attempt.
//!
//! A run gets one handler call for each record, in offset order, on one
//! keyed-state session. Each call reads what the calls before it wrote. The
//! run ends its attempt once, so its batch objects flush once and its stage
//! settles once. The single-event path does not use these traits.
//!
//! Two traits split the stack at the dedup filter. A layer at or above the
//! filter implements [`RunHandler`], and it decides whether the run goes on
//! as one attempt. The filter folds the calls. A layer below the filter
//! implements [`CallHandler`], which carries each call and the one end.

use std::future::Future;
use std::iter::{empty, once};

use strum::IntoStaticStr;
use tokio::sync::watch;
use uuid::Uuid;

use super::SettlementHandler;
use super::deduplication::{DedupIdentity, dedup_uuid_for_record};
use crate::batch::CallDiscarded;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerRecord, UncommittedRecord};
use crate::consumer::partition::{Run, RunBuf, ShutdownPhase};
use crate::consumer::{DemandType, Keyed};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::state::marker::LaterIds;
use crate::timers::UncommittedTimer;
use crate::{EventIdentity, Key, Offset};

/// The shared calls of a key. The dispatcher keeps the offset guards or the
/// retry timer until the calls finish.
pub(crate) struct RunRecords<P> {
    pub(crate) records: RunBuf<ConsumerRecord<P>>,
    pub(crate) calls: usize,
    pub(crate) ids: RunIds,
    shutdown: watch::Receiver<ShutdownPhase>,
    demand: DemandType,
    /// Drop releases the spans and permits of this prefix. A live replay
    /// keeps its records. A reload always returns all its permits.
    pub(crate) released: usize,
}

impl<P> Drop for RunRecords<P> {
    fn drop(&mut self) {
        for record in self.records.iter().take(self.released) {
            record.release();
        }
    }
}

/// Only a deferred run reads more records after the first call succeeds.
pub(crate) type Tail<P> = RunBuf<(ConsumerRecord<P>, Uuid)>;

/// The dedup ids of a run: the head's id, and the ids of records 2 to N.
#[derive(Clone, Debug)]
pub(crate) struct RunIds {
    head: Uuid,
    list: LaterIds,
}

/// The successful prefix and the optional failure of the next call.
pub(crate) struct Outputs<O, E> {
    pub(crate) first: O,
    pub(crate) rest: Vec<O>,
    pub(crate) discarded: Option<E>,
}

impl<O, E> Outputs<O, E> {
    pub(crate) fn results(self) -> Vec<Result<O, E>> {
        let mut results = Vec::with_capacity(self.calls() + usize::from(self.discarded.is_some()));
        results.push(Ok(self.first));
        results.extend(self.rest.into_iter().map(Ok));
        results.extend(self.discarded.map(Err));
        results
    }

    pub(crate) fn calls(&self) -> usize {
        self.rest.len() + 1
    }
}

/// The dispatcher pairs the results with its sources in call order.
pub(crate) enum RunOutcome<O, E> {
    Ended(Outputs<O, E>, Option<Stop>),
    Split(SplitCause, Vec<Result<O, E>>),
    Rerun(Vec<Result<O, E>>),
    Abandoned(Vec<Result<O, E>>),
}

/// Why the calls of a run that ended stopped before its last record.
pub(crate) enum Stop {
    /// The fold cut the run before the next call.
    Cut(Cut),
    /// The next call failed, and the leaf discarded it. Its record
    /// processes alone.
    Failed(CallDiscarded),
}

/// Why a run stopped before its last record. The calls that ran settle.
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
    /// The call of the next record failed in an earlier attempt of the run,
    /// so that record processes alone.
    Failed,
}

/// Why a run processes each of its records again, alone. The variant name
/// in snake case is the `end` attribute of the run length metric.
///
/// A failed retry of the head keeps its backoff. Other splits send the
/// head to single dispatch.
/// A failed call k, for k of 2 or more, does not split: the fold discards
/// it, or the run runs again shorter. See [`RunOutcome`]. The stack splits
/// through [`RunOutcome::Split`], and the partition splits a repeated run
/// before the stack.
#[derive(Clone, Copy, Debug, PartialEq, Eq, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub(crate) enum SplitCause {
    /// The key has deferred messages or deferred timers.
    Deferred,
    /// The dedup store holds an id of the run, or its read failed.
    Dedup,
    /// The context of the run ended before the run started, so it has no
    /// session. Every dispatch opens a session, also when the handler uses no
    /// keyed state.
    NoSession,
    /// Call 1 failed.
    CallFailed,
    /// Call 1 returned an output that does not settle its event.
    Bypassed,
    /// The end of the attempt failed. A rejected stage fails the end of a
    /// run of two or more calls.
    EndFailed,
    /// The key was over the monopolization threshold when the run started.
    Monopolized,
    /// Two records of the run have the same dedup id.
    RepeatedId,
}

/// A timer retries a shorter prefix only when the last call could not
/// discard its batch work. The failed offset strictly decreases.
pub(crate) enum Replay<U> {
    Single(U),
    Shorter(U, FailedCall),
}

#[derive(Clone, Copy)]
pub(crate) struct FailedCall {
    pub(crate) offset: Offset,
    pub(crate) transient: bool,
    pub(crate) after: Offset,
}

/// The limit and retry history of one firing.
pub(crate) struct ReloadRun<'a> {
    pub(crate) limit: usize,
    pub(crate) before: Option<FailedCall>,
    pub(crate) shutdown: watch::Receiver<ShutdownPhase>,
    pub(crate) alert: &'a RetryAlert,
}

/// A layer at or above the dedup filter on the run path.
///
/// Each layer must decide whether to continue the run.
pub(crate) trait RunHandler: SettlementHandler {
    /// Processes `run` as one attempt, or refuses it with a split.
    fn on_run<C>(
        &self,
        context: C,
        run: &mut RunRecords<Self::Payload>,
        tail: impl Future<Output = Tail<Self::Payload>> + Send,
    ) -> impl Future<Output = RunOutcome<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>;

    /// Returns the timer for single dispatch when this stack has no reload
    /// path.
    fn reload<C, U>(
        &self,
        _context: C,
        timer: U,
        _attempt: &ReloadRun<'_>,
    ) -> impl Future<Output = Option<Replay<U>>> + Send
    where
        C: EventContext<Payload = Self::Payload>,
        U: UncommittedTimer,
    {
        async move { Some(Replay::Single(timer)) }
    }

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
    /// One call of a run. The leaf calls the handler method of the record's
    /// kind.
    fn call<C>(
        &self,
        context: C,
        record: ConsumerRecord<Self::Payload>,
        demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>;

    /// Ends the attempt for the first `ran` records of `run`. Runs both
    /// phases once. Stages keyed state with the dedup ids of those records.
    /// `first` is call 1's output. On success, the returned output carries
    /// the run's flushed objects.
    fn end<C>(
        &self,
        context: C,
        run: &RunRecords<Self::Payload>,
        ran: usize,
        first: Self::Output,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>;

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

impl<P> RunRecords<P> {
    pub(crate) fn new(
        run: &Run<UncommittedRecord<P>>,
        calls: usize,
        identity: DedupIdentity<'_>,
        shutdown: watch::Receiver<ShutdownPhase>,
    ) -> Self
    where
        P: EventIdentity,
    {
        let records: RunBuf<_> = run
            .records()
            .iter()
            .map(|source| source.record().clone())
            .collect();
        let id = |record: &ConsumerRecord<P>| dedup_uuid_for_record(identity, record);
        let ids = RunIds {
            head: id(&records[0]),
            list: LaterIds::new(records[1..].iter().map(id)),
        };
        Self {
            calls: calls.clamp(1, records.len()),
            records,
            ids,
            shutdown,
            demand: DemandType::Normal,
            released: 0,
        }
    }

    pub(crate) fn deferred(
        record: ConsumerRecord<P>,
        head: Uuid,
        retry: u32,
        calls: usize,
        shutdown: watch::Receiver<ShutdownPhase>,
    ) -> Self {
        Self {
            records: smallvec::smallvec![record],
            calls,
            ids: RunIds {
                head,
                list: LaterIds::new(empty()),
            },
            shutdown,
            demand: DemandType::Failure { retry },
            released: calls,
        }
    }

    pub(crate) fn key(&self) -> &Key {
        self.records[0].key()
    }

    pub(crate) fn demand(&self, index: usize) -> DemandType {
        match self.demand {
            DemandType::Failure { .. } if index > 0 => DemandType::Failure { retry: 1 },
            demand => demand,
        }
    }

    pub(crate) fn extend(&mut self, tail: Tail<P>) {
        debug_assert_eq!(self.records.len(), 1, "Only the head can start a reload");
        debug_assert!(tail.len() < self.calls, "A reload must fit the run limit");
        self.ids.list = LaterIds::new(tail.iter().map(|(_, id)| *id));
        self.records
            .extend(tail.into_iter().map(|(record, _)| record));
    }

    pub(crate) fn draining(&self) -> bool {
        *self.shutdown.borrow() >= ShutdownPhase::Draining
    }
}

impl RunIds {
    /// The ids of a run of one record, for tests that open a run without
    /// its records.
    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self {
            head: Uuid::nil(),
            list: LaterIds::EMPTY,
        }
    }

    /// The ids `head` and `later` of a run, for tests that open a run
    /// without its records.
    #[cfg(test)]
    pub(crate) fn of(head: Uuid, later: &[Uuid]) -> Self {
        Self {
            head,
            list: LaterIds::new(later.iter().copied()),
        }
    }

    /// The head's id.
    pub(crate) fn head(&self) -> Uuid {
        self.head
    }

    /// The id of record `index`, from zero.
    pub(crate) fn get(&self, index: usize) -> Option<Uuid> {
        match index.checked_sub(1) {
            None => Some(self.head),
            Some(later) => self.list.get(later),
        }
    }

    /// Every id, in offset order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = Uuid> + '_ {
        once(self.head).chain(self.list.ids())
    }

    /// The ids of records 2 to `calls`.
    pub(crate) fn list(&self, calls: usize) -> LaterIds {
        self.list.prefix(calls.saturating_sub(1))
    }
}

impl<O, E> RunOutcome<O, E> {
    /// A failed call can leave a prefix only after the leaf discards it.
    pub(crate) fn ended(
        first: O,
        rest: Vec<O>,
        cut: Option<Cut>,
        failed: Option<(E, CallDiscarded)>,
    ) -> Self {
        let (discarded, stop) = match failed {
            None => (None, cut.map(Stop::Cut)),
            Some((error, discarded)) => (Some(error), Some(Stop::Failed(discarded))),
        };
        Self::Ended(
            Outputs {
                first,
                rest,
                discarded,
            },
            stop,
        )
    }

    pub(crate) fn map<O2, E2>(
        self,
        ok: impl Fn(O) -> O2,
        err: impl Fn(E) -> E2,
    ) -> RunOutcome<O2, E2> {
        let calls = |calls: Vec<Result<O, E>>| {
            calls
                .into_iter()
                .map(|result| result.map(&ok).map_err(&err))
                .collect()
        };
        match self {
            Self::Ended(
                Outputs {
                    first,
                    rest,
                    discarded,
                },
                stop,
            ) => RunOutcome::Ended(
                Outputs {
                    first: ok(first),
                    rest: rest.into_iter().map(ok).collect(),
                    discarded: discarded.map(err),
                },
                stop,
            ),
            Self::Split(cause, results) => RunOutcome::Split(cause, calls(results)),
            Self::Rerun(results) => RunOutcome::Rerun(calls(results)),
            Self::Abandoned(results) => RunOutcome::Abandoned(calls(results)),
        }
    }
}

impl Stop {
    /// The `end` attribute of the run length metric: the name of the cut in
    /// snake case, or `discarded`.
    pub(crate) fn label(&self) -> &'static str {
        match self {
            Self::Cut(cut) => cut.into(),
            Self::Failed(_) => "discarded",
        }
    }
}

/// Whether a call's result stops the run: a terminal error abandons it.
pub(crate) fn abandons<O, E: ClassifyError>(result: &Result<O, E>) -> bool {
    result
        .as_ref()
        .is_err_and(|error| error.classify_error() == ErrorCategory::Terminal)
}
