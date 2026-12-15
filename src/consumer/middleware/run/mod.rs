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
use std::iter::once;

use strum::IntoStaticStr;
use tokio::sync::watch;
use uuid::Uuid;

use super::deduplication::{DedupIdentity, dedup_uuid_for_record};
use super::{Many, SettlementHandler};
use crate::batch::CallDiscarded;
use crate::consumer::Keyed;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerRecord, UncommittedRecord};
use crate::consumer::partition::{Rest, Run, RunBuf, ShutdownPhase};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::state::marker::LaterIds;
use crate::{EventIdentity, Key};

/// The records of one [`Run`] and their dedup ids, in offset order.
///
/// Only a run makes it, so it holds the run's rules: it is never empty, and
/// every record has the head's key. The ids match the records one to one.
/// The stack takes it by value, so the fold can pair each record with the
/// output of its own call.
///
/// The fold calls at most the first `calls` records, and always the head. A
/// record whose call failed in an earlier attempt of the run ends that
/// prefix, because it processes alone.
pub(crate) struct RunRecords<P> {
    run: Run<UncommittedRecord<P>>,
    calls: usize,
    ids: RunIds,
    shutdown: watch::Receiver<ShutdownPhase>,
}

/// The dedup ids of a run: the head's id, and the ids of records 2 to N.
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
    /// Calls 1 to m returned outputs that settle their events, and they
    /// ended their attempt. Each source holds the output of its own call. A
    /// stop leaves the records after the calls for a new attempt. After a
    /// discarded call, the sources also hold its result.
    Ended(Many<Source<P>, O, E>, Option<(Stop, Rest<Source<P>>)>),
    /// No call is at fault, or call 1 is. Every record of the run processes
    /// again, alone.
    Split(SplitCause, RunBuf<Source<P>>, Vec<Result<O, E>>),
    /// Call k did not settle its event, for k of 2 or more, and the leaf did
    /// not discard it. Nothing settles. Records 1 to k − 1 run again as a
    /// shorter run, and record k then processes alone.
    Rerun(Run<Source<P>>, Vec<Result<O, E>>),
    /// A terminal error or shutdown stopped the run. Every source aborts.
    Abandoned(RunBuf<Source<P>>, Vec<Result<O, E>>),
}

/// Why the calls of a run that ended stopped before its last record.
pub(crate) enum Stop {
    /// The fold cut the run before the next call.
    Cut(Cut),
    /// The next call failed, and the leaf discarded it. Its record
    /// processes alone.
    Failed(CallDiscarded),
}

/// The source of a record of a run: the record and its offset guard.
pub(crate) type Source<P> = UncommittedRecord<P>;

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
/// A cause only labels the split: every split settles its sources and the
/// results of its calls the same way. So the causes before a call and the
/// causes after a call share one enum. A cause before a call holds no call.
/// A failed call k, for k of 2 or more, does not split: the fold discards
/// it, or the run runs again shorter. See [`RunOutcome`]. The stack splits
/// through [`RunOutcome::split`], and the partition splits a repeated run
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

/// A layer at or above the dedup filter on the run path.
///
/// Each layer states its own rule. There is no default, so a new layer cannot
/// skip a gate by omission.
pub(crate) trait RunHandler: SettlementHandler {
    /// Processes `run` as one attempt, or refuses it with a split.
    fn on_run<C>(
        &self,
        context: C,
        run: RunRecords<Self::Payload>,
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
    /// One call of a run. The leaf calls the handler method of the record's
    /// kind.
    fn call<C>(
        &self,
        context: C,
        record: ConsumerRecord<Self::Payload>,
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

impl<P: EventIdentity> RunRecords<P> {
    /// The records of `run`, with the ids that `identity` derives. The fold
    /// calls at most the first `calls` records, and always the head.
    pub(crate) fn new(
        run: Run<UncommittedRecord<P>>,
        calls: usize,
        identity: DedupIdentity<'_>,
        shutdown: watch::Receiver<ShutdownPhase>,
    ) -> Self {
        let records = run.records();
        let id = |source: &Source<P>| dedup_uuid_for_record(identity, source.record());
        let ids = RunIds {
            head: id(&records[0]),
            list: LaterIds::new(records[1..].iter().map(id)),
        };
        let calls = calls.clamp(1, records.len());
        Self {
            run,
            calls,
            ids,
            shutdown,
        }
    }
}

impl<P> RunRecords<P> {
    /// The key of the run.
    pub(crate) fn key(&self) -> &Key {
        self.head().key()
    }

    /// The first record.
    pub(crate) fn head(&self) -> &Source<P> {
        &self.records()[0]
    }

    /// The records, in offset order.
    pub(crate) fn records(&self) -> &[Source<P>] {
        self.run.records()
    }

    /// The most calls of the run.
    pub(crate) fn calls(&self) -> usize {
        self.calls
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
        self.run.into_records()
    }

    /// The run that ended after its calls. Pairs the head with `first`, and
    /// each output of `rest` with the next record. Each output is the output
    /// of its own record's call. A `cut` leaves the records after the calls
    /// for a new attempt. `cut` is `Some` exactly when the calls stopped
    /// before the last record.
    pub(crate) fn ended<O, E>(
        self,
        first: O,
        rest: Vec<O>,
        cut: Option<Cut>,
    ) -> RunOutcome<P, O, E> {
        self.settles(first, rest, cut.map(Stop::Cut), None)
    }

    /// The run whose calls after the head returned `rest`, and whose next
    /// call failed with `failed`. The leaf discarded that call, so the calls
    /// before it ended, as [`Self::ended`] says. The record of the failed
    /// call starts the rest.
    pub(crate) fn discarded<O, E>(
        self,
        first: O,
        rest: Vec<O>,
        failed: Result<O, E>,
        discarded: CallDiscarded,
    ) -> RunOutcome<P, O, E> {
        self.settles(first, rest, Some(Stop::Failed(discarded)), Some(failed))
    }

    /// The run whose last call of `results` did not settle its event, and
    /// whose leaf did not discard that call. The records before that call run
    /// again as a shorter run, and its record then processes alone.
    pub(crate) fn rerun<O, E>(self, results: Vec<Result<O, E>>) -> RunOutcome<P, O, E> {
        RunOutcome::Rerun(self.run, results)
    }

    /// The outcome of the calls that settle, per [`Self::ended`].
    fn settles<O, E>(
        self,
        first: O,
        rest: Vec<O>,
        stop: Option<Stop>,
        discarded: Option<Result<O, E>>,
    ) -> RunOutcome<P, O, E> {
        let (mut sources, after) = self.run.cut(rest.len() + 1);
        // A run is never empty, so the cut keeps its head.
        let first = (sources.remove(0), first);
        let rest = sources.into_iter().zip(rest).collect();
        let many = Many {
            first,
            rest,
            discarded,
        };
        RunOutcome::Ended(many, stop.zip(after))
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

impl<P, O, E> RunOutcome<P, O, E> {
    /// A run that splits before any call ran.
    pub(crate) fn split(cause: SplitCause, run: RunRecords<P>) -> Self {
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
            Self::Ended(many, stop) => {
                let Many {
                    first,
                    rest,
                    discarded,
                } = many;
                let many = Many {
                    first: pair(first),
                    rest: rest.into_iter().map(&pair).collect(),
                    discarded: discarded.map(|result| result.map(&ok).map_err(&err)),
                };
                RunOutcome::Ended(many, stop)
            }
            Self::Split(cause, sources, results) => {
                RunOutcome::Split(cause, sources, calls(results))
            }
            Self::Rerun(run, results) => RunOutcome::Rerun(run, calls(results)),
            Self::Abandoned(sources, results) => RunOutcome::Abandoned(sources, calls(results)),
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
