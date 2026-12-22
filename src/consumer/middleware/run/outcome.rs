//! How the calls of one run ended in the stack, and why a run stops early.

use strum::IntoStaticStr;

use crate::batch::CallDiscarded;
use crate::error::{ClassifyError, ErrorCategory};

/// How the calls of one run ended in the stack.
///
/// Each variant returns the source of the run and the results of the calls
/// that ran, in offset order. The settlement boundary calls exactly one apply
/// hook for each result. The dispatch that made the source turns the source
/// and the results into the records that settle.
///
/// The outputs stay in a `Vec` that is sized once. An output holds the
/// flushed objects of the run, and a measured output was 112 bytes. An
/// inline array would copy each output at each layer that maps it.
pub(crate) enum RunOutcome<R, O, E> {
    /// Calls 1 to m ended their attempt. Each output settles the event of its
    /// own call. A stop leaves the records after the calls for a new attempt.
    Ended {
        run: R,
        outputs: Outputs<O>,
        stop: Option<Stop<E>>,
    },
    /// No call is at fault, or call 1 is. Nothing settles, and every record
    /// of the run processes again, alone.
    Split {
        run: R,
        cause: SplitCause,
        results: Vec<Result<O, E>>,
    },
    /// Call k did not settle its event, for k of 2 or more, and the leaf did
    /// not discard it. Nothing settles. Records 1 to k − 1 run again as a
    /// shorter run, and record k then processes alone.
    Rerun { run: R, results: Vec<Result<O, E>> },
    /// A terminal error or shutdown stopped the run. Every record aborts.
    Abandoned { run: R, results: Vec<Result<O, E>> },
}

/// The output of each call of a run that ended, in offset order. It is never
/// empty, because `first` is required. Only the middleware makes it.
#[derive(Debug)]
pub(crate) struct Outputs<O> {
    /// The output of the end, which carries the flushed objects of the run.
    pub(in crate::consumer::middleware) first: O,
    /// The outputs of calls 2 to m.
    pub(in crate::consumer::middleware) rest: Vec<O>,
}

/// Why the fold stopped the calls of a run that ended. A cut can come after
/// the last record of the source, and then no record remains.
pub(crate) enum Stop<E> {
    /// The fold cut the run before the next call.
    Cut(Cut),
    /// The next call failed with the error, and the leaf discarded it. Its
    /// record processes alone. The error gets `after_abort`.
    Failed(E, CallDiscarded),
}

/// Why a run stopped before its last record. The calls that ran settle.
/// The variant name in snake case is the `end` attribute of the run length
/// metric.
#[derive(Clone, Copy, Debug, PartialEq, Eq, IntoStaticStr)]
#[cfg_attr(test, derive(strum::VariantArray))]
#[strum(serialize_all = "snake_case")]
pub(crate) enum Cut {
    /// The next call could exceed half of the handler timeout.
    Timeout,
    /// A used batch object reached its limit.
    Limit,
    /// The partition drains, so the rest of the run waits for a new owner.
    Draining,
    /// The dedup store holds the id of the next record, or its read failed.
    /// The record then meets the dedup filter alone. The name differs from
    /// [`SplitCause::Dedup`], so the two ends have distinct labels.
    DedupCheck,
    /// The next record has the dedup id of an earlier record of the run.
    Repeated,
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
#[cfg_attr(test, derive(strum::VariantArray))]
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

impl<R, O, E> RunOutcome<R, O, E> {
    /// A run that splits before any call ran.
    pub(crate) fn split(cause: SplitCause, run: R) -> Self {
        Self::Split {
            run,
            cause,
            results: Vec::new(),
        }
    }

    /// The source of the run.
    pub(crate) fn run(&self) -> &R {
        match self {
            Self::Ended { run, .. }
            | Self::Split { run, .. }
            | Self::Rerun { run, .. }
            | Self::Abandoned { run, .. } => run,
        }
    }

    /// Maps each call's result into an outer layer's shape.
    pub(crate) fn map<O2, E2>(
        self,
        ok: impl Fn(O) -> O2,
        err: impl Fn(E) -> E2,
    ) -> RunOutcome<R, O2, E2> {
        let results = |results: Vec<Result<O, E>>| {
            results
                .into_iter()
                .map(|result| result.map(&ok).map_err(&err))
                .collect()
        };
        match self {
            Self::Ended { run, outputs, stop } => RunOutcome::Ended {
                run,
                outputs: Outputs {
                    first: ok(outputs.first),
                    rest: outputs.rest.into_iter().map(&ok).collect(),
                },
                stop: stop.map(|stop| match stop {
                    Stop::Cut(cut) => Stop::Cut(cut),
                    Stop::Failed(error, discarded) => Stop::Failed(err(error), discarded),
                }),
            },
            Self::Split {
                run,
                cause,
                results: calls,
            } => RunOutcome::Split {
                run,
                cause,
                results: results(calls),
            },
            Self::Rerun {
                run,
                results: calls,
            } => RunOutcome::Rerun {
                run,
                results: results(calls),
            },
            Self::Abandoned {
                run,
                results: calls,
            } => RunOutcome::Abandoned {
                run,
                results: results(calls),
            },
        }
    }
}

/// Whether a call's result stops the run: a terminal error abandons it.
pub(crate) fn abandons<O, E: ClassifyError>(result: &Result<O, E>) -> bool {
    result
        .as_ref()
        .is_err_and(|error| error.classify_error() == ErrorCategory::Terminal)
}
