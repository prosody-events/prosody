//! One timed call of a batch method: its span, its duration metric, and the
//! category of its failure. The module also records the duration of the
//! phases of each attempt.

use super::error::{BatchFailure, Method, PhaseFailure};
use super::{Batch, Signal};
use crate::error::{ClassifyError, ErrorCategory};
use crate::otel::mark_failed;
use futures::FutureExt;
use opentelemetry::KeyValue;
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use std::any::type_name;
use std::fmt::Display;
use std::sync::LazyLock;
use std::time::Instant;
use tracing::{Instrument, Span, info_span, warn};

/// The duration of each batch method call, by method, scope, and category.
static DURATION: LazyLock<Histogram<f64>> = LazyLock::new(|| {
    meter("prosody")
        .f64_histogram("prosody.batch.duration")
        .with_description("Duration of batch object method calls")
        .with_unit("s")
        .build()
});

/// The duration of the phases at the end of each attempt, by outcome.
static PHASES: LazyLock<Histogram<f64>> = LazyLock::new(|| {
    meter("prosody")
        .f64_histogram("prosody.batch.phases.duration")
        .with_description("Duration of the phases at the end of an attempt")
        .with_unit("s")
        .build()
});

/// Whose object a call works on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Scope {
    /// The object of one attempt.
    Own,
    /// The group object of a merger.
    Group,
    /// The object of one attempt, after a failed group returned it.
    Fallback,
}

impl Scope {
    /// The scope's name, which logs and metric attributes carry.
    const fn label(self) -> &'static str {
        match self {
            Self::Own => "own",
            Self::Group => "group",
            Self::Fallback => "fallback",
        }
    }
}

/// Flushes one of Prosody's own batches as [`call`] flushes a user object.
pub(super) fn flush_held<S, E, F>(
    batch: &'static str,
    signal: Signal<'_>,
    step: S,
) -> impl Future<Output = Option<PhaseFailure<F>>>
where
    S: Future<Output = Result<(), E>>,
    E: ClassifyError + Display,
{
    call(batch, Method::Flush, Scope::Own, signal, step).map(move |result| {
        result.err().map(|failure| PhaseFailure::HeldWork {
            batch,
            category: failure.category,
        })
    })
}

/// Runs one phase step of an attempt's object in a child of the current span.
pub(super) fn call<S, E>(
    batch: &'static str,
    method: Method,
    scope: Scope,
    signal: Signal<'_>,
    step: S,
) -> impl Future<Output = Result<(), BatchFailure<E>>>
where
    S: Future<Output = Result<(), E>>,
    E: ClassifyError + Display,
{
    timed(span(batch, method), batch, method, scope, signal, step)
}

/// Runs one phase step of `batch` in `span`, and records its duration. See
/// [`Signal`] for the category of a late error.
///
/// A combinator chain, not an `async fn`: an `async fn` keeps its argument
/// beside the future that it moves the argument into, so it stores the step
/// twice.
pub(super) fn timed<S, E>(
    span: Span,
    batch: &'static str,
    method: Method,
    scope: Scope,
    signal: Signal<'_>,
    step: S,
) -> impl Future<Output = Result<(), BatchFailure<E>>>
where
    S: Future<Output = Result<(), E>>,
    E: ClassifyError + Display,
{
    let started = Instant::now();
    step.instrument(span.clone()).map(move |result| {
        let result = result.map_err(|cause| {
            mark_failed(&span, &cause);
            BatchFailure {
                batch,
                method,
                category: if signal.should_cancel() {
                    ErrorCategory::Transient
                } else {
                    cause.classify_error()
                },
                cause,
            }
        });
        let category = result.as_ref().err().map(|failure| failure.category);
        record(method.name(), scope, started, category);
        result
    })
}

/// Ends one object of batch `B` with `abort` or `post_flush`. A failure logs
/// at warn and changes nothing else.
pub(super) async fn end_object<B, S>(method: &'static str, scope: Scope, step: S)
where
    B: Batch,
    S: Future<Output = Result<(), B::Error>>,
{
    let started = Instant::now();
    let result = step.await;
    record(
        method,
        scope,
        started,
        result.as_ref().err().map(ClassifyError::classify_error),
    );
    if let Err(error) = result {
        warn!(
            batch = type_name::<B>(),
            method,
            scope = scope.label(),
            %error,
            "A batch object failed in its last call. Prosody continues, because this call cannot \
             change the outcome of the event. Find why the target of the batch failed."
        );
    }
}

/// Records the duration of an attempt's phases, which started at `started`.
/// `category` is the category of their failure, if any.
pub(super) fn phases_ended(started: Instant, category: Option<ErrorCategory>) {
    PHASES.record(
        started.elapsed().as_secs_f64(),
        &[KeyValue::new(
            "outcome",
            category.map_or("ok", ErrorCategory::label),
        )],
    );
}

/// The span of one call of an attempt's object: a child of the current span.
fn span(batch: &'static str, method: Method) -> Span {
    match method {
        Method::PreFlush => info_span!("batch.pre_flush", batch),
        Method::Flush => info_span!("batch.flush", batch),
    }
}

fn record(method: &'static str, scope: Scope, started: Instant, category: Option<ErrorCategory>) {
    DURATION.record(
        started.elapsed().as_secs_f64(),
        &[
            KeyValue::new("method", method),
            KeyValue::new("scope", scope.label()),
            KeyValue::new("category", category.map_or("ok", ErrorCategory::label)),
        ],
    );
}
