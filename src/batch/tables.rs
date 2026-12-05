//! The definitions of one subscription as a typed list, and the steps of the
//! phases over the objects of one attempt.

use super::error::{BatchFailure, Cause, Method, PhaseFailure};
use super::table::{Row, Subscription, Table};
use super::{Batch, Signal};
use crate::error::{ClassifyError, ErrorCategory};
use crate::otel::mark_failed;
use crate::state::session::StageVote;
use futures::FutureExt;
use futures::future::{OptionFuture, join, join3};
use opentelemetry::KeyValue;
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use std::any::type_name;
use std::convert::Infallible;
use std::error::Error;
use std::fmt::Display;
use std::future::ready;
use std::mem::replace;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::time::Instant;
use tokio::sync::OwnedMutexGuard;
use tracing::{Instrument, info_span, warn};

/// The duration of each batch method call, by method, scope, and category.
static DURATION: LazyLock<Histogram<f64>> = LazyLock::new(|| {
    meter("prosody")
        .f64_histogram("prosody.batch.duration")
        .with_description("Duration of batch object method calls")
        .with_unit("s")
        .build()
});

/// The tables of one subscription's definitions, as a list: `()`, or a table
/// and the rest of the list. Each step visits only the definitions that the
/// attempt used, and joins the steps of all objects, so they run
/// concurrently. The list is static, so the joins allocate nothing.
pub trait Tables: Clone + Send + Sync + 'static {
    /// The locked objects of one attempt: one entry for each definition.
    type Held: Default + Send;

    /// The flushed objects of one successful attempt.
    type Objects: Default + Send;

    /// The error of any batch in the list.
    type Error: Error + ClassifyError + Send + Sync + 'static;

    /// The subscription of the list. An empty list has none.
    fn subscription(&self) -> Option<&Arc<Subscription>>;

    /// Locks each used slot in `row`. Also returns the batch of a slot that a
    /// live guard locks. The object of a lent slot ends by a drop with its
    /// guard, without `abort`.
    fn lock(&self, row: &Row, used: u8) -> (Self::Held, Option<&'static str>);

    /// Empties each used slot in `row`.
    fn clear(&self, row: &Row, used: u8);

    /// Phase 1: prepares each object that has a prepare, and flushes each
    /// other object. Returns the votes of phase 1.
    fn phase_one<'a>(
        held: &'a mut Self::Held,
        signal: Signal<'a>,
    ) -> impl Future<Output = Tally> + Send + 'a;

    /// Phase 2: flushes each prepared object.
    fn phase_two<'a>(
        held: &'a mut Self::Held,
        ready: &'a Ready,
        signal: Signal<'a>,
    ) -> impl Future<Output = ()> + Send + 'a;

    /// Takes the most severe failure.
    fn worst(held: &mut Self::Held) -> Option<BatchFailure<Self::Error>>;

    /// Takes the objects of an attempt whose phases all succeeded.
    fn objects(held: Self::Held) -> Self::Objects;

    /// Ends a failed attempt: aborts each object whose flush at the end of the
    /// attempt did not return `Ok`, and drops each flushed object.
    fn abort(held: Self::Held) -> impl Future<Output = ()> + Send;

    /// Calls `post_flush` of each object, after the source committed.
    fn post_flush(objects: Self::Objects) -> impl Future<Output = ()> + Send;
}

/// The locked slot of one used definition, and the state of its object in
/// the current run of the phases.
pub struct Entry<B: Batch> {
    slot: OwnedMutexGuard<Option<B>>,
    step: Step<B::Error>,
}

/// The state of one object in one run of the phases.
enum Step<E> {
    Fresh,
    Prepared,
    Flushed,
    Failed(BatchFailure<E>),
    /// Failed, and its error moved into the attempt's error.
    Reported,
}

/// The votes of phase 1 over a set of objects.
#[derive(Clone, Copy, Default)]
pub struct Tally {
    prepared: bool,
    failed: bool,
}

/// Proof that every phase-1 step of a run succeeded. Phase 2 takes it, and
/// only [`phases`] makes it, from the votes of the same run. So a prepared
/// object flushes only after every other step of phase 1 succeeded.
pub struct Ready(());

impl Tally {
    fn with(self, other: Self) -> Self {
        Self {
            prepared: self.prepared || other.prepared,
            failed: self.failed || other.failed,
        }
    }
}

impl<E> Step<E> {
    /// The category of a failed step.
    fn category(&self) -> Option<ErrorCategory> {
        match self {
            Self::Failed(failure) => Some(failure.category),
            _ => None,
        }
    }
}

impl<B: Batch> Entry<B> {
    /// A locked slot that holds an object.
    pub(crate) fn new(slot: OwnedMutexGuard<Option<B>>) -> Self {
        Self {
            slot,
            step: Step::Fresh,
        }
    }

    async fn phase_one(&mut self, signal: Signal<'_>) -> Tally {
        if let Some(batch) = self.slot.as_mut() {
            self.step = if let Some(prepare) = batch.pre_flush(signal) {
                run(type_name::<B>(), Method::PreFlush, signal, prepare).await
            } else {
                run(type_name::<B>(), Method::Flush, signal, batch.flush(signal)).await
            };
        }
        self.tally()
    }

    async fn phase_two(&mut self, signal: Signal<'_>) {
        if let (Step::Prepared, Some(batch)) = (&self.step, self.slot.as_mut()) {
            self.step = run(type_name::<B>(), Method::Flush, signal, batch.flush(signal)).await;
        }
    }

    fn tally(&self) -> Tally {
        Tally {
            prepared: matches!(
                self.step,
                Step::Prepared
                    | Step::Failed(BatchFailure {
                        method: Method::PreFlush,
                        ..
                    })
            ),
            failed: !matches!(self.step, Step::Prepared | Step::Flushed),
        }
    }

    fn take_failure(&mut self) -> Option<BatchFailure<B::Error>> {
        match replace(&mut self.step, Step::Reported) {
            Step::Failed(failure) => Some(failure),
            step => {
                self.step = step;
                None
            }
        }
    }

    fn object(mut self) -> Option<B> {
        self.slot.take()
    }

    /// Aborts the object, unless its flush at the end of the attempt returned
    /// `Ok`. A flushed object ends by a drop.
    async fn abort(mut self) {
        let flushed = matches!(self.step, Step::Flushed);
        if let Some(batch) = self.slot.take()
            && !flushed
        {
            release::<B, _>("abort", batch.abort()).await;
        }
    }
}

impl Tables for () {
    type Error = Infallible;
    type Held = ();
    type Objects = ();

    fn subscription(&self) -> Option<&Arc<Subscription>> {
        None
    }

    fn lock(&self, _row: &Row, _used: u8) -> ((), Option<&'static str>) {
        ((), None)
    }

    fn clear(&self, _row: &Row, _used: u8) {}

    fn phase_one<'a>(
        (): &'a mut (),
        _signal: Signal<'a>,
    ) -> impl Future<Output = Tally> + Send + 'a {
        ready(Tally::default())
    }

    async fn phase_two<'a>((): &'a mut (), _ready: &'a Ready, _signal: Signal<'a>) {}

    fn worst((): &mut ()) -> Option<BatchFailure<Infallible>> {
        None
    }

    fn objects((): ()) {}

    async fn abort((): ()) {}

    async fn post_flush((): ()) {}
}

impl<F, B, T> Tables for (Arc<Table<F, B>>, T)
where
    F: Send + Sync + 'static,
    B: Batch,
    T: Tables,
{
    type Error = Cause<B::Error, T::Error>;
    type Held = (Option<Entry<B>>, T::Held);
    type Objects = (Option<B>, T::Objects);

    fn subscription(&self) -> Option<&Arc<Subscription>> {
        Some(self.0.subscription())
    }

    fn lock(&self, row: &Row, used: u8) -> (Self::Held, Option<&'static str>) {
        let (tail, lent) = self.1.lock(row, used);
        if used & (1 << self.0.bit()) == 0 {
            return ((None, tail), lent);
        }
        match self.0.entry(row) {
            Ok(entry) => ((entry, tail), lent),
            Err(batch) => ((None, tail), Some(batch)),
        }
    }

    fn clear(&self, row: &Row, used: u8) {
        if used & (1 << self.0.bit()) != 0 {
            self.0.clear(row);
        }
        self.1.clear(row, used);
    }

    async fn phase_one<'a>((head, tail): &'a mut Self::Held, signal: Signal<'a>) -> Tally {
        let head = OptionFuture::from(head.as_mut().map(|entry| entry.phase_one(signal)));
        let (head, tail) = join(head, T::phase_one(tail, signal)).await;
        head.unwrap_or_default().with(tail)
    }

    async fn phase_two<'a>((head, tail): &'a mut Self::Held, ready: &'a Ready, signal: Signal<'a>) {
        let head = OptionFuture::from(head.as_mut().map(|entry| entry.phase_two(signal)));
        join(head, T::phase_two(tail, ready, signal)).await;
    }

    fn worst((head, tail): &mut Self::Held) -> Option<BatchFailure<Self::Error>> {
        let tail = T::worst(tail).map(|failure| failure.map(Cause::Tail));
        let head_wins = head
            .as_ref()
            .and_then(|entry| entry.step.category())
            .is_some_and(|category| {
                tail.as_ref()
                    .is_none_or(|tail| category.severity() >= tail.category.severity())
            });
        if head_wins {
            head.as_mut()
                .and_then(Entry::take_failure)
                .map(|failure| failure.map(Cause::Head))
        } else {
            tail
        }
    }

    fn objects((head, tail): Self::Held) -> Self::Objects {
        (head.and_then(Entry::object), T::objects(tail))
    }

    async fn abort((head, tail): Self::Held) {
        join(OptionFuture::from(head.map(Entry::abort)), T::abort(tail)).await;
    }

    async fn post_flush((head, tail): Self::Objects) {
        let head = head.map(|batch| release::<B, _>("post_flush", batch.post_flush()));
        join(OptionFuture::from(head), T::post_flush(tail)).await;
    }
}

/// Runs phase 1 on `held` concurrently with the stage that `stage` starts
/// and the flush of the held work, then phase 2 when every step of phase 1
/// succeeded and keyed state voted `Ready`. Returns the most severe failure.
/// A rejected stage is a failure only when an object of the run prepares. The
/// stage starts inside, and the caller pins the flush of the held work, so
/// each future takes space in the attempt's future only once.
pub(super) async fn phases<T, S, F, X>(
    held: &mut T::Held,
    signal: Signal<'_>,
    stage: S,
    effects: Pin<&mut X>,
) -> Option<PhaseFailure<T::Error>>
where
    T: Tables,
    S: FnOnce() -> F,
    F: Future<Output = StageVote>,
    X: Future<Output = Option<PhaseFailure<T::Error>>>,
{
    let (vote, tally, effect) = join3(stage(), T::phase_one(held, signal), effects).await;
    if vote == StageVote::Ready && !tally.failed && effect.is_none() {
        T::phase_two(held, &Ready(()), signal).await;
    }
    let stage = match vote {
        StageVote::Ready => None,
        StageVote::Rejected => tally.prepared.then_some(PhaseFailure::StageRejected),
        StageVote::Abandoned => Some(PhaseFailure::StageAbandoned),
    };

    // The stage comes last, so it wins a tie of severity.
    [T::worst(held).map(PhaseFailure::Batch), effect, stage]
        .into_iter()
        .flatten()
        .max_by_key(|failure| failure.classify_error().severity())
}

/// Flushes one of Prosody's own batches as [`run`] flushes a user object.
pub(super) fn effect<S, E, F>(
    batch: &'static str,
    signal: Signal<'_>,
    step: S,
) -> impl Future<Output = Option<PhaseFailure<F>>>
where
    S: Future<Output = Result<(), E>>,
    E: ClassifyError + Display,
{
    run(batch, Method::Flush, signal, step).map(move |step| match step {
        Step::Failed(failure) => Some(PhaseFailure::Effect {
            batch,
            category: failure.category,
        }),
        _ => None,
    })
}

/// Runs one phase step of `batch`, records its duration, and gives the
/// object's next state. See [`Signal`] for the category of a late error.
///
/// A combinator chain, not an `async fn`: an `async fn` keeps its argument
/// beside the future that it moves the argument into, so it stores the step
/// twice.
fn run<S, E>(
    batch: &'static str,
    method: Method,
    signal: Signal<'_>,
    step: S,
) -> impl Future<Output = Step<E>>
where
    S: Future<Output = Result<(), E>>,
    E: ClassifyError + Display,
{
    // The span name depends on the method, so one span wraps the step.
    let span = match method {
        Method::PreFlush => info_span!("batch.pre_flush", batch),
        Method::Flush => info_span!("batch.flush", batch),
    };
    let started = Instant::now();
    step.instrument(span.clone()).map(move |result| {
        let step = match result {
            Ok(()) if method == Method::PreFlush => Step::Prepared,
            Ok(()) => Step::Flushed,
            Err(cause) => {
                mark_failed(&span, &cause);
                Step::Failed(BatchFailure {
                    batch,
                    method,
                    category: if signal.should_cancel() {
                        ErrorCategory::Transient
                    } else {
                        cause.classify_error()
                    },
                    cause,
                })
            }
        };
        record(method.name(), started, step.category());
        step
    })
}

/// Ends one object of batch `B` with `abort` or `post_flush`. A failure logs
/// at warn and changes nothing else.
async fn release<B, S>(method: &'static str, step: S)
where
    B: Batch,
    S: Future<Output = Result<(), B::Error>>,
{
    let started = Instant::now();
    let result = step.await;
    record(
        method,
        started,
        result.as_ref().err().map(ClassifyError::classify_error),
    );
    if let Err(error) = result {
        warn!(
            batch = type_name::<B>(),
            method,
            %error,
            "A batch object failed in its last call. Prosody continues, because this call cannot \
             change the outcome of the event. Find why the target of the batch failed."
        );
    }
}

fn record(method: &'static str, started: Instant, category: Option<ErrorCategory>) {
    DURATION.record(
        started.elapsed().as_secs_f64(),
        &[
            KeyValue::new("method", method),
            KeyValue::new("scope", "attempt"),
            KeyValue::new("category", category.map_or("ok", ErrorCategory::label)),
        ],
    );
}
