//! The definitions of one subscription as a typed list, and the steps of the
//! phases over the objects of one attempt.

use super::error::{BatchFailure, Cause, Method};
use super::table::{Subscription, Table};
use super::{Batch, Signal};
use crate::error::{ClassifyError, ErrorCategory};
use futures::future::{OptionFuture, join};
use opentelemetry::KeyValue;
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use std::any::type_name;
use std::convert::Infallible;
use std::error::Error;
use std::fmt::Display;
use std::future::ready;
use std::mem::replace;
use std::sync::{Arc, LazyLock};
use std::time::Instant;
use tokio::sync::OwnedMutexGuard;
use tracing::{instrument, warn};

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
    /// live guard locks.
    fn lock(&self, row: u32, used: u8) -> (Self::Held, Option<&'static str>);

    /// Empties each used slot in `row`.
    fn clear(&self, row: u32, used: u8);

    /// Phase 1: prepares each object that has a prepare, and flushes each
    /// other object.
    fn phase_one<'a>(
        held: &'a mut Self::Held,
        signal: Signal<'a>,
    ) -> impl Future<Output = ()> + Send + 'a;

    /// The votes of phase 1.
    fn tally(held: &Self::Held) -> Tally;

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
    Failed {
        method: Method,
        category: ErrorCategory,
        error: E,
    },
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
/// only [`Ready::join`] makes it, so a prepared object flushes only after
/// every other step of phase 1 succeeded.
pub struct Ready(());

impl Tally {
    /// Whether an object of the run has a prepare.
    pub(crate) fn prepared(self) -> bool {
        self.prepared
    }

    fn with(self, other: Self) -> Self {
        Self {
            prepared: self.prepared || other.prepared,
            failed: self.failed || other.failed,
        }
    }
}

impl Ready {
    /// Joins the votes of phase 1. `staged` is the vote of keyed state.
    pub(crate) fn join(staged: bool, tally: Tally) -> Option<Self> {
        (staged && !tally.failed).then_some(Self(()))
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

    async fn phase_one(&mut self, signal: Signal<'_>) {
        let Some(batch) = self.slot.as_mut() else {
            return;
        };
        self.step = if let Some(prepare) = batch.pre_flush(signal) {
            run::<B, _>(Method::PreFlush, signal, prepare).await
        } else {
            run::<B, _>(Method::Flush, signal, batch.flush(signal)).await
        };
    }

    async fn phase_two(&mut self, signal: Signal<'_>) {
        if let (Step::Prepared, Some(batch)) = (&self.step, self.slot.as_mut()) {
            self.step = run::<B, _>(Method::Flush, signal, batch.flush(signal)).await;
        }
    }

    fn tally(&self) -> Tally {
        Tally {
            prepared: matches!(
                self.step,
                Step::Prepared
                    | Step::Failed {
                        method: Method::PreFlush,
                        ..
                    }
            ),
            failed: !matches!(self.step, Step::Prepared | Step::Flushed),
        }
    }

    fn category(&self) -> Option<ErrorCategory> {
        match self.step {
            Step::Failed { category, .. } => Some(category),
            _ => None,
        }
    }

    fn take_failure(&mut self) -> Option<BatchFailure<B::Error>> {
        match replace(&mut self.step, Step::Reported) {
            Step::Failed {
                method,
                category,
                error,
            } => Some(BatchFailure {
                batch: type_name::<B>(),
                method,
                category,
                cause: error,
            }),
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

    fn lock(&self, _row: u32, _used: u8) -> ((), Option<&'static str>) {
        ((), None)
    }

    fn clear(&self, _row: u32, _used: u8) {}

    fn phase_one<'a>((): &'a mut (), _signal: Signal<'a>) -> impl Future<Output = ()> + Send + 'a {
        ready(())
    }

    fn tally((): &()) -> Tally {
        Tally::default()
    }

    fn phase_two<'a>(
        (): &'a mut (),
        _ready: &'a Ready,
        _signal: Signal<'a>,
    ) -> impl Future<Output = ()> + Send + 'a {
        ready(())
    }

    fn worst((): &mut ()) -> Option<BatchFailure<Infallible>> {
        None
    }

    fn objects((): ()) {}

    fn abort((): ()) -> impl Future<Output = ()> + Send {
        ready(())
    }

    fn post_flush((): ()) -> impl Future<Output = ()> + Send {
        ready(())
    }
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

    fn lock(&self, row: u32, used: u8) -> (Self::Held, Option<&'static str>) {
        let (tail, lent) = self.1.lock(row, used);
        if used & (1 << self.0.bit()) == 0 {
            return ((None, tail), lent);
        }
        match self.0.entry(row) {
            Ok(entry) => ((entry, tail), lent),
            Err(batch) => ((None, tail), Some(batch)),
        }
    }

    fn clear(&self, row: u32, used: u8) {
        if used & (1 << self.0.bit()) != 0 {
            self.0.clear(row);
        }
        self.1.clear(row, used);
    }

    fn phase_one<'a>(
        (head, tail): &'a mut Self::Held,
        signal: Signal<'a>,
    ) -> impl Future<Output = ()> + Send + 'a {
        let head = OptionFuture::from(head.as_mut().map(|entry| entry.phase_one(signal)));
        async move {
            join(head, T::phase_one(tail, signal)).await;
        }
    }

    fn tally((head, tail): &Self::Held) -> Tally {
        head.as_ref()
            .map_or_else(Tally::default, Entry::tally)
            .with(T::tally(tail))
    }

    fn phase_two<'a>(
        (head, tail): &'a mut Self::Held,
        ready: &'a Ready,
        signal: Signal<'a>,
    ) -> impl Future<Output = ()> + Send + 'a {
        let head = OptionFuture::from(head.as_mut().map(|entry| entry.phase_two(signal)));
        async move {
            join(head, T::phase_two(tail, ready, signal)).await;
        }
    }

    fn worst((head, tail): &mut Self::Held) -> Option<BatchFailure<Self::Error>> {
        let tail = T::worst(tail).map(|failure| failure.map(Cause::Tail));
        let head_wins = head
            .as_ref()
            .and_then(Entry::category)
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

    fn post_flush((head, tail): Self::Objects) -> impl Future<Output = ()> + Send {
        let head = head.map(|batch| release::<B, _>("post_flush", batch.post_flush()));
        async move {
            join(OptionFuture::from(head), T::post_flush(tail)).await;
        }
    }
}

/// Runs one phase step of batch `B`, records its duration, and gives the
/// object's next state. An error after `signal` fired classifies
/// `Transient`, because its result is unknown.
async fn run<B, S>(method: Method, signal: Signal<'_>, step: S) -> Step<B::Error>
where
    B: Batch,
    S: Future<Output = Result<(), B::Error>>,
{
    let batch = type_name::<B>();
    let started = Instant::now();
    let result = match method {
        Method::PreFlush => pre_flush(batch, step).await,
        Method::Flush => flush(batch, step).await,
    };
    let category = result.as_ref().err().map(|error| {
        if signal.should_cancel() {
            ErrorCategory::Transient
        } else {
            error.classify_error()
        }
    });
    record(method.name(), started, category);
    match (result, category) {
        (Err(error), Some(category)) => Step::Failed {
            method,
            category,
            error,
        },
        _ if method == Method::PreFlush => Step::Prepared,
        _ => Step::Flushed,
    }
}

#[instrument(name = "batch.pre_flush", skip_all, fields(batch = batch), err(level = "warn"))]
async fn pre_flush<S, E>(batch: &'static str, step: S) -> Result<(), E>
where
    S: Future<Output = Result<(), E>>,
    E: Display,
{
    step.await
}

#[instrument(name = "batch.flush", skip_all, fields(batch = batch), err(level = "warn"))]
async fn flush<S, E>(batch: &'static str, step: S) -> Result<(), E>
where
    S: Future<Output = Result<(), E>>,
    E: Display,
{
    step.await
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
