//! The definitions of one subscription as a typed list, and the phases over
//! the objects of one attempt.

use super::entry::{Entry, Tally};
use super::error::{BatchFailure, Cause, PhaseFailure};
use super::gate::Sharing;
use super::method::{Scope, end_object};
use super::table::{BatchRegistration, Row, Table};
use super::{Batch, Signal};
use crate::error::ClassifyError;
use crate::state::session::StageStatus;
use futures::future::{OptionFuture, join, join3};
use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

/// The tables of one subscription's definitions, as a list: `()`, or a
/// [`Head`] and the rest of the list. Each step visits only the definitions
/// that the attempt used. It joins the steps of all objects, so they run
/// concurrently. The list is static, so the joins allocate nothing.
pub trait Tables: Clone + Send + Sync + 'static {
    /// The locked objects of one attempt: one entry for each definition.
    type Entries: Default + Send;

    /// The flushed objects of one successful attempt.
    type Objects: Default + Send;

    /// The error of any batch in the list.
    type Error: Error + ClassifyError + Send + Sync + 'static;

    /// The subscription of the list. A list with no table has none.
    fn subscription(&self) -> Option<&Arc<BatchRegistration>>;

    /// Locks each used slot in `row`. The object of a slot that a live guard
    /// locks ends when its guard drops, without `abort`.
    fn lock(&self, row: &Row, used: u8) -> Locked<Self>;

    /// Empties each used slot in `row`.
    fn clear(&self, row: &Row, used: u8);

    /// Phase 1: prepares each object that has a prepare, and flushes each
    /// other object. An object of a merger joins the merger when `share` lets
    /// it. Returns the result of phase 1.
    fn phase_one<'a>(
        held: &'a mut Self::Entries,
        share: Sharing,
        signal: Signal<'a>,
    ) -> impl Future<Output = Tally> + Send + 'a;

    /// Reports `ready` to the merger of each object that a group prepared, and
    /// waits for each approval. Returns the result of all objects after the
    /// approvals.
    fn decide<'a>(
        held: &'a mut Self::Entries,
        joined: &'a PhaseOneOk,
        signal: Signal<'a>,
    ) -> impl Future<Output = Tally> + Send + 'a;

    /// Phase 2: flushes each prepared object.
    fn phase_two<'a>(
        held: &'a mut Self::Entries,
        ready: &'a AllDecided,
        signal: Signal<'a>,
    ) -> impl Future<Output = ()> + Send + 'a;

    /// Takes the most severe failure.
    fn worst(held: &mut Self::Entries) -> Option<BatchFailure<Self::Error>>;

    /// Whether an object of `held` has reached its limit after `calls` calls
    /// of a run.
    fn at_limit(held: &Self::Entries, calls: usize) -> bool;

    /// The longest merger wait of the objects of `held`, or zero when none has
    /// a merger.
    fn group_wait(held: &Self::Entries) -> Duration;

    /// Takes the objects of an attempt whose phases all succeeded.
    fn objects(held: Self::Entries) -> Self::Objects;

    /// Ends a failed attempt: aborts each object whose flush at the end of the
    /// attempt did not return `Ok`, and drops each flushed object.
    fn abort(held: Self::Entries) -> impl Future<Output = ()> + Send;

    /// Calls `post_flush` of each object, after the source committed.
    fn post_flush(objects: Self::Objects) -> impl Future<Output = ()> + Send;
}

/// The table at the head of a list. A typed list always has its table. The
/// list of a language client has a table only where the client gave a
/// definition.
pub trait Head: Clone + Send + Sync + 'static {
    /// The kind of the definition.
    type Kind: Send + Sync + 'static;

    /// The batch type.
    type Batch: Batch;

    /// The table, when the list has it.
    fn table(&self) -> Option<&Table<Self::Kind, Self::Batch>>;

    /// The table, when the list has it and the attempt `used` it.
    fn used(&self, used: u8) -> Option<&Table<Self::Kind, Self::Batch>> {
        self.table().filter(|table| used & (1 << table.bit()) != 0)
    }
}

/// The locked objects of one attempt, and the batch of a slot that a live
/// guard locks.
pub(crate) type Locked<T> = (<T as Tables>::Entries, Option<&'static str>);

/// Proof that every phase-1 step of the attempt returned `Ok`. Only `phases`
/// makes it. An object reports `ready` to its merger only with it.
pub struct PhaseOneOk(());

/// Proof that every phase-1 step of the attempt succeeded, and that each
/// merger that prepared the work of the attempt approved its group. Phase 2
/// takes it. Only `phases` makes it, from the results of phase 1 and the
/// approvals of the same attempt.
pub struct AllDecided(());

impl<K: Send + Sync + 'static, B: Batch> Head for Arc<Table<K, B>> {
    type Batch = B;
    type Kind = K;

    fn table(&self) -> Option<&Table<K, B>> {
        Some(self)
    }
}

impl<K: Send + Sync + 'static, B: Batch> Head for Option<Arc<Table<K, B>>> {
    type Batch = B;
    type Kind = K;

    fn table(&self) -> Option<&Table<K, B>> {
        self.as_deref()
    }
}

impl Tables for () {
    type Entries = ();
    type Error = Infallible;
    type Objects = ();

    fn subscription(&self) -> Option<&Arc<BatchRegistration>> {
        None
    }

    fn lock(&self, _row: &Row, _used: u8) -> Locked<Self> {
        ((), None)
    }

    fn clear(&self, _row: &Row, _used: u8) {}

    fn phase_one((): &mut (), _: Sharing, _: Signal<'_>) -> impl Future<Output = Tally> {
        ready(Tally::default())
    }

    fn decide((): &mut (), _: &PhaseOneOk, _: Signal<'_>) -> impl Future<Output = Tally> {
        ready(Tally::default())
    }

    async fn phase_two((): &mut (), _: &AllDecided, _: Signal<'_>) {}

    fn worst((): &mut ()) -> Option<BatchFailure<Infallible>> {
        None
    }

    fn at_limit((): &(), _: usize) -> bool {
        false
    }

    fn group_wait((): &()) -> Duration {
        Duration::ZERO
    }

    fn objects((): ()) {}

    async fn abort((): ()) {}

    async fn post_flush((): ()) {}
}

impl<H: Head, T: Tables> Tables for (H, T) {
    type Entries = (Option<Entry<H::Batch>>, T::Entries);
    type Error = Cause<<H::Batch as Batch>::Error, T::Error>;
    type Objects = (Option<H::Batch>, T::Objects);

    fn subscription(&self) -> Option<&Arc<BatchRegistration>> {
        (self.0.table().map(Table::subscription)).or_else(|| self.1.subscription())
    }

    fn lock(&self, row: &Row, used: u8) -> Locked<Self> {
        let (tail, guard_alive) = self.1.lock(row, used);
        let Some(table) = self.0.used(used) else {
            return ((None, tail), guard_alive);
        };
        match table.entry(row) {
            Ok(entry) => ((entry, tail), guard_alive),
            Err(batch) => ((None, tail), Some(batch)),
        }
    }

    fn clear(&self, row: &Row, used: u8) {
        if let Some(table) = self.0.used(used) {
            table.clear(row);
        }
        self.1.clear(row, used);
    }

    async fn phase_one<'a>(
        (head, tail): &'a mut Self::Entries,
        share: Sharing,
        signal: Signal<'a>,
    ) -> Tally {
        let head = OptionFuture::from(head.as_mut().map(|entry| entry.phase_one(share, signal)));
        let (head, tail) = join(head, T::phase_one(tail, share, signal)).await;
        head.unwrap_or_default().with(tail)
    }

    async fn decide<'a>(
        (head, tail): &'a mut Self::Entries,
        joined: &'a PhaseOneOk,
        signal: Signal<'a>,
    ) -> Tally {
        let head = head.as_mut().map(|entry| entry.decide(joined, signal));
        let tail = T::decide(tail, joined, signal);
        let (head, tail) = join(OptionFuture::from(head), tail).await;
        head.unwrap_or_default().with(tail)
    }

    async fn phase_two<'a>(
        (head, tail): &'a mut Self::Entries,
        ready: &'a AllDecided,
        signal: Signal<'a>,
    ) {
        let head = head.as_mut().map(|entry| entry.phase_two(ready, signal));
        join(OptionFuture::from(head), T::phase_two(tail, ready, signal)).await;
    }

    fn worst((head, tail): &mut Self::Entries) -> Option<BatchFailure<Self::Error>> {
        let tail = T::worst(tail).map(|failure| failure.map(Cause::Tail));
        let head = head.as_mut().and_then(Entry::take_failure);
        // The head comes last, so it wins a tie of severity.
        [tail, head.map(|failure| failure.map(Cause::Head))]
            .into_iter()
            .flatten()
            .max_by_key(|failure| failure.category.severity())
    }

    fn at_limit((head, tail): &Self::Entries, calls: usize) -> bool {
        head.as_ref().is_some_and(|entry| entry.at_limit(calls)) || T::at_limit(tail, calls)
    }

    fn group_wait((head, tail): &Self::Entries) -> Duration {
        let head = head.as_ref().map_or(Duration::ZERO, Entry::group_wait);
        head.max(T::group_wait(tail))
    }

    fn objects((head, tail): Self::Entries) -> Self::Objects {
        (head.and_then(Entry::object), T::objects(tail))
    }

    async fn abort((head, tail): Self::Entries) {
        let head = OptionFuture::from(head.map(Entry::abort));
        join(head, T::abort(tail)).await;
    }

    async fn post_flush((head, tail): Self::Objects) {
        let head = head
            .map(|batch| end_object::<H::Batch, _>("post_flush", Scope::Own, batch.post_flush()));
        join(OptionFuture::from(head), T::post_flush(tail)).await;
    }
}

/// Runs phase 1 on `held` concurrently with the stage that `stage` starts
/// and the flush of the held work. When every step of phase 1 succeeded and
/// the stage returned `Ready`, each object that a merger's group prepared
/// reports `ready`. Phase 2 runs once each such merger approved its group. An
/// object that a merger returned prepares alone again first.
///
/// Returns the most severe failure. A rejected stage is a failure only when
/// an object of the attempt prepares. The stage starts inside this function.
/// The caller pins the flush of the held work. Each future then takes space
/// in the attempt's future once.
pub(super) async fn phases<T, S, F, X>(
    held: &mut T::Entries,
    share: Sharing,
    signal: Signal<'_>,
    stage: S,
    held_flush: Pin<&mut X>,
) -> Option<PhaseFailure<T::Error>>
where
    T: Tables,
    S: FnOnce() -> F,
    F: Future<Output = StageStatus>,
    X: Future<Output = Option<PhaseFailure<T::Error>>>,
{
    let (status, tally, held_failure) =
        join3(stage(), T::phase_one(held, share, signal), held_flush).await;
    // The result of `decide` repeats the phase-1 check. This check comes first
    // so that an attempt with a failed step reports `ready` to no merger.
    if status == StageStatus::Ready
        && !tally.failed
        && held_failure.is_none()
        && !T::decide(held, &PhaseOneOk(()), signal).await.failed
    {
        T::phase_two(held, &AllDecided(()), signal).await;
    }
    let stage = match status {
        StageStatus::Ready => None,
        StageStatus::Rejected => tally.prepared.then_some(PhaseFailure::StageRejected),
        StageStatus::Abandoned => Some(PhaseFailure::StageAbandoned),
    };

    // The stage comes last, so it wins a tie of severity.
    [T::worst(held).map(PhaseFailure::Batch), held_failure, stage]
        .into_iter()
        .flatten()
        .max_by_key(|failure| failure.classify_error().severity())
}
