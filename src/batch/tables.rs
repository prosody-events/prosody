//! The definitions of one subscription as a typed list, and the phases over
//! the objects of one attempt.

use super::entry::{Entry, Tally};
use super::error::{BatchFailure, Cause, PhaseFailure};
use super::gate::{AccessLocks, JoinFacts};
use super::method::{Scope, end_object};
use super::table::{BatchRegistration, Retired, Row, Table, Used};
use super::{Batch, CancelSignal};
use crate::coordinator::Plan;
use crate::error::ClassifyError;
use crate::state::session::StageStatus;
use futures::future::{OptionFuture, join, join3};
use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

/// The keyed-state stage at the end of an attempt, which runs beside phase 1.
pub(super) struct Stage<S> {
    /// Starts the stage.
    pub(super) start: S,
    /// Whether a rejected stage fails the attempt. It does in a run of two
    /// or more calls, and when the attempt sends transactionally.
    pub(super) rejects: bool,
    /// The calls that a transaction of the held sends of this flush
    /// completes: at the end of an attempt and for a whole commit. `None`
    /// for a collection commit, which no transaction can follow.
    pub(super) publish: Option<Plan>,
}

/// The tables of one subscription's definitions, as a list: `()`, or a
/// [`Head`] and the rest of the list. Each step visits only the definitions
/// that the attempt used. It joins the steps of all objects, so they run
/// concurrently. The list is static, so the joins allocate nothing.
pub trait Tables: Clone + Send + Sync + 'static {
    /// The current objects of one attempt, out of their slots: one entry for
    /// each definition.
    type Entries: Default + Send;

    /// Flushed objects: those that the commits of an attempt retired, or all
    /// flushed objects of one successful attempt.
    type Objects: Default + Send;

    /// The error of any batch in the list.
    type Error: Error + ClassifyError + Send + Sync + 'static;

    /// The subscription of the list. A list with no table has none.
    fn subscription(&self) -> Option<&Arc<BatchRegistration>>;

    /// Takes the current object out of each used slot of `used`, by the rule
    /// of [`Table::take`].
    fn take(&self, used: Used) -> Self::Entries;

    /// Takes the objects that the commits of the attempt of `used` retired.
    fn retired(&self, used: Used) -> Self::Objects;

    /// Whether a current object of `used` is at a limit after `calls` calls
    /// of a run.
    fn at_limit(&self, used: Used, calls: usize) -> impl Future<Output = bool> + Send;

    /// Empties each used slot of `used`.
    fn clear(&self, used: Used);

    /// Records the access lock of each slot in `row` in `locks`.
    fn locks(&self, row: &Row, locks: &mut AccessLocks);

    /// Phase 1: runs the pre-flush of each object that has one, and flushes
    /// each other object. An object of a merger joins its group when `facts`
    /// let it. Returns the result of phase 1.
    fn phase_one<'a>(
        held: &'a mut Self::Entries,
        facts: JoinFacts,
        cancel: CancelSignal<'a>,
    ) -> impl Future<Output = Tally> + Send + 'a;

    /// Reports `ready` to the merger of each object whose group ran its
    /// pre-flush, and waits for each approval. Returns the result of all
    /// objects after the approvals.
    fn decide<'a>(
        held: &'a mut Self::Entries,
        joined: &'a PhaseOneOk,
        cancel: CancelSignal<'a>,
    ) -> impl Future<Output = Tally> + Send + 'a;

    /// Phase 2: flushes each pre-flushed object.
    fn phase_two<'a>(
        held: &'a mut Self::Entries,
        ready: &'a AllDecided,
        cancel: CancelSignal<'a>,
    ) -> impl Future<Output = ()> + Send + 'a;

    /// Takes the most severe failure.
    fn worst(held: &mut Self::Entries) -> Option<BatchFailure<Self::Error>>;

    /// The longest merger wait of the objects of `held`, or zero when none has
    /// a merger.
    fn group_wait(held: &Self::Entries) -> Duration;

    /// Ends the entries of a commit: retires each flushed object in its slot,
    /// and aborts each other object.
    fn retire(held: Self::Entries) -> impl Future<Output = ()> + Send;

    /// The flushed objects of an attempt whose phases all succeeded: the
    /// `retired` objects, then each current object.
    fn objects(held: Self::Entries, retired: Self::Objects) -> Self::Objects;

    /// Ends a failed attempt: aborts each object whose flush at the end of the
    /// attempt did not return `Ok`, and drops each flushed object. The caller
    /// drops the retired objects, which get neither method.
    fn abort(held: Self::Entries) -> impl Future<Output = ()> + Send;

    /// Calls `post_flush` of each object, after the source committed. The
    /// objects of one definition end one after another. A definition has more
    /// than one only after a commit.
    fn post_flush(&self, objects: Self::Objects) -> impl Future<Output = ()> + Send;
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

    /// The table, when the list has it and the attempt of `used` used it.
    fn used(&self, used: Used) -> Option<&Table<Self::Kind, Self::Batch>> {
        self.table().and_then(|table| table.used(used))
    }
}

/// Proof that every phase-1 step of the attempt returned `Ok`. Only `phases`
/// makes it. An object reports `ready` to its merger only with it.
pub struct PhaseOneOk(());

/// Proof that every phase-1 step of the attempt succeeded, and that each
/// merger that ran the pre-flush of the work of the attempt approved its group.
/// Phase 2 takes it. Only `phases` makes it, from the results of phase 1 and
/// the approvals of the same attempt.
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

    fn take(&self, _used: Used) {}

    fn retired(&self, _used: Used) {}

    fn at_limit(&self, _used: Used, _calls: usize) -> impl Future<Output = bool> + Send {
        ready(false)
    }

    fn clear(&self, _used: Used) {}

    fn locks(&self, _row: &Row, _locks: &mut AccessLocks) {}

    fn phase_one((): &mut (), _: JoinFacts, _: CancelSignal<'_>) -> impl Future<Output = Tally> {
        ready(Tally::default())
    }

    fn decide((): &mut (), _: &PhaseOneOk, _: CancelSignal<'_>) -> impl Future<Output = Tally> {
        ready(Tally::default())
    }

    async fn phase_two((): &mut (), _: &AllDecided, _: CancelSignal<'_>) {}

    fn worst((): &mut ()) -> Option<BatchFailure<Infallible>> {
        None
    }

    fn group_wait((): &()) -> Duration {
        Duration::ZERO
    }

    async fn retire((): ()) {}

    fn objects((): (), (): ()) {}

    async fn abort((): ()) {}

    async fn post_flush(&self, (): ()) {}
}

impl<H: Head, T: Tables> Tables for (H, T) {
    type Entries = (Option<Entry<H::Batch>>, T::Entries);
    type Error = Cause<<H::Batch as Batch>::Error, T::Error>;
    type Objects = (Retired<H::Batch>, T::Objects);

    fn subscription(&self) -> Option<&Arc<BatchRegistration>> {
        (self.0.table().map(Table::subscription)).or_else(|| self.1.subscription())
    }

    fn take(&self, used: Used) -> Self::Entries {
        let head = self.0.used(used).and_then(|table| table.take(used));
        (head, self.1.take(used))
    }

    fn retired(&self, used: Used) -> Self::Objects {
        let head = self.0.used(used).map(|table| table.retired(used));
        (head.unwrap_or_default(), self.1.retired(used))
    }

    async fn at_limit(&self, used: Used, calls: usize) -> bool {
        let head = OptionFuture::from(self.0.used(used).map(|table| table.at_limit(used, calls)));
        let (head, tail) = join(head, self.1.at_limit(used, calls)).await;
        head.unwrap_or(false) || tail
    }

    fn clear(&self, used: Used) {
        if let Some(table) = self.0.used(used) {
            table.clear(used);
        }
        self.1.clear(used);
    }

    fn locks(&self, row: &Row, locks: &mut AccessLocks) {
        if let Some(table) = self.0.table() {
            table.lock(row, locks);
        }
        self.1.locks(row, locks);
    }

    async fn phase_one<'a>(
        (head, tail): &'a mut Self::Entries,
        facts: JoinFacts,
        cancel: CancelSignal<'a>,
    ) -> Tally {
        let head = OptionFuture::from(head.as_mut().map(|entry| entry.phase_one(facts, cancel)));
        let (head, tail) = join(head, T::phase_one(tail, facts, cancel)).await;
        head.unwrap_or_default().with(tail)
    }

    async fn decide<'a>(
        (head, tail): &'a mut Self::Entries,
        joined: &'a PhaseOneOk,
        cancel: CancelSignal<'a>,
    ) -> Tally {
        let head = head.as_mut().map(|entry| entry.decide(joined, cancel));
        let tail = T::decide(tail, joined, cancel);
        let (head, tail) = join(OptionFuture::from(head), tail).await;
        head.unwrap_or_default().with(tail)
    }

    async fn phase_two<'a>(
        (head, tail): &'a mut Self::Entries,
        ready: &'a AllDecided,
        cancel: CancelSignal<'a>,
    ) {
        let head = head.as_mut().map(|entry| entry.phase_two(ready, cancel));
        join(OptionFuture::from(head), T::phase_two(tail, ready, cancel)).await;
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

    fn group_wait((head, tail): &Self::Entries) -> Duration {
        let head = head.as_ref().map_or(Duration::ZERO, Entry::group_wait);
        head.max(T::group_wait(tail))
    }

    async fn retire((head, tail): Self::Entries) {
        join(OptionFuture::from(head.map(Entry::retire)), T::retire(tail)).await;
    }

    fn objects((head, tail): Self::Entries, (retired, rest): Self::Objects) -> Self::Objects {
        let head = match head {
            Some(entry) => entry.flushed(retired),
            None => retired,
        };
        (head, T::objects(tail, rest))
    }

    async fn abort((head, tail): Self::Entries) {
        let head = OptionFuture::from(head.map(Entry::abort));
        join(head, T::abort(tail)).await;
    }

    async fn post_flush(&self, (head, tail): Self::Objects) {
        let head = async {
            let Some(table) = self.0.table() else {
                return;
            };
            for batch in head.0 {
                let post_flush = batch.post_flush();
                end_object::<H::Batch, _>(table.name(), "post_flush", Scope::Own, post_flush).await;
            }
        };
        join(head, self.1.post_flush(tail)).await;
    }
}

/// Runs phase 1 on `held` concurrently with the stage that `stage` starts
/// and the flush of the held work. When every step of phase 1 succeeded and
/// the stage returned `Ready`, each object whose group ran its pre-flush
/// reports `ready`. Phase 2 runs once each such merger approved its group. An
/// object that a merger returned runs its pre-flush alone again first.
///
/// Returns the most severe failure. A rejected stage is a failure when an
/// object of the attempt has a pre-flush, or when [`Stage::rejects`] says so.
/// A run then splits, so the rejection reaches only the message that causes
/// it. The stage starts inside this function. The caller
/// pins the flush of the held work. Each future then takes space in the
/// attempt's future once.
///
/// The join polls the held flush first. A prepare sizes its decision from
/// the buffer of keyed state before its first await, and a stage that ends
/// at once drains that buffer. The decide refuses a run whose size differs.
pub(super) async fn phases<T, S, F, X>(
    held: &mut T::Entries,
    facts: JoinFacts,
    cancel: CancelSignal<'_>,
    stage: Stage<S>,
    held_flush: Pin<&mut X>,
) -> Option<PhaseFailure<T::Error>>
where
    T: Tables,
    S: FnOnce() -> F,
    F: Future<Output = StageStatus>,
    X: Future<Output = Option<PhaseFailure<T::Error>>>,
{
    let (held_failure, status, tally) = join3(
        held_flush,
        (stage.start)(),
        T::phase_one(held, facts, cancel),
    )
    .await;
    // The result of `decide` repeats the phase-1 check. This check comes first
    // so that an attempt with a failed step reports `ready` to no merger.
    if status == StageStatus::Ready
        && !tally.failed
        && held_failure.is_none()
        && !T::decide(held, &PhaseOneOk(()), cancel).await.failed
    {
        T::phase_two(held, &AllDecided(()), cancel).await;
    }
    let stage = match status {
        StageStatus::Ready => None,
        StageStatus::Rejected => {
            (tally.pre_flushed || stage.rejects).then_some(PhaseFailure::StageRejected)
        }
        StageStatus::Abandoned => Some(PhaseFailure::StageAbandoned),
    };

    // The stage comes last, so it wins a tie of severity.
    [T::worst(held).map(PhaseFailure::Batch), held_failure, stage]
        .into_iter()
        .flatten()
        .max_by_key(|failure| failure.classify_error().severity())
}
