//! The definitions of one subscription as a typed list, and the phases over
//! the objects of one attempt.

use super::entry::{Entry, Tally};
use super::error::{BatchFailure, Cause, PhaseFailure};
use super::hold::{HoldGate, Share};
use super::step::{Scope, release};
use super::table::{Row, Subscription, Table};
use super::{Batch, Signal};
use crate::error::ClassifyError;
use crate::state::session::StageVote;
use futures::future::{OptionFuture, join, join3};
use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::pin::Pin;
use std::sync::Arc;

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
    /// other object. An object of a lane joins the lane when `share` lets it.
    /// Returns the votes of phase 1.
    fn phase_one<'a>(
        held: &'a mut Self::Held,
        share: Share<'a>,
        signal: Signal<'a>,
    ) -> impl Future<Output = Tally> + Send + 'a;

    /// Reports `ready` to the lane of each object that a group prepared, and
    /// waits for each decision. Returns the votes of all objects after the
    /// decisions.
    fn decide<'a>(
        held: &'a mut Self::Held,
        joined: &'a Joined,
        share: Share<'a>,
        signal: Signal<'a>,
    ) -> impl Future<Output = Tally> + Send + 'a;

    /// Phase 2: flushes each prepared object.
    fn phase_two<'a>(
        held: &'a mut Self::Held,
        ready: &'a Ready,
        share: Share<'a>,
        signal: Signal<'a>,
    ) -> impl Future<Output = ()> + Send + 'a;

    /// Takes the most severe failure.
    fn worst(held: &mut Self::Held) -> Option<BatchFailure<Self::Error>>;

    /// Whether an object of `held` asks to flush now.
    fn should_flush(held: &Self::Held) -> bool;

    /// Takes the objects of an attempt whose phases all succeeded.
    fn objects(held: Self::Held) -> Self::Objects;

    /// Ends a failed attempt: aborts each object whose flush at the end of the
    /// attempt did not return `Ok`, and drops each flushed object. `gate`
    /// counts the wait for a group flush as lane time.
    fn abort(held: Self::Held, gate: &HoldGate) -> impl Future<Output = ()> + Send;

    /// Calls `post_flush` of each object, after the source committed.
    fn post_flush(objects: Self::Objects) -> impl Future<Output = ()> + Send;
}

/// Proof that every phase-1 step of a run returned `Ok`. Only `phases` makes
/// it. An object reports `ready` to its lane only with it.
pub struct Joined(());

/// Proof that every phase-1 step of a run succeeded, and that each lane that
/// prepared the run's work decided. Phase 2 takes it, and only `phases` makes
/// it, from the votes and the decisions of the same run. So a prepared
/// object flushes only after every other step of phase 1 succeeded, and
/// after each prepared lane of the run decided.
pub struct Ready(());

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
        _share: Share<'a>,
        _signal: Signal<'a>,
    ) -> impl Future<Output = Tally> + Send + 'a {
        ready(Tally::default())
    }

    fn decide<'a>(
        (): &'a mut (),
        _joined: &'a Joined,
        _share: Share<'a>,
        _signal: Signal<'a>,
    ) -> impl Future<Output = Tally> + Send + 'a {
        ready(Tally::default())
    }

    async fn phase_two<'a>(
        (): &'a mut (),
        _ready: &'a Ready,
        _share: Share<'a>,
        _signal: Signal<'a>,
    ) {
    }

    fn worst((): &mut ()) -> Option<BatchFailure<Infallible>> {
        None
    }

    fn should_flush((): &()) -> bool {
        false
    }

    fn objects((): ()) {}

    async fn abort((): (), _gate: &HoldGate) {}

    async fn post_flush((): ()) {}
}

impl<K, B, T> Tables for (Arc<Table<K, B>>, T)
where
    K: Send + Sync + 'static,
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

    async fn phase_one<'a>(
        (head, tail): &'a mut Self::Held,
        share: Share<'a>,
        signal: Signal<'a>,
    ) -> Tally {
        let head = OptionFuture::from(head.as_mut().map(|entry| entry.phase_one(share, signal)));
        let (head, tail) = join(head, T::phase_one(tail, share, signal)).await;
        head.unwrap_or_default().with(tail)
    }

    async fn decide<'a>(
        (head, tail): &'a mut Self::Held,
        joined: &'a Joined,
        share: Share<'a>,
        signal: Signal<'a>,
    ) -> Tally {
        let head = OptionFuture::from(
            head.as_mut()
                .map(|entry| entry.decide(joined, share, signal)),
        );
        let (head, tail) = join(head, T::decide(tail, joined, share, signal)).await;
        head.unwrap_or_default().with(tail)
    }

    async fn phase_two<'a>(
        (head, tail): &'a mut Self::Held,
        ready: &'a Ready,
        share: Share<'a>,
        signal: Signal<'a>,
    ) {
        let head = OptionFuture::from(
            head.as_mut()
                .map(|entry| entry.phase_two(ready, share, signal)),
        );
        join(head, T::phase_two(tail, ready, share, signal)).await;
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

    fn should_flush((head, tail): &Self::Held) -> bool {
        head.as_ref().is_some_and(Entry::should_flush) || T::should_flush(tail)
    }

    fn objects((head, tail): Self::Held) -> Self::Objects {
        (head.and_then(Entry::object), T::objects(tail))
    }

    async fn abort((head, tail): Self::Held, gate: &HoldGate) {
        let head = OptionFuture::from(head.map(|entry| entry.abort(gate)));
        join(head, T::abort(tail, gate)).await;
    }

    async fn post_flush((head, tail): Self::Objects) {
        let head =
            head.map(|batch| release::<B, _>("post_flush", Scope::Attempt, batch.post_flush()));
        join(OptionFuture::from(head), T::post_flush(tail)).await;
    }
}

/// Runs phase 1 on `held` concurrently with the stage that `stage` starts
/// and the flush of the held work. When every step of phase 1 succeeded and
/// keyed state voted `Ready`, each object that a lane's group prepared
/// reports `ready`. Phase 2 runs once each such lane decided. An object that
/// a lane returned prepares alone again first. Returns the most severe
/// failure. A rejected stage is a failure only when an object of the run
/// prepares. The stage starts inside, and the caller pins the flush of the
/// held work, so each future takes space in the attempt's future only once.
pub(super) async fn phases<T, S, F, X>(
    held: &mut T::Held,
    share: Share<'_>,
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
    let (vote, tally, effect) = join3(stage(), T::phase_one(held, share, signal), effects).await;
    if vote == StageVote::Ready
        && !tally.failed
        && effect.is_none()
        && !T::decide(held, &Joined(()), share, signal).await.failed
    {
        T::phase_two(held, &Ready(()), share, signal).await;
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
