//! Example tests of narrow lane rules that the lane property cannot reach.

use super::{Context, FAILED, GUARD, LINGER, joined, shared};
use crate::batch::tests::commit;
use crate::batch::tests::probe::{
    Call, Fault, HANDLER, Log, Make, Open, PLAIN, Probe, ProbeError, Script, Step,
};
use crate::batch::{
    AsyncFactory, AsyncHandle, Batch, Factory, Handle, HoldError, Merge, Signal, Tables, batch,
    batch_async, register, run,
};
use crate::consumer::event_context::EventContext;
use crate::state::session::StageVote;
use crate::state::tests::support::UnavailableState;
use color_eyre::eyre::{Result, bail, ensure};
use futures::future::{join, join3, ready};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;
use tokio::select;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};

/// A batch whose second merge into a group waits until each member left.
struct Slow(Arc<Merges>);

/// A factory whose group open takes half a linger, and then succeeds.
struct Delayed(Make);

/// A batch that prepares, and that counts the aborts of its member objects.
/// A group flush waits until the test opens `gate`. The own prepare of a
/// member fails when `refuses` is set.
struct Gated {
    group: bool,
    refuses: bool,
    gate: Arc<Notify>,
    aborts: Arc<AtomicUsize>,
}

/// A batch that prepares. When `waits` is set, its `abort` waits until the
/// test frees it.
struct Aborting {
    waits: bool,
    freed: Arc<Notify>,
}

/// The merges of [`Slow`] objects, and whether the second one waited in
/// vain.
struct Merges {
    count: AtomicUsize,
    second: Notify,
    left: Mutex<Receiver<()>>,
    blocked: AtomicBool,
}

/// A member that leaves a gathering whose factory fails ends its object with
/// `abort` and frees its place, and the members that stay run alone.
#[tokio::test(start_paused = true)]
async fn failed_open_ends_a_left_member() -> Result<()> {
    left_member(Step::Open).await
}

/// A member that leaves a flight whose group fails ends its object with
/// `abort` and frees its place, and the members that stay run alone.
#[tokio::test(start_paused = true)]
async fn failed_flight_ends_a_left_member() -> Result<()> {
    left_member(Step::Flush).await
}

/// Runs three attempts in one lane whose group fails at `fails`. The first
/// attempt leaves while the factory or the flight runs.
async fn left_member(fails: Step) -> Result<()> {
    let log = Log::default();
    let script = Script {
        fails: Some(fails),
        late: true,
        ..PLAIN
    };
    let make = Make::new(1, script, &log);
    let layout = shared(3);
    let (leave, guard) = match fails {
        // The factory fails one step after the join. The guard comes before
        // the clock, so a lane that calls the factory again for the members
        // that stay fails the test.
        Step::Open => (LINGER / 4, LINGER * 2),
        // The late group flush fails at the clock of the flight.
        Step::PreFlush | Step::Flush => (LINGER * 2, LINGER * 2 + layout.lane_limit.get()),
    };
    let (handle, tables, lanes) = register(batch_async(Open(make)).linger(LINGER), layout)?;
    let left = timeout(leave, hold_one(&tables, &handle, 0));
    let (first, second) = (hold_one(&tables, &handle, 1), hold_one(&tables, &handle, 2));
    let stayed = timeout(guard, Box::pin(join3(left, first, second))).await;
    lanes.close().await;

    let Ok((_, first, second)) = stayed else {
        bail!("the members that stayed did not end");
    };
    ensure!(first && second, "a member that stayed failed");
    let subscription = Tables::subscription(&tables);
    ensure!(
        subscription.is_some_and(|subscription| subscription.unplaced() == subscription.places()),
        "the place of the member that left stayed taken"
    );
    let aborted = log
        .entries()
        .iter()
        .any(|entry| entry.call == Call::Abort && entry.records == [0] && entry.members.is_empty());
    ensure!(aborted, "the object of the member that left got no abort");
    Ok(())
}

/// A member whose future drops after its lane closed ends its object with
/// `abort` at the drop.
#[tokio::test(start_paused = true)]
async fn a_member_dropped_after_the_close_aborts() -> Result<()> {
    let log = Log::default();
    let make = Make::new(1, PLAIN, &log);
    let (handle, tables, lanes) = register(batch_async(Open(make)).linger(LINGER), shared(1))?;
    let mut member = Box::pin(hold_one(&tables, &handle, 0));
    let seated = timeout(LINGER / 4, &mut member).await.is_err();
    ensure!(seated, "the member did not wait in the gathering");
    lanes.close().await;
    drop(member);
    sleep(LINGER).await;

    let aborted =
        (log.entries().iter()).any(|entry| entry.call == Call::Abort && entry.records == [0]);
    ensure!(aborted, "the object of the dropped member got no abort");
    Ok(())
}

/// The close stops a lane task whose group flush ignores its signal. At the
/// exit of the task, the objects of the members that left the flight end
/// with `abort`, and the member that stayed gets its object back and runs it
/// alone.
#[tokio::test(start_paused = true)]
async fn a_stopped_lane_answers_each_member() -> Result<()> {
    let (gate, aborts) = (Arc::new(Notify::new()), Arc::new(AtomicUsize::new(0)));
    let definition = batch(gated(&gate, &aborts, false)).linger(LINGER);
    let (handle, tables, lanes) = register(definition, shared(3))?;
    let attempt = || Box::pin(access(&tables, &handle));
    let (mut first, mut second, mut stayed) = (attempt(), attempt(), attempt());
    let flying = timeout(LINGER * 2, join3(&mut first, &mut second, &mut stayed)).await;
    ensure!(flying.is_err(), "the members did not wait for the flight");
    drop((first, second));
    let Ok((stayed, ())) = timeout(GUARD, join(stayed, lanes.close())).await else {
        bail!("the member that stayed did not end");
    };
    ensure!(stayed, "the member that stayed failed");
    sleep(LINGER).await;

    let aborts = aborts.load(Ordering::Relaxed);
    ensure!(
        aborts == 2,
        "{aborts} objects of the left members aborted, not 2"
    );
    Ok(())
}

/// A member that leaves while the factory makes the group object leaves a
/// gathering of one. The group object then ends unused, and the member that
/// stays flushes alone.
#[tokio::test(start_paused = true)]
async fn a_group_needs_two_members() -> Result<()> {
    let log = Log::default();
    let make = Make::new(0, PLAIN, &log);
    let (handle, tables, lanes) = register(batch_async(Delayed(make)).linger(LINGER), shared(2))?;
    let left = timeout(LINGER / 4, hold_one(&tables, &handle, 0));
    let stayed = timeout(GUARD, Box::pin(join(left, hold_one(&tables, &handle, 1)))).await;
    lanes.close().await;

    let Ok((_, stayed)) = stayed else {
        bail!("the member that stayed did not end");
    };
    ensure!(stayed, "the member that stayed failed");
    let entries = log.entries();
    let lone = entries
        .iter()
        .find(|entry| entry.call == Call::Flush && entry.members.len() == 1);
    ensure!(lone.is_none(), "a group of one member ran: {lone:?}");
    let alone = entries
        .iter()
        .any(|entry| entry.landed() && entry.records == [1] && entry.members.is_empty());
    ensure!(alone, "the member that stayed did not flush alone");
    Ok(())
}

/// The lane task merges outside the seat mutex. So a member can leave while
/// a merge waits for it, and the merge then ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_blocks_no_member() -> Result<()> {
    let (leave, left) = channel();
    let merges = Arc::new(Merges {
        count: AtomicUsize::new(0),
        second: Notify::new(),
        left: Mutex::new(left),
        blocked: AtomicBool::new(false),
    });
    let made = Arc::clone(&merges);
    let definition = batch(move || Slow(Arc::clone(&made))).linger(LINGER);
    let (handle, tables, lanes) = register(definition, shared(2))?;
    let attempt = || Box::pin(access(&tables, &handle));
    let (mut first, mut second) = (attempt(), attempt());
    let merging = timeout(GUARD, async {
        select! {
            _ = &mut first => false,
            _ = &mut second => false,
            () = merges.second.notified() => true,
        }
    });
    ensure!(
        merging.await == Ok(true),
        "the group never merged both members"
    );

    drop((first, second));
    leave.send(())?;
    lanes.close().await;
    ensure!(
        !merges.blocked.load(Ordering::Relaxed),
        "a member waited for the seat mutex while a merge held it"
    );
    Ok(())
}

/// A member whose stage rejects leaves its flight before its object aborts.
/// So the other member flushes alone at once, and does not wait for that
/// abort or for the clock of the flight.
#[tokio::test(start_paused = true)]
async fn a_rejected_member_leaves_before_its_abort() -> Result<()> {
    let freed = Arc::new(Notify::new());
    let made = Arc::clone(&freed);
    let definition = batch(move || Aborting {
        waits: false,
        freed: Arc::clone(&made),
    });
    let layout = shared(2);
    let (handle, tables, lanes) = register(definition.linger(LINGER), layout)?;
    let handle = &handle;
    let attempt = |vote, waits| {
        let context = Context::new().with_session(UnavailableState::new().with_vote(vote));
        run(
            &tables,
            &(),
            Duration::ZERO,
            true,
            context,
            move |holding| {
                let object = holding.batch(handle).map(|mut object| object.waits = waits);
                ready(object.map_err(|_| FAILED))
            },
        )
    };
    let ready_member = async {
        let begun = Instant::now();
        let ok = attempt(StageVote::Ready, false).await.is_ok();
        freed.notify_one();
        (ok, begun.elapsed())
    };
    let rejected = attempt(StageVote::Rejected, true);
    let ended = timeout(GUARD, Box::pin(join(rejected, ready_member))).await;
    lanes.close().await;

    let Ok((_, (ok, took))) = ended else {
        bail!("the attempts did not end");
    };
    ensure!(ok, "the member whose stage voted Ready failed");
    ensure!(
        took < LINGER + layout.lane_limit.get(),
        "the member waited {took:?} for the abort of the rejected member"
    );
    Ok(())
}

/// An attempt whose own prepare fails after a lane committed its other
/// object waits for that group flush. The flush then lands, and the object
/// gets no `abort`.
#[tokio::test(start_paused = true)]
async fn a_failed_attempt_waits_for_its_committed_flush() -> Result<()> {
    let (gate, aborts) = (Arc::new(Notify::new()), Arc::new(AtomicUsize::new(0)));
    let definitions = (
        batch(gated(&gate, &aborts, false)).linger(LINGER),
        batch(gated(&gate, &Arc::default(), true)).linger(LINGER),
    );
    let ((a, b), tables, lanes) = register(definitions, shared(3))?;
    let (a, b) = (&a, &b);
    let attempt = |uses: [bool; 2], stage, vote| {
        let session = UnavailableState::new().with_stage(stage).with_vote(vote);
        run(
            &tables,
            &(),
            Duration::ZERO,
            true,
            Context::new().with_session(session),
            move |holding| async move {
                if uses[0] {
                    holding.batch(a)?;
                }
                if uses[1] {
                    holding.batch(b)?;
                }
                Ok::<_, HoldError>(())
            },
        )
    };
    // The first attempt shares lane `a` with the second, and lane `b` with
    // the third. The third leaves lane `b` after the first voted, so the
    // first prepares its object of `b` alone, and that prepare fails.
    let mut failed = Box::pin(attempt([true, true], Duration::ZERO, StageVote::Ready));
    let mut landed = Box::pin(attempt([true, false], Duration::ZERO, StageVote::Ready));
    let rejected = attempt([false, true], LINGER * 3, StageVote::Rejected);
    let early = timeout(LINGER * 5, &mut failed);
    let (early, ..) = join3(early, timeout(LINGER * 5, &mut landed), rejected).await;
    ensure!(
        early.is_err(),
        "the attempt returned before the group flush of its other object"
    );
    gate.notify_one();
    let ended = timeout(GUARD, join(failed, landed)).await;
    lanes.close().await;

    let Ok((failed, landed)) = ended else {
        bail!("the attempts did not end after the group flush");
    };
    ensure!(
        failed.is_err() && landed.is_ok(),
        "an attempt had a wrong outcome"
    );
    let aborts = aborts.load(Ordering::Relaxed);
    ensure!(
        aborts == 0,
        "{aborts} objects aborted after their group flush"
    );
    Ok(())
}

/// A mid-handler commit never joins a lane, so it never waits a linger.
#[tokio::test(start_paused = true)]
async fn commit_never_joins_a_lane() -> Result<()> {
    let make = Make::new(0, PLAIN, &Log::default());
    let (handle, tables, lanes) = register(batch(make).linger(LINGER), shared(1))?;
    let result = joined(&tables, |holding| async move {
        holding
            .batch(&handle)
            .map_err(|_| FAILED)?
            .hold(0, Fault::default());
        let begun = Instant::now();
        commit(&holding).await.map_err(|_| FAILED)?;
        Ok::<_, ProbeError>(begun.elapsed())
    })
    .await;
    lanes.close().await;

    let Ok(flushed) = result else {
        bail!("the attempt failed");
    };
    let waited = *flushed.output();
    ensure!(waited.is_zero(), "the commit waited {waited:?}");
    Ok(())
}

impl Batch for Slow {
    type Error = ProbeError;

    fn flush(&mut self, _signal: Signal<'_>) -> impl Future<Output = Result<(), ProbeError>> {
        ready(Ok(()))
    }
}

impl Batch for Gated {
    type Error = ProbeError;

    async fn flush(&mut self, _signal: Signal<'_>) -> Result<(), ProbeError> {
        if self.group {
            self.gate.notified().await;
        }
        Ok(())
    }

    fn pre_flush(
        &mut self,
        _signal: Signal<'_>,
    ) -> Option<impl Future<Output = Result<(), ProbeError>> + Send> {
        let refused = self.refuses && !self.group;
        Some(ready(if refused { Err(FAILED) } else { Ok(()) }))
    }

    fn abort(self) -> impl Future<Output = Result<(), ProbeError>> {
        if !self.group {
            self.aborts.fetch_add(1, Ordering::Relaxed);
        }
        ready(Ok(()))
    }
}

impl Batch for Aborting {
    type Error = ProbeError;

    fn flush(&mut self, _signal: Signal<'_>) -> impl Future<Output = Result<(), ProbeError>> {
        ready(Ok(()))
    }

    fn pre_flush(
        &mut self,
        _signal: Signal<'_>,
    ) -> Option<impl Future<Output = Result<(), ProbeError>> + Send> {
        Some(ready(Ok(())))
    }

    async fn abort(self) -> Result<(), ProbeError> {
        if self.waits {
            self.freed.notified().await;
        }
        Ok(())
    }
}

impl Merge for Aborting {
    fn merge(&mut self, _other: &Self) {}
}

impl Merge for Gated {
    fn merge(&mut self, _other: &Self) {
        self.group = true;
    }
}

impl Merge for Slow {
    fn merge(&mut self, _other: &Self) {
        let merges = &self.0;
        if merges.count.fetch_add(1, Ordering::Relaxed) == 1 {
            merges.second.notify_one();
            let left = merges.left.lock().recv_timeout(GUARD);
            merges.blocked.store(left.is_err(), Ordering::Relaxed);
        }
    }
}

impl AsyncFactory for Delayed {
    type Batch = Probe;

    async fn open(&self) -> Result<Probe, ProbeError> {
        if HANDLER.try_with(|()| ()).is_err() {
            sleep(LINGER / 2).await;
        }
        Ok(self.0.make())
    }
}

/// A factory of [`Gated`] objects that share `gate` and count their aborts
/// in `aborts`.
fn gated(
    gate: &Arc<Notify>,
    aborts: &Arc<AtomicUsize>,
    refuses: bool,
) -> impl Factory<Batch = Gated> {
    let (gate, aborts) = (Arc::clone(gate), Arc::clone(aborts));
    move || Gated {
        group: false,
        refuses,
        gate: Arc::clone(&gate),
        aborts: Arc::clone(&aborts),
    }
}

/// Runs attempt `id`, which holds one record in the object of `handle`.
/// Returns whether the attempt succeeded.
async fn hold_one<F, T>(tables: &T, handle: &AsyncHandle<F>, id: usize) -> bool
where
    F: AsyncFactory<Batch = Probe>,
    T: Tables,
{
    joined(tables, |holding| {
        HANDLER.scope((), async move {
            let mut object = holding.batch_async(handle).await.map_err(|_| FAILED)?;
            object.hold(id, Fault::default());
            Ok::<_, ProbeError>(())
        })
    })
    .await
    .is_ok()
}

/// Runs one attempt that accesses the object of `handle`. Returns whether
/// the attempt succeeded.
async fn access<F: Factory, T: Tables>(tables: &T, handle: &Handle<F>) -> bool {
    let attempt = joined(
        tables,
        |holding| async move { holding.batch(handle).map(drop) },
    );
    attempt.await.is_ok()
}
