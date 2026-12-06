//! Example tests of narrow lane rules that the lane property cannot reach.

use super::probe::{Call, HANDLER, Make, Open, ProbeError, Script, Step, Trace, Work};
use super::{Context, GUARD, LINGER, joined, plain, shared};
use crate::batch::tests::commit;
use crate::batch::{
    AsyncFactory, AsyncHandle, Batch, Factory, Handle, Merge, Signal, Tables, batch, batch_async,
    register, run,
};
use crate::consumer::event_context::EventContext;
use crate::state::session::StageVote;
use crate::state::tests::support::UnavailableState;
use color_eyre::eyre::{Result, bail, ensure};
use futures::future::{join, join3, pending, ready};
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

/// A batch whose flush never ends, and that counts the aborts of its objects.
struct Stuck(Arc<AtomicUsize>);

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
    let trace = Trace::default();
    let script = Script {
        late: true,
        ..plain(Some(fails))
    };
    let make = Make::new(1, script, &trace);
    let layout = shared(3);
    let (leave, guard) = match fails {
        // The factory fails one step after the join. The guard comes before
        // the clock, so a lane that calls the factory again for the members
        // that stay fails the test.
        Step::Open => (LINGER / 4, LINGER * 2),
        // The late group flush fails at the clock of the flight.
        Step::PreFlush | Step::Flush => (LINGER * 2, LINGER * 2 + layout.lane_limit()),
    };
    let (handle, tables, lanes) = register(batch_async(Open(make)).linger(LINGER), layout)?;
    let left = async {
        select! {
            _ = hold_one(&tables, &handle, 0) => {}
            () = sleep(leave) => {}
        }
    };
    let (first, second) = (hold_one(&tables, &handle, 1), hold_one(&tables, &handle, 2));
    let stayed = timeout(guard, Box::pin(join3(left, first, second))).await;
    lanes.close().await;

    let Ok(((), first, second)) = stayed else {
        bail!("the members that stayed did not end");
    };
    ensure!(first && second, "a member that stayed failed");
    let subscription = Tables::subscription(&tables);
    ensure!(
        subscription.is_some_and(|subscription| subscription.unplaced() == subscription.places()),
        "the place of the member that left stayed taken"
    );
    let aborted = trace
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
    let trace = Trace::default();
    let make = Make::new(1, plain(None), &trace);
    let (handle, tables, lanes) = register(batch_async(Open(make)).linger(LINGER), shared(1))?;
    let mut member = Box::pin(hold_one(&tables, &handle, 0));
    let seated = timeout(LINGER / 4, &mut member).await.is_err();
    ensure!(seated, "the member did not wait in the gathering");
    lanes.close().await;
    drop(member);
    sleep(LINGER).await;

    let aborted =
        (trace.entries().iter()).any(|entry| entry.call == Call::Abort && entry.records == [0]);
    ensure!(aborted, "the object of the dropped member got no abort");
    Ok(())
}

/// The close stops a lane task whose flight ignores its signal. The objects
/// of the members that left the flight then end with `abort` at the exit of
/// the task.
#[tokio::test(start_paused = true)]
async fn a_stopped_lane_aborts_its_left_members() -> Result<()> {
    let aborts = Arc::new(AtomicUsize::new(0));
    let made = Arc::clone(&aborts);
    let definition = batch(move || Stuck(Arc::clone(&made))).linger(LINGER);
    let (handle, tables, lanes) = register(definition, shared(2))?;
    let attempt = || Box::pin(access(&tables, &handle));
    let (mut first, mut second) = (attempt(), attempt());
    let flying = timeout(LINGER * 2, join(&mut first, &mut second)).await;
    ensure!(flying.is_err(), "the members did not wait for the flight");
    drop((first, second));
    lanes.close().await;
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
    let trace = Trace::default();
    let make = Make::new(0, plain(None), &trace);
    let (handle, tables, lanes) = register(batch_async(Delayed(make)).linger(LINGER), shared(2))?;
    let left = async {
        select! {
            _ = hold_one(&tables, &handle, 0) => {}
            () = sleep(LINGER / 4) => {}
        }
    };
    let stayed = timeout(GUARD, Box::pin(join(left, hold_one(&tables, &handle, 1)))).await;
    lanes.close().await;

    let Ok(((), stayed)) = stayed else {
        bail!("the member that stayed did not end");
    };
    ensure!(stayed, "the member that stayed failed");
    let entries = trace.entries();
    let lone = entries
        .iter()
        .find(|entry| matches!(entry.call, Call::Flush(_)) && entry.members.len() == 1);
    ensure!(lone.is_none(), "a group of one member ran: {lone:?}");
    let alone = entries.iter().any(|entry| {
        entry.call == Call::Flush(true) && entry.records == [1] && entry.members.is_empty()
    });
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
                ready(object.map_err(|_| ProbeError))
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
        took < LINGER + layout.lane_limit(),
        "the member waited {took:?} for the abort of the rejected member"
    );
    Ok(())
}

/// A mid-handler commit never joins a lane, so it never waits a linger.
#[tokio::test(start_paused = true)]
async fn commit_never_joins_a_lane() -> Result<()> {
    let make = Make::new(0, plain(None), &Trace::default());
    let (handle, tables, lanes) = register(batch(make).linger(LINGER), shared(1))?;
    let result = joined(&tables, |holding| async move {
        holding
            .batch(&handle)
            .map_err(|_| ProbeError)?
            .hold(0, false);
        let begun = Instant::now();
        commit(&holding).await.map_err(|_| ProbeError)?;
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

impl Batch for Stuck {
    type Error = ProbeError;

    fn flush(&mut self, _signal: Signal<'_>) -> impl Future<Output = Result<(), ProbeError>> {
        pending()
    }

    fn abort(self) -> impl Future<Output = Result<(), ProbeError>> {
        self.0.fetch_add(1, Ordering::Relaxed);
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

impl Merge for Stuck {
    fn merge(&mut self, _other: &Self) {}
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
    type Batch = Work;

    async fn open(&self) -> Result<Work, ProbeError> {
        if HANDLER.try_with(|()| ()).is_err() {
            sleep(LINGER / 2).await;
        }
        Ok(self.0.make())
    }
}

/// Runs attempt `id`, which holds one record in the object of `handle`.
/// Returns whether the attempt succeeded.
async fn hold_one<F, T>(tables: &T, handle: &AsyncHandle<F>, id: usize) -> bool
where
    F: AsyncFactory<Batch = Work>,
    T: Tables,
{
    joined(tables, |holding| {
        HANDLER.scope((), async move {
            let mut object = holding.batch_async(handle).await.map_err(|_| ProbeError)?;
            object.hold(id, false);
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
