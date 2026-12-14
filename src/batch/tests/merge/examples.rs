//! Example tests of narrow merger rules that the merger property cannot reach.

use super::{Context, FAILED, GUARD, MAX_WAIT, in_groups, joined};
use crate::batch::tests::commit;
use crate::batch::tests::probe::{
    Call, Fault, HANDLER, Log, Make, Open, PLAIN, Probe, ProbeError, Script, Step,
};
use crate::batch::{
    AsyncFactory, AsyncHandle, Batch, BatchConfigurationError, CancelSignal, Factory, Handle,
    Merge, Tables, attempt, batch, batch_async, register,
};
use crate::consumer::event_context::EventContext;
use crate::state::session::StageStatus;
use crate::state::tests::support::UnavailableState;
use crate::test_util::{GlobalMetrics, labels};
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

/// A factory whose group open takes half a `max_wait`, and then succeeds.
struct Delayed(Make);

/// A batch with a pre-flush. When `waits` is set, its `abort` waits until the
/// test frees it.
struct Aborting {
    waits: bool,
    freed: Arc<Notify>,
}

/// The merges of [`Slow`] objects, whether the second merge blocked, and the
/// aborts of the objects.
struct Merges {
    count: AtomicUsize,
    second: Notify,
    left: Mutex<Receiver<()>>,
    blocked: AtomicBool,
    aborts: AtomicUsize,
    aborted: Notify,
}

/// A member that leaves a group whose factory fails aborts its object and
/// frees its place. The members that stay run alone.
#[tokio::test(start_paused = true)]
async fn failed_open_ends_a_left_member() -> Result<()> {
    left_member(Step::Open).await
}

/// A member that leaves a group whose flush fails aborts its object and frees
/// its place. The members that stay run alone.
#[tokio::test(start_paused = true)]
async fn failed_group_ends_a_left_member() -> Result<()> {
    left_member(Step::Flush).await
}

/// Runs three attempts in one merger whose group fails at `fails`. The first
/// attempt leaves while the factory or the group runs.
async fn left_member(fails: Step) -> Result<()> {
    let log = Log::default();
    let script = Script {
        fails: Some(fails),
        late: true,
        ..PLAIN
    };
    let make = Make::new(1, script, &log);
    let settings = in_groups(3);
    let (leave, guard) = match fails {
        // The factory fails one step after the join. The guard ends before
        // the group ends. A merger that calls the factory again for the
        // members that stay then fails the test.
        Step::Open => (MAX_WAIT / 4, MAX_WAIT * 2),
        // The late group flush fails when the group ends.
        Step::PreFlush | Step::Flush => (MAX_WAIT * 2, MAX_WAIT * 2 + settings.flush_budget.get()),
    };
    let (handle, tables, mergers) = register(batch_async(Open(make)).max_wait(MAX_WAIT), settings)?;
    let left = timeout(leave, hold_one(&tables, &handle, 0));
    let (first, second) = (hold_one(&tables, &handle, 1), hold_one(&tables, &handle, 2));
    let stayed = timeout(guard, Box::pin(join3(left, first, second))).await;
    mergers.close().await;

    let Ok((_, first, second)) = stayed else {
        bail!("the members that stayed did not end");
    };
    ensure!(first && second, "a member that stayed failed");
    let subscription = Tables::subscription(&tables);
    ensure!(
        subscription.is_some_and(|subscription| subscription.unused() == subscription.capacity()),
        "the place of the member that left stayed taken"
    );
    let aborted = log
        .entries()
        .iter()
        .any(|entry| entry.call == Call::Abort && entry.records == [0] && entry.members.is_empty());
    ensure!(aborted, "the object of the member that left got no abort");
    Ok(())
}

/// A member whose future drops after its merger closed ends its object with
/// `abort` at the drop.
#[tokio::test(start_paused = true)]
async fn a_member_dropped_after_the_close_aborts() -> Result<()> {
    let log = Log::default();
    let make = Make::new(1, PLAIN, &log);
    let (handle, tables, mergers) =
        register(batch_async(Open(make)).max_wait(MAX_WAIT), in_groups(1))?;
    let mut member = Box::pin(hold_one(&tables, &handle, 0));
    let queued = timeout(MAX_WAIT / 4, &mut member).await.is_err();
    ensure!(queued, "the member did not wait in the queue");
    mergers.close().await;
    drop(member);
    sleep(MAX_WAIT).await;

    let aborted =
        (log.entries().iter()).any(|entry| entry.call == Call::Abort && entry.records == [0]);
    ensure!(aborted, "the object of the dropped member got no abort");
    Ok(())
}

/// A member that leaves while the factory makes the group object leaves a
/// group of one. The group object then ends with no merge, and the member
/// that stays flushes its object as its own. The duration metric then counts
/// that flush in the `own` scope.
#[tokio::test(start_paused = true)]
async fn a_group_needs_two_members() -> Result<()> {
    let metrics = GlobalMetrics::install_global();
    let log = Log::default();
    let make = Make::new(0, PLAIN, &log);
    let (handle, tables, mergers) =
        register(batch_async(Delayed(make)).max_wait(MAX_WAIT), in_groups(2))?;
    let left = timeout(MAX_WAIT / 4, hold_one(&tables, &handle, 0));
    let stayed = timeout(GUARD, Box::pin(join(left, hold_one(&tables, &handle, 1)))).await;
    mergers.close().await;

    let Ok((_, stayed)) = stayed else {
        bail!("the member that stayed did not end");
    };
    ensure!(stayed, "the member that stayed failed");
    let entries = log.entries();
    let merged = entries.iter().find(|entry| entry.call == Call::Merged);
    ensure!(merged.is_none(), "the group object merged: {merged:?}");
    let alone = entries
        .iter()
        .any(|entry| entry.ok_flush() && entry.records == [1] && entry.members.is_empty());
    ensure!(alone, "the member that stayed did not flush alone");
    let own = labels([("category", "ok"), ("method", "flush"), ("scope", "own")]);
    let points = metrics.points("prosody.batch.duration")?;
    ensure!(
        points.iter().any(|(labels, _)| *labels == own),
        "no flush counted in the own scope: {points:?}"
    );
    Ok(())
}

/// A member whose deadline passes behind a group takes its object back from
/// the queue, and flushes it alone. It does not wait for the group. A later
/// member behind it whose shutdown comes first leaves only its own place.
/// Both free their capacity while the group runs.
#[tokio::test(start_paused = true)]
async fn a_member_behind_a_group_flushes_alone() -> Result<()> {
    let log = Log::default();
    let make = Make::new(
        0,
        Script {
            late: true,
            ..PLAIN
        },
        &log,
    );
    let settings = in_groups(4);
    let (handle, tables, mergers) = register(batch_async(Open(make)).max_wait(MAX_WAIT), settings)?;
    let shutdown = Context::new();
    let behind = async {
        sleep(MAX_WAIT * 3 / 2).await;
        let begun = Instant::now();
        let later = hold_in(&tables, &handle, 3, shutdown.clone());
        let (ok, _) = join(hold_one(&tables, &handle, 2), later).await;
        let free = Tables::subscription(&tables).map(|subscription| subscription.unused());
        (ok, begun.elapsed(), free)
    };
    let leaves = async {
        sleep(MAX_WAIT * 7 / 4).await;
        shutdown.request_shutdown();
    };
    let group = join(hold_one(&tables, &handle, 0), hold_one(&tables, &handle, 1));
    let ended = timeout(GUARD, Box::pin(join3(group, behind, leaves))).await;
    mergers.close().await;

    let Ok((_, (ok, took, free), ())) = ended else {
        bail!("the members did not end");
    };
    ensure!(
        ok && took < settings.flush_budget.get(),
        "the member behind the group gave {ok} after {took:?}"
    );
    ensure!(
        free == Some(settings.capacity - 2),
        "{free:?} capacity were free while the group of two ran"
    );
    let entries = log.entries();
    let grouped =
        (entries.iter()).any(|entry| entry.call == Call::Flush && entry.members.len() == 2);
    ensure!(grouped, "the first two members did not flush as one group");
    let alone = (entries.iter())
        .any(|entry| entry.ok_flush() && entry.records == [2] && entry.members.is_empty());
    ensure!(alone, "the member behind the group did not flush alone");
    Ok(())
}

/// The merge task merges outside the member mutex. A member can therefore
/// leave while a merge waits for it, and the merge then ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_blocks_no_member() -> Result<()> {
    let (leave, left) = channel();
    let merges = Arc::new(Merges {
        count: AtomicUsize::new(0),
        second: Notify::new(),
        left: Mutex::new(left),
        blocked: AtomicBool::new(false),
        aborts: AtomicUsize::new(0),
        aborted: Notify::new(),
    });
    let made = Arc::clone(&merges);
    let definition = batch(move || Slow(Arc::clone(&made))).max_wait(MAX_WAIT);
    let (handle, tables, registered) = register(definition, in_groups(2))?;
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
    registered.close().await;
    ensure!(
        !merges.blocked.load(Ordering::Relaxed),
        "a member waited for the member mutex while a merge held it"
    );
    // The object out for the merge goes back to its member. Then both member
    // objects and the unused group object end by abort.
    let aborted = timeout(GUARD, async {
        while merges.aborts.load(Ordering::Relaxed) < 3 {
            merges.aborted.notified().await;
        }
    })
    .await;
    let aborts = merges.aborts.load(Ordering::Relaxed);
    ensure!(
        aborted.is_ok() && aborts == 3,
        "{aborts} of 3 objects aborted"
    );
    Ok(())
}

/// A member whose stage rejects leaves its group before its object aborts.
/// The other member then flushes alone immediately. It waits for neither that
/// abort nor the end of the group.
#[tokio::test(start_paused = true)]
async fn a_rejected_member_leaves_before_its_abort() -> Result<()> {
    let freed = Arc::new(Notify::new());
    let made = Arc::clone(&freed);
    let definition = batch(move || Aborting {
        waits: false,
        freed: Arc::clone(&made),
    });
    let settings = in_groups(2);
    let (handle, tables, mergers) = register(definition.max_wait(MAX_WAIT), settings)?;
    let handle = &handle;
    let attempt = |status, waits| {
        let context = Context::new().with_session(UnavailableState::new().with_status(status));
        attempt(
            &tables,
            &(),
            Duration::ZERO,
            true,
            context,
            move |holding| {
                let object = holding.batch(handle, |object| object.waits = waits);
                ready(object.map_err(|_| FAILED))
            },
        )
    };
    let ready_member = async {
        let begun = Instant::now();
        let ok = attempt(StageStatus::Ready, false).await.is_ok();
        freed.notify_one();
        (ok, begun.elapsed())
    };
    let rejected = attempt(StageStatus::Rejected, true);
    let ended = timeout(GUARD, Box::pin(join(rejected, ready_member))).await;
    mergers.close().await;

    let Ok((_, (ok, took))) = ended else {
        bail!("the attempts did not end");
    };
    ensure!(ok, "the member whose stage returned Ready failed");
    ensure!(
        took < MAX_WAIT + settings.flush_budget.get(),
        "the member waited {took:?} for the abort of the rejected member"
    );
    Ok(())
}

/// A commit never joins a merger, so it never waits a `max_wait`.
#[tokio::test(start_paused = true)]
async fn commit_never_joins_a_merger() -> Result<()> {
    let make = Make::new(0, PLAIN, &Log::default());
    let (handle, tables, mergers) = register(batch(make).max_wait(MAX_WAIT), in_groups(1))?;
    let result = joined(&tables, |holding| async move {
        holding
            .batch(&handle, |probe| probe.hold(0, Fault::default()))
            .map_err(|_| FAILED)?;
        let begun = Instant::now();
        commit(&holding).await.map_err(|_| FAILED)?;
        Ok::<_, ProbeError>(begun.elapsed())
    })
    .await;
    mergers.close().await;

    let Ok(flushed) = result else {
        bail!("the attempt failed");
    };
    let (waited, _objects) = flushed.into_parts();
    ensure!(waited.is_zero(), "the commit waited {waited:?}");
    Ok(())
}

/// A `max_wait` above the flush budget fails the registration, and one at the
/// budget passes.
#[tokio::test]
async fn max_wait_past_flush_budget_rejects() -> Result<()> {
    let settings = in_groups(1);
    let budget = settings.flush_budget.get();
    let definition = |max_wait| batch(Make::new(0, PLAIN, &Log::default())).max_wait(max_wait);

    let max_wait = budget + Duration::from_millis(1);
    let past = register(definition(max_wait), settings).map(drop);
    let expected = Err(BatchConfigurationError::MaxWaitTooLong { max_wait, budget });
    ensure!(
        past == expected,
        "a max_wait past the flush budget gave {past:?}"
    );
    let (_, _, mergers) = register(definition(budget), settings)?;
    mergers.close().await;
    Ok(())
}

impl Batch for Slow {
    type Error = ProbeError;

    fn flush(&mut self, _signal: CancelSignal<'_>) -> impl Future<Output = Result<(), ProbeError>> {
        ready(Ok(()))
    }

    fn abort(self) -> impl Future<Output = Result<(), ProbeError>> {
        self.0.aborts.fetch_add(1, Ordering::Relaxed);
        self.0.aborted.notify_one();
        ready(Ok(()))
    }
}

impl Batch for Aborting {
    type Error = ProbeError;

    fn flush(&mut self, _signal: CancelSignal<'_>) -> impl Future<Output = Result<(), ProbeError>> {
        ready(Ok(()))
    }

    fn pre_flush(
        &mut self,
        _signal: CancelSignal<'_>,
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

    async fn make(&self) -> Result<Probe, ProbeError> {
        if HANDLER.try_with(|()| ()).is_err() {
            sleep(MAX_WAIT / 2).await;
        }
        Ok(self.0.make())
    }
}

/// Runs attempt `id`, which holds one record in the object of `handle`, on a
/// fresh context. Returns whether the attempt succeeded.
async fn hold_one<F, T>(tables: &T, handle: &AsyncHandle<F>, id: usize) -> bool
where
    F: AsyncFactory<Batch = Probe>,
    T: Tables,
{
    hold_in(tables, handle, id, Context::new()).await
}

/// [`hold_one`] on `context`.
async fn hold_in<F, T>(tables: &T, handle: &AsyncHandle<F>, id: usize, context: Context) -> bool
where
    F: AsyncFactory<Batch = Probe>,
    T: Tables,
{
    let attempt = attempt(tables, &(), Duration::ZERO, true, context, |holding| {
        HANDLER.scope((), async move {
            let hold = async |probe: &mut Probe| probe.hold(id, Fault::default());
            holding.batch_async(handle, hold).await.map_err(|_| FAILED)
        })
    });
    attempt.await.is_ok()
}

/// Runs one attempt that accesses the object of `handle`. Returns whether
/// the attempt succeeded.
pub(super) async fn access<F: Factory, T: Tables>(tables: &T, handle: &Handle<F>) -> bool {
    let attempt = joined(
        tables,
        |holding| async move { holding.batch(handle, |_| ()) },
    );
    attempt.await.is_ok()
}
