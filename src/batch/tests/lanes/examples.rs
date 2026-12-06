//! Example tests of narrow lane rules that the lane property cannot reach.

use super::GUARD;
use super::probe::{Call, HANDLER, Make, Open, ProbeError, Script, Step, Trace, Work};
use crate::batch::tests::commit;
use crate::batch::{
    AsyncFactory, AsyncHandle, Batch, Factory, Layout, Merge, Signal, Tables, batch, batch_async,
    register, run,
};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use color_eyre::eyre::{Result, bail, ensure};
use futures::future::{join, join3, ready};
use parking_lot::Mutex;
use serde_json::Value;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;
use tokio::select;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};

/// The linger of each definition.
const LINGER: Duration = Duration::from_millis(100);

/// A batch whose second merge into a group waits until each member left.
struct Slow(Arc<Merges>);

/// A factory whose group open takes half a linger, and then succeeds.
struct Delayed(Make);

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
    let make = Make {
        def: 1,
        script: Script {
            late: true,
            ..script(Some(fails))
        },
        trace: trace.clone(),
    };
    let layout = Layout {
        places: 128,
        ..Layout::alone(3)
    };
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

/// A member that leaves while the factory makes the group object leaves a
/// gathering of one. The group object then ends unused, and the member that
/// stays flushes alone.
#[tokio::test(start_paused = true)]
async fn a_group_needs_two_members() -> Result<()> {
    let trace = Trace::default();
    let make = Make {
        def: 0,
        script: script(None),
        trace: trace.clone(),
    };
    let layout = Layout {
        places: 128,
        ..Layout::alone(2)
    };
    let (handle, tables, lanes) = register(batch_async(Delayed(make)).linger(LINGER), layout)?;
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
    let layout = Layout {
        places: 128,
        ..Layout::alone(2)
    };
    let (handle, tables, lanes) = register(
        batch(move || Slow(Arc::clone(&made))).linger(LINGER),
        layout,
    )?;
    let handle = &handle;
    let attempt = || {
        let context = MockEventContext::<Value>::new();
        Box::pin(run(
            &tables,
            &(),
            Duration::ZERO,
            true,
            context,
            move |holding| async move {
                drop(holding.batch(handle).map_err(|_| ProbeError)?);
                Ok::<_, ProbeError>(())
            },
        ))
    };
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

/// A mid-handler commit never joins a lane, so it never waits a linger.
#[tokio::test(start_paused = true)]
async fn commit_never_joins_a_lane() -> Result<()> {
    let make = Make {
        def: 0,
        script: script(None),
        trace: Trace::default(),
    };
    let layout = Layout {
        places: 128,
        ..Layout::alone(1)
    };
    let (handle, tables, lanes) = register(batch(make).linger(LINGER), layout)?;
    let context = MockEventContext::<Value>::new();
    let result = run(
        &tables,
        &(),
        Duration::ZERO,
        true,
        context,
        |holding| async move {
            holding
                .batch(&handle)
                .map_err(|_| ProbeError)?
                .hold(0, false);
            let begun = Instant::now();
            commit(&holding).await.map_err(|_| ProbeError)?;
            Ok::<_, ProbeError>(begun.elapsed())
        },
    )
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
    let context = MockEventContext::<Value>::new();
    run(tables, &(), Duration::ZERO, true, context, |holding| {
        HANDLER.scope((), async move {
            let mut object = holding.batch_async(handle).await.map_err(|_| ProbeError)?;
            object.hold(id, false);
            Ok::<_, ProbeError>(())
        })
    })
    .await
    .is_ok()
}

/// The script of a definition without a prepare that fails at `fails`.
fn script(fails: Option<Step>) -> Script {
    Script {
        prepares: false,
        threshold: 8,
        fails,
        late: false,
        linger: LINGER,
    }
}
