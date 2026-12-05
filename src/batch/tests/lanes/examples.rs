//! Example tests of narrow lane rules that the lane property cannot reach.

use super::probe::{Call, HANDLER, Make, Open, ProbeError, Script, Step, Trace};
use crate::batch::tests::commit;
use crate::batch::{Layout, Tables, batch, batch_async, register, run};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::state::marker::RunList;
use color_eyre::eyre::{Result, bail, ensure};
use futures::future::join3;
use serde_json::Value;
use std::time::Duration;
use tokio::select;
use tokio::time::{Instant, sleep, timeout};

/// The linger of each definition.
const LINGER: Duration = Duration::from_millis(100);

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
    let attempt = |id| {
        let (handle, tables) = (&handle, &tables);
        let context = MockEventContext::<Value>::new();
        run(
            tables,
            &(),
            Duration::ZERO,
            true,
            context,
            RunList::default(),
            move |holding| {
                HANDLER.scope((), async move {
                    let mut object = holding.batch_async(handle).await.map_err(|_| ProbeError)?;
                    object.hold(id, false);
                    Ok::<_, ProbeError>(())
                })
            },
        )
    };
    let left = async {
        select! {
            _ = attempt(0) => {}
            () = sleep(leave) => {}
        }
    };
    let stayed = timeout(guard, Box::pin(join3(left, attempt(1), attempt(2)))).await;
    lanes.close().await;

    let Ok(((), first, second)) = stayed else {
        bail!("the members that stayed did not end");
    };
    ensure!(
        first.is_ok() && second.is_ok(),
        "a member that stayed failed"
    );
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
        RunList::default(),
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
