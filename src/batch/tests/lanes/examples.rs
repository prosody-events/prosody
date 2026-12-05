//! Example tests of narrow lane rules that the lane property cannot reach.

use super::probe::{HANDLER, Make, Open, ProbeError, Script, Step, Trace};
use crate::batch::tests::commit;
use crate::batch::{Layout, Tables, batch, batch_async, register, run};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use color_eyre::eyre::{Result, bail, ensure};
use futures::future::join;
use serde_json::Value;
use std::time::Duration;
use tokio::select;
use tokio::time::{Instant, sleep};

/// The linger of each definition.
const LINGER: Duration = Duration::from_millis(100);

/// A member that leaves while the group factory runs frees its place when
/// the factory fails.
#[tokio::test(start_paused = true)]
async fn failed_open_frees_a_left_member() -> Result<()> {
    let make = Make {
        def: 1,
        script: script(Some(Step::Open)),
        trace: Trace::default(),
    };
    let layout = Layout {
        places: 128,
        ..Layout::alone(2)
    };
    let (handle, tables, lanes) = register(batch_async(Open(make)).linger(LINGER), layout)?;
    let attempt = |id| {
        let (handle, tables) = (&handle, &tables);
        let context = MockEventContext::<Value>::new();
        run(tables, &(), Duration::ZERO, true, context, move |holding| {
            HANDLER.scope((), async move {
                let mut object = holding.batch_async(handle).await.map_err(|_| ProbeError)?;
                object.hold(id, false);
                Ok::<_, ProbeError>(())
            })
        })
    };
    let left = async {
        select! {
            _ = attempt(0) => {}
            () = sleep(LINGER / 4) => {}
        }
    };
    let ((), stayed) = Box::pin(join(left, attempt(1))).await;
    lanes.close().await;

    ensure!(stayed.is_ok(), "the member that stayed failed");
    let subscription = Tables::subscription(&tables);
    ensure!(
        subscription.is_some_and(|subscription| subscription.unplaced() == subscription.places()),
        "the place of the member that left stayed taken"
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
