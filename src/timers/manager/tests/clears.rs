//! What a clear reads and deletes, also while the first slab load fails.

use crate::Key;
use crate::consumer::partition::ShutdownPhase;
use crate::telemetry::Telemetry;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::manager::TimerManagerError;
use crate::timers::manager::tests::next_pending;
use crate::timers::scheduler::TimerSchedulerError;
use crate::timers::slab::Slab;
use crate::timers::store::TriggerStore;
use crate::timers::store::operations::TriggerOperations;
use crate::timers::store::tests::recorded::Recorded;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerRequest, TimerType, Trigger};
use color_eyre::eyre::{Result, ensure};
use futures::{TryStreamExt, pin_mut};
use quickcheck::QuickCheck;
use tokio::join;
use tokio::runtime::Builder;
use tracing::Span;

const TIMER_TYPE: TimerType = TimerType::Application;

fn request(key: &Key, time: CompactDateTime) -> TimerRequest {
    TimerRequest::new(key.clone(), time, TIMER_TYPE, Span::none())
}

/// A `clear_and_schedule` calls no read operation of the store. It deletes one
/// slab row for each timer that waits, and never the slab row of the firing
/// timer. The test counts calls, not the statements that a backend runs for
/// each call.
#[tokio::test(start_paused = true)]
async fn clear_and_schedule_reads_nothing_and_keeps_the_firing_row() -> Result<()> {
    for waiting in 0..4_u32 {
        for (fires, again) in [(false, false), (true, false), (true, true)] {
            check_operations(waiting, fires, again).await?;
        }
    }
    Ok(())
}

/// Checks a `clear_and_schedule` on a key with some `waiting` timers. If it
/// `fires`, a delivery of the key runs, and the call can schedule the firing
/// time `again`.
async fn check_operations(waiting: u32, fires: bool, again: bool) -> Result<()> {
    let store = Recorded::store(test_segment("operations", 300_u32), 0);
    let past = own_past_slabs(&store).await?;
    let (stream, manager, _shutdown) =
        setup_timer_manager_with_store(store.clone(), ShutdownPhase::default(), &Telemetry::new())
            .await?;
    pin_mut!(stream);
    let key = Key::from("operations");
    let now = CompactDateTime::now()?;
    let later = |minute: u32| now.add_duration(CompactDuration::new(3_600 + 60 * minute));
    let mut firing = None;
    if fires {
        manager.schedule(request(&key, past)).await?;
        firing = next_pending(&mut stream).await?.fire().await;
        ensure!(firing.is_some(), "the timer did not fire");
    }
    for minute in 0..waiting {
        manager.schedule(request(&key, later(minute)?)).await?;
    }
    store.operations().take();

    let time = if again { past } else { later(waiting)? };
    manager.clear_and_schedule(request(&key, time)).await?;
    let calls = store.operations().take();
    let reads = calls.iter().filter(|call| {
        let read = ["get_", "current_"];
        read.iter().any(|read| call.starts_with(read))
    });
    ensure!(reads.count() == 0, "the call read the store: {calls:?}");
    let deletes = calls.iter().filter(|call| **call == "delete_slab_trigger");
    ensure!(
        u32::try_from(deletes.count())? == waiting,
        "with {waiting} waiting timers, the call ran {calls:?}"
    );
    drop(firing);
    Ok(())
}

/// A clear also cancels a timer whose only row is its slab row, as a crash
/// after a `clear_and_schedule` leaves it. Memory learns such a timer only from
/// a slab load, so the clear waits while the first load fails. A partition that
/// ends stops the wait.
#[test]
fn prop_clear_waits_for_the_first_load() {
    fn property(failures: u8, replaces: bool, ends: bool) -> Result<()> {
        Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(clear_while_loads_fail(
                usize::from(failures % 4),
                replaces,
                ends,
            ))
    }
    QuickCheck::new().quickcheck(property as fn(u8, bool, bool) -> Result<()>);
}

async fn clear_while_loads_fail(failures: usize, replaces: bool, ends: bool) -> Result<()> {
    let failures = if ends { usize::MAX } else { failures };
    let store = Recorded::store(test_segment("first-load", 300_u32), failures);
    let now = CompactDateTime::now()?;
    let key = Key::from("first-load");
    let time = CompactDateTime::from(now.epoch_seconds().saturating_sub(600));
    let slab = Slab::from_time(store.slab_size(), time);
    store.insert_segment().await?;
    store.insert_slab(slab.clone()).await?;
    store
        .operations()
        .insert_slab_trigger(
            slab.clone(),
            Trigger::new(key.clone(), time, TIMER_TYPE, Span::none()),
        )
        .await?;

    let (_stream, manager, assignment) =
        setup_timer_manager_with_store(store.clone(), ShutdownPhase::default(), &Telemetry::new())
            .await?;
    let clear = async {
        if replaces {
            let later = now.add_duration(CompactDuration::new(3_600))?;
            manager.clear_and_schedule(request(&key, later)).await
        } else {
            manager.unschedule_all(&key, TIMER_TYPE).await
        }
    };
    if ends {
        let (cleared, ()) = join!(clear, assignment.finish());
        ensure!(
            matches!(
                cleared,
                Err(TimerManagerError::Scheduler(TimerSchedulerError::Shutdown))
            ),
            "the partition ended, but the clear gave {cleared:?}"
        );
        return Ok(());
    }
    clear.await?;

    let rows: Vec<_> = store
        .get_slab_triggers_all_types(slab.id())
        .try_collect()
        .await?;
    ensure!(rows.is_empty(), "the clear left the slab rows {rows:?}");
    let entries = manager.snapshot().await?.active;
    ensure!(entries == 0, "memory still holds {entries} timers");
    Ok(())
}
