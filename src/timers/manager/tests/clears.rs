//! What a clear costs, and what it deletes while the first slab load fails.

use crate::Key;
use crate::consumer::Uncommitted;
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
use color_eyre::eyre::{OptionExt, Result, ensure};
use futures::{TryStreamExt, pin_mut};
use quickcheck::QuickCheck;
use std::iter::repeat_n;
use tokio::join;
use tokio::runtime::Builder;
use tracing::Span;

const TIMER_TYPE: TimerType = TimerType::Application;

fn request(key: &Key, time: CompactDateTime) -> TimerRequest {
    TimerRequest::new(key.clone(), time, TIMER_TYPE, Span::none())
}

/// `clear_and_schedule` is the most frequent timer operation, so this test
/// fixes the exact store operations of the call and of the commit after it. The
/// call writes the two new rows, and deletes one slab row for each other timer.
/// It reads nothing and deletes no key row. The commit of a delivery deletes
/// one slab row, also after a later schedule of another time. It deletes
/// nothing when the call scheduled the firing time again.
#[tokio::test(start_paused = true)]
async fn clear_and_schedule_uses_the_fewest_operations() -> Result<()> {
    for others in 0..4_usize {
        for (fires, same, second) in [
            (false, false, false),
            (true, false, false),
            (true, false, true),
            (true, true, false),
        ] {
            check_operations(others, fires, same, second).await?;
        }
    }
    Ok(())
}

/// Checks a `clear_and_schedule` on a key with `others` timers that wait. If
/// it `fires`, a delivery of the key runs, and the call schedules the `same`
/// time or a new one. A `second` schedule can follow before the commit.
async fn check_operations(others: usize, fires: bool, same: bool, second: bool) -> Result<()> {
    let store = Recorded::store(test_segment("cost", 300_u32), 0);
    let past = own_past_slabs(&store).await?;
    let (stream, manager, _shutdown) =
        setup_timer_manager_with_store(store.clone(), ShutdownPhase::default(), &Telemetry::new())
            .await?;
    pin_mut!(stream);
    let key = Key::from("cost");
    let later = |minutes: usize| -> Result<_> {
        let seconds = 3_600 + 60 * u32::try_from(minutes)?;
        Ok(CompactDateTime::now()?.add_duration(CompactDuration::new(seconds))?)
    };
    let firing = if fires {
        manager.schedule(request(&key, past)).await?;
        let firing = next_pending(&mut stream).await?.fire().await;
        Some(firing.ok_or_eyre("the timer did not fire")?)
    } else {
        None
    };
    for other in 0..others {
        manager.schedule(request(&key, later(other)?)).await?;
    }
    store.operations().take();

    let time = if same { past } else { later(10)? };
    manager.clear_and_schedule(request(&key, time)).await?;
    let calls = store.operations().take();
    let expected: Vec<_> = ["clear_and_schedule_key"]
        .into_iter()
        .chain(repeat_n("delete_slab_trigger", others))
        .chain(["insert_slab_trigger"])
        .collect();
    ensure!(
        calls == expected,
        "with {others} others, the call ran {calls:?}"
    );

    if second {
        manager.schedule(request(&key, later(11)?)).await?;
        store.operations().take();
    }
    if let Some(firing) = firing {
        firing.commit().await;
        let calls = store.operations().take();
        let expected = Vec::from_iter((!same).then_some("delete_slab_trigger"));
        ensure!(calls == expected, "the commit ran {calls:?}");
    }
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
