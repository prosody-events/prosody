//! An old delivery can commit after its retry moves to another slab.
//! The new attempt must still fire, even when both names share a time.

use super::{SLAB_SECONDS, seeded_store, wait_and_fire};
use crate::Key;
use crate::consumer::Uncommitted;
use crate::consumer::partition::ShutdownPhase;
use crate::state::TimerEventRef;
use crate::state::marker::StageId;
use crate::telemetry::Telemetry;
use crate::timers::duration::CompactDuration;
use crate::timers::retry::{Authority, Completion, RetrySlot};
use crate::timers::slab::Slab;
use crate::timers::store::operations::TriggerOperations;
use crate::timers::test_support::setup_timer_manager_with_store;
use crate::timers::{TimerRequest, TimerType, Trigger};
use color_eyre::eyre::{OptionExt, Result};
use futures::pin_mut;
use quickcheck::QuickCheck;
use tokio::runtime::Builder;
use tracing::Span;

#[test]
fn prop_retry_slot_retirement() {
    fn property(tag: i32, offset: u8) -> Result<()> {
        Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(history(tag, offset))
    }
    QuickCheck::new().quickcheck(property as fn(i32, u8) -> Result<()>);
}

async fn history(tag: i32, offset: u8) -> Result<()> {
    let (store, now) = seeded_store(true).await?;
    let (stream, manager, _shutdown) =
        setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new()).await?;
    pin_mut!(stream);
    let key = Key::from("retry");
    let retry = TimerType::DeferredTimer;
    let size = CompactDuration::new(SLAB_SECONDS);
    let id = Slab::from_time(size, now).id();
    let first = Slab::new(id - 2, size).range().start;
    let same = first.add_duration(CompactDuration::new(
        1 + u32::from(offset) % (SLAB_SECONDS - 1),
    ))?;
    let other = first.add_duration(size)?;
    let trigger = Trigger::with_tag(key.clone(), first, retry, tag, Span::none());
    let mut slot = manager.0.install_retry(trigger, None, None).await?;

    for time in [first, same, other] {
        let (stale, guard) = wait_and_fire(&mut stream, "stale wakeup").await?;
        assert_eq!(
            (stale.time, stale.tag),
            (slot.trigger.time, slot.trigger.tag),
            "unexpected stale wakeup"
        );

        // Only the key write completed. The stale wakeup must restore the slab.
        let current = RetrySlot {
            trigger: Trigger::with_tag(
                key.clone(),
                time,
                retry,
                stale.tag.wrapping_add(1),
                Span::none(),
            ),
            completion: None,
            expires: slot.expires,
        };
        manager
            .store()
            .operations()
            .write_retry_slot(&current)
            .await?;
        manager.repair_retry(&stale, &current).await?;
        guard.commit().await;
        let stored = manager
            .retry_slot(&key)
            .await?
            .ok_or_eyre("the old commit deleted the repair")?;
        assert_eq!(
            stored.trigger.tag, current.trigger.tag,
            "repair lost its durable tag"
        );
        let (repaired, guard) = wait_and_fire(&mut stream, "repaired retry").await?;
        assert_eq!(
            (repaired.time, repaired.tag),
            (time, current.trigger.tag),
            "the old commit lost the repair"
        );

        // A transient rejection takes the ordinary framework path.
        manager
            .clear_and_schedule(TimerRequest::new(key.clone(), first, retry, Span::none()))
            .await?;
        guard.commit().await;
        slot = manager
            .retry_slot(&key)
            .await?
            .ok_or_eyre("the old commit deleted the new retry")?;
        assert_eq!(slot.trigger.time, first, "wrong backoff");
        assert_ne!(
            slot.trigger.tag, repaired.tag,
            "the next retry reused the fired tag"
        );
    }

    let (last, guard) = wait_and_fire(&mut stream, "final retry").await?;
    let fired = TimerEventRef::new(retry, last.time, last.tag);
    let work = Completion {
        retry: fired,
        original: TimerEventRef::new(TimerType::Application, same, tag),
        authority: Authority::State(StageId::new()),
        successor: None,
    };
    manager.keep_retry(&slot, work, slot.expires).await?;
    guard.commit().await;
    assert!(
        manager.retry_slot(&key).await?.is_none(),
        "the drain left a retry"
    );

    manager.replace_retry(&key, None, other, None).await?;
    let saved = manager
        .retry_slot(&key)
        .await?
        .ok_or_eyre("no retry for admission")?;
    manager
        .retire_retry(&key, TimerEventRef::new(retry, other, saved.trigger.tag))
        .await?;
    assert!(
        manager.retry_slot(&key).await?.is_none(),
        "admission left a retry"
    );
    Ok(())
}
