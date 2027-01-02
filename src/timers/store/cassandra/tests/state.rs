//! The inline and overflow states of a key and timer type: their
//! transitions, their tags, and their reads.

use super::super::TimerState;
use super::{assert_key_reads, setup_test_store, setup_test_store_with_version};
use crate::Key;
use crate::test_util::sampled_remote_context;
use crate::timers::TimerType;
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use crate::timers::slab::Slab;
use crate::timers::store::SegmentVersion;
use crate::timers::store::operations::TriggerOperations;
use crate::tracing::init_test_logging;
use color_eyre::Result;
use futures::TryStreamExt;
use std::collections::HashMap;
use strum::VariantArray;
use uuid::Uuid;

/// Regression: `Inline→Overflow` promotion must preserve the old timer's
/// tag, and the tag must survive a subsequent `Overflow→Inline` demotion.
///
/// A transition from Inline to Overflow preserves each stored attempt identity.
#[tokio::test]
async fn test_promote_preserves_tag() -> Result<()> {
    use crate::timers::store::TriggerStore;
    use crate::timers::store::adapter::TableAdapter;
    init_test_logging();
    let (store, _segment_id) = setup_test_store("promote_tag").await?;
    let store = TableAdapter::new(store);

    let key: Key = format!("promote-tag-{}", Uuid::new_v4()).into();
    let tt = TimerType::Application;
    let t1 = CompactDateTime::from(1_000_000u32);
    let t2 = CompactDateTime::from(2_000_000u32);

    // First trigger lands Inline with random tag1.
    let trigger1 = Trigger::new(key.clone(), t1, tt, tracing::Span::current());
    let tag1 = trigger1.tag;
    store.add_trigger(trigger1).await?;
    assert_eq!(
        store
            .current_trigger(&key, t1, tt)
            .await?
            .map(|trigger| trigger.tag),
        Some(tag1),
        "tag1 must be queryable while Inline"
    );

    // Second trigger triggers Inline→Overflow promotion. The old (t1)
    // timer is moved into a clustering row; this is where the bug zeroed
    // the tag.
    let trigger2 = Trigger::new(key.clone(), t2, tt, tracing::Span::current());
    let tag2 = trigger2.tag;
    store.add_trigger(trigger2).await?;

    assert_eq!(
        store
            .current_trigger(&key, t1, tt)
            .await?
            .map(|trigger| trigger.tag),
        Some(tag1),
        "promotion must preserve tag1 in the clustering row"
    );
    assert_eq!(
        store
            .current_trigger(&key, t2, tt)
            .await?
            .map(|trigger| trigger.tag),
        Some(tag2),
        "new clustering row must carry tag2"
    );

    // Demoting back to Inline (delete t2) reads the t1 clustering row's
    // tag into Inline state. If promotion wrote 0 above, that 0 is now
    // permanently stamped into Inline.
    store.remove_trigger(&key, t2, tt).await?;
    assert_eq!(
        store
            .current_trigger(&key, t1, tt)
            .await?
            .map(|trigger| trigger.tag),
        Some(tag1),
        "demotion must round-trip tag1 from clustering row back to Inline state"
    );

    store.remove_trigger(&key, t1, tt).await?;
    Ok(())
}

/// Verifies `clear_key_triggers_all_types` clears both inline and
/// overflow states across different timer types simultaneously.
#[tokio::test]
async fn test_clear_all_types_clears_inline_and_overflow() -> Result<()> {
    init_test_logging();
    let (store, _) = setup_test_store_with_version("clear_all_types", SegmentVersion::V2).await?;

    let key: Key = format!("clear-all-{}", Uuid::new_v4()).into();
    let t1 = CompactDateTime::from(1_000_000u32);
    let t2 = CompactDateTime::from(2_000_000u32);

    // Set up: one inline Application timer, and two overflow DeferredMessage
    // timers.
    store
        .clear_and_schedule_key(
            Trigger::for_testing(key.clone(), t1, TimerType::Application),
            &mut Vec::new(),
        )
        .await?;
    store
        .clear_and_schedule_key(
            Trigger::for_testing(key.clone(), t1, TimerType::DeferredMessage),
            &mut Vec::new(),
        )
        .await?;
    store
        .upsert_key_trigger(Trigger::for_testing(
            key.clone(),
            t2,
            TimerType::DeferredMessage,
        ))
        .await?;

    // Verify setup.
    assert_key_reads(&store, TimerType::Application, &key, &[t1], "setup app").await?;
    assert_key_reads(
        &store,
        TimerType::DeferredMessage,
        &key,
        &[t1, t2],
        "setup dm",
    )
    .await?;

    // Clear all types.
    store.clear_key_triggers_all_types(&key).await?;

    // Verify all types are Absent with no data.
    for &variant in TimerType::VARIANTS {
        assert_eq!(
            store.state(&key, variant).await?,
            TimerState::Absent,
            "{variant:?} should be Absent"
        );
        assert_key_reads(&store, variant, &key, &[], &format!("{variant:?}")).await?;
    }

    store.delete_segment().await?;
    Ok(())
}

/// Checks the states of an inline timer, in this order: Absent, Inline, a
/// replacement Inline, Overflow after a promotion, and Inline again.
///
/// The writes without tombstones go through these states, and the state of
/// one timer type does not change the state of another.
#[tokio::test]
async fn test_inline_state_round_trip() -> Result<()> {
    init_test_logging();
    let (store, _) =
        setup_test_store_with_version("inline_state_round_trip", SegmentVersion::V1).await?;

    let key: Key = format!("inline-test-{}", Uuid::new_v4()).into();
    let t1 = CompactDateTime::from(1_000_000u32);
    let t2 = CompactDateTime::from(2_000_000u32);
    let t3 = CompactDateTime::from(3_000_000u32);
    let t4 = CompactDateTime::from(4_000_000u32);

    // Phase 1: with no data, the state is Absent.
    assert_eq!(
        store.state(&key, TimerType::Application).await?,
        TimerState::Absent,
        "phase 1: expected Absent"
    );

    // Phase 2: clear_and_schedule_key(t1) gives Inline(t1).
    let trigger1 = Trigger::for_testing(key.clone(), t1, TimerType::Application);
    store
        .clear_and_schedule_key(trigger1, &mut Vec::new())
        .await?;

    let state = store.state(&key, TimerType::Application).await?;
    assert!(
        matches!(&state, TimerState::Inline(t) if t.time == t1),
        "phase 2: expected Inline(t1), got {state:?}"
    );

    // Phase 3: clear_and_schedule_key(t2) gives Inline(t2). A change from
    // Inline to Inline writes no tombstone.
    let trigger2 = Trigger::for_testing(key.clone(), t2, TimerType::Application);
    store
        .clear_and_schedule_key(trigger2, &mut Vec::new())
        .await?;

    let state = store.state(&key, TimerType::Application).await?;
    assert!(
        matches!(&state, TimerState::Inline(t) if t.time == t2),
        "phase 3: expected Inline(t2), got {state:?}"
    );

    // Phase 4: upsert_key_trigger(t3) promotes the inline timer to clustering
    // rows, so the state becomes Overflow.
    let trigger3 = Trigger::for_testing(key.clone(), t3, TimerType::Application);
    store.upsert_key_trigger(trigger3).await?;

    assert_eq!(
        store.state(&key, TimerType::Application).await?,
        TimerState::Overflow,
        "phase 4: expected Overflow after promotion"
    );

    // Phase 5: clear_and_schedule_key(t4) on an overflow key gives Inline(t4)
    // again.
    let trigger4 = Trigger::for_testing(key.clone(), t4, TimerType::Application);
    store
        .clear_and_schedule_key(trigger4, &mut Vec::new())
        .await?;

    let state = store.state(&key, TimerType::Application).await?;
    assert!(
        matches!(&state, TimerState::Inline(t) if t.time == t4),
        "phase 5: expected Inline(t4), got {state:?}"
    );

    // Phase 6: Verify get_key_times returns exactly [t4].
    let times: Vec<CompactDateTime> = store
        .get_key_times(TimerType::Application, &key)
        .try_collect()
        .await?;
    assert_eq!(
        times,
        vec![t4],
        "phase 6: get_key_times should return exactly [t4]"
    );

    // Phase 7: the DeferredMessage state is still Absent, because each timer
    // type has its own state.
    assert_eq!(
        store.state(&key, TimerType::DeferredMessage).await?,
        TimerState::Absent,
        "phase 7: DeferredMessage state should be Absent"
    );

    // Phase 8: clear_key_triggers_all_types resets every timer type.
    store.clear_key_triggers_all_types(&key).await?;

    assert_eq!(
        store.state(&key, TimerType::Application).await?,
        TimerState::Absent,
        "phase 8: expected Absent after cleanup"
    );

    store.delete_segment().await?;

    Ok(())
}

/// Regression test: `current_trigger` must return the correct tag for Inline
/// timers. An Inline timer stores one trigger in the `state` static column.
///
/// The quickcheck property test found a defect. `upsert_key_trigger` stores
/// the trigger as Inline in the `state` column. `current_trigger` then
/// returned `None`, because it read only the clustering rows. This test checks
/// that `current_trigger` finds an Inline trigger.
#[tokio::test]
async fn test_current_trigger_inline_trigger() -> Result<()> {
    use crate::timers::store::TriggerStore;
    use crate::timers::store::adapter::TableAdapter;
    init_test_logging();
    let (store, _segment_id) = setup_test_store("current_trigger_inline").await?;
    let store = TableAdapter::new(store);

    let key: Key = format!("tag-inline-{}", Uuid::new_v4()).into();
    let time = CompactDateTime::from(1_500_000u32);
    let timer_type = TimerType::Application;
    let trigger = Trigger::new(key.clone(), time, timer_type, tracing::Span::current());
    let expected_tag = trigger.tag;

    // add_trigger produces an Inline state (first trigger for this key/type).
    store.add_trigger(trigger).await?;

    // current_trigger must return Some(expected_tag), not None.
    let actual_tag = store
        .current_trigger(&key, time, timer_type)
        .await?
        .map(|trigger| trigger.tag);
    assert_eq!(
        actual_tag,
        Some(expected_tag),
        "current_trigger must return the tag for an Inline trigger"
    );

    // A replacement writes its identity to both indexes.
    let new_tag = expected_tag.wrapping_add(1);
    store
        .add_trigger(Trigger::with_tag(
            key.clone(),
            time,
            timer_type,
            new_tag,
            tracing::Span::current(),
        ))
        .await?;
    let updated = store
        .current_trigger(&key, time, timer_type)
        .await?
        .map(|trigger| trigger.tag);
    assert_eq!(
        updated,
        Some(new_tag),
        "replacement must update the Inline trigger"
    );

    let all_type_triggers: Vec<Trigger> = store
        .operations()
        .get_key_triggers_all_types(&key)
        .try_collect()
        .await?;
    assert_eq!(all_type_triggers.len(), 1);
    assert_eq!(
        all_type_triggers[0].tag, new_tag,
        "get_key_triggers_all_types must preserve the stored Inline tag"
    );

    let slab_id = Slab::from_time(store.slab_size(), time).id();
    let slab_triggers: Vec<Trigger> = store
        .get_slab_triggers_all_types(slab_id)
        .try_collect()
        .await?;
    let slab_tag = slab_triggers
        .iter()
        .find(|t| t.key == key && t.time == time && t.timer_type == timer_type)
        .map(|t| t.tag);
    assert_eq!(
        slab_tag,
        Some(new_tag),
        "replacement must update the slab index"
    );

    store.remove_trigger(&key, time, timer_type).await?;
    Ok(())
}

#[tokio::test]
async fn scheduled_context_survives_persist_fetch_round_trip() -> Result<()> {
    use crate::timers::store::TriggerStore;
    use crate::timers::store::adapter::TableAdapter;
    use opentelemetry::trace::TraceContextExt as _;
    init_test_logging();
    let (store, _segment_id) = setup_test_store("context_round_trip").await?;
    let store = TableAdapter::new(store);

    let key: Key = format!("ctx-round-trip-{}", Uuid::new_v4()).into();
    let time = CompactDateTime::from(1_700_000u32);
    let timer_type = TimerType::Application;

    // Persist a trigger carrying a known scheduling context, then read it back.
    let scheduled = sampled_remote_context();
    let expected = scheduled.span().span_context().clone();
    store
        .add_trigger(Trigger::restored(
            key.clone(),
            time,
            timer_type,
            7,
            scheduled,
        ))
        .await?;

    let fetched: Vec<Trigger> = store
        .operations()
        .get_key_triggers_all_types(&key)
        .try_collect()
        .await?;
    assert_eq!(fetched.len(), 1, "exactly one trigger should be persisted");
    let restored = fetched[0].context().span().span_context().clone();
    assert_eq!(
        restored.trace_id(),
        expected.trace_id(),
        "the scheduled trace id must survive persist -> fetch -> Trigger::restored"
    );
    assert_eq!(
        restored.span_id(),
        expected.span_id(),
        "the scheduled span id must survive the round trip"
    );

    store.remove_trigger(&key, time, timer_type).await?;
    Ok(())
}

#[tokio::test]
async fn test_key_triggers_all_types_preserves_inline_tags() -> Result<()> {
    use crate::timers::store::TriggerStore;
    use crate::timers::store::adapter::TableAdapter;
    init_test_logging();
    let (store, _segment_id) = setup_test_store("all_types_inline_tags").await?;
    let store = TableAdapter::new(store);

    let key: Key = format!("all-types-inline-tags-{}", Uuid::new_v4()).into();
    let base_time = 1_600_000u32;
    let mut expected_tags = HashMap::new();

    for (idx, &timer_type) in TimerType::VARIANTS.iter().enumerate() {
        let idx_seconds = u32::try_from(idx)?;
        let time = CompactDateTime::from(base_time + idx_seconds);
        let trigger = Trigger::new(key.clone(), time, timer_type, tracing::Span::current());
        expected_tags.insert(timer_type, trigger.tag);
        store.add_trigger(trigger).await?;
    }

    let actual: Vec<Trigger> = store
        .operations()
        .get_key_triggers_all_types(&key)
        .try_collect()
        .await?;
    assert_eq!(
        actual.len(),
        expected_tags.len(),
        "get_key_triggers_all_types must return one inline trigger per timer type"
    );

    for trigger in &actual {
        assert_eq!(trigger.key, key);
        assert_eq!(
            expected_tags.get(&trigger.timer_type).copied(),
            Some(trigger.tag),
            "get_key_triggers_all_types must preserve inline tags"
        );
    }

    for trigger in actual {
        store
            .remove_trigger(&trigger.key, trigger.time, trigger.timer_type)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn query_rejects_missing_overflow_rows() -> Result<()> {
    use super::super::trigger_store::read::query_from;
    use super::super::{CassandraTriggerStoreError, query_times};

    let (store, segment) = setup_test_store("missing_overflow").await?;
    let key: Key = Uuid::new_v4().to_string().into();
    let kind = TimerType::Application;
    store
        .set_state_overflow(&segment, &key, kind, CompactDateTime::now()?)
        .await?;
    assert!(matches!(
        query_times(&store, kind, &key).await,
        Err(CassandraTriggerStoreError::EmptyOverflow)
    ));

    // A removal moved the survivor inline after the first index read.
    let time = CompactDateTime::now()?;
    store
        .clear_and_schedule_key(
            Trigger::for_testing(key.clone(), time, kind),
            &mut Vec::new(),
        )
        .await?;
    assert_eq!(
        query_from(&store, &key, kind, TimerState::Overflow).await?,
        [time]
    );
    Ok(())
}
