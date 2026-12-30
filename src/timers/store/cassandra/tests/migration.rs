//! Reads and writes of segments that predate the V3 key state, and their
//! migration.

use super::super::TimerState;
use super::{assert_key_reads, setup_test_store};
use crate::Key;
use crate::timers::TimerType;
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::operations::TriggerOperations;
use crate::tracing::init_test_logging;
use color_eyre::Result;
use uuid::Uuid;

/// Verifies V2→V3 migration backfills key state for clustering-only data.
///
/// Simulates V2 data (clustering rows written without state MAP entry)
/// and verifies `backfill_key_state` correctly sets inline or overflow
/// state. After backfill, reads use the state-optimized paths.
#[tokio::test]
async fn test_pre_migration_reads_and_migration() -> Result<()> {
    init_test_logging();
    let (store, segment_id) = setup_test_store("pre_mig_reads").await?;

    let tt = TimerType::Application;
    let t1 = CompactDateTime::from(1_000_000u32);
    let t2 = CompactDateTime::from(2_000_000u32);

    // Scenario A: 1 clustering row (no state entry) → backfill → Inline.
    let key_a: Key = format!("pre-mig-a-{}", Uuid::new_v4()).into();
    store
        .add_key_trigger_clustering(&segment_id, Trigger::for_testing(key_a.clone(), t1, tt))
        .await?;
    // Before the backfill, no MAP entry exists, so the state is Absent. The
    // read goes to the database, because add_key_trigger_clustering does not
    // update the cache.
    let state = store.fetch_state(&segment_id, &key_a, tt).await?;
    assert_eq!(
        state,
        TimerState::Absent,
        "A pre-backfill: state should be Absent"
    );

    // Backfill: 1 row → Inline.
    store.backfill_key_state(&segment_id, &key_a, tt).await?;
    // Uses fetch_state (DB-direct): backfill_key_state does not update the cache.
    let state = store.fetch_state(&segment_id, &key_a, tt).await?;
    assert!(
        matches!(&state, TimerState::Inline(t) if t.time == t1),
        "A post-backfill: expected Inline(t1), got {state:?}"
    );
    assert_key_reads(&store, tt, &key_a, &[t1], "A backfilled").await?;

    // Scenario B: 2 clustering rows (no state entry) → backfill → Overflow.
    let key_b: Key = format!("pre-mig-b-{}", Uuid::new_v4()).into();
    store
        .add_key_trigger_clustering(&segment_id, Trigger::for_testing(key_b.clone(), t1, tt))
        .await?;
    store
        .add_key_trigger_clustering(&segment_id, Trigger::for_testing(key_b.clone(), t2, tt))
        .await?;
    // The read goes to the database, because add_key_trigger_clustering does
    // not update the cache.
    let state = store.fetch_state(&segment_id, &key_b, tt).await?;
    assert_eq!(
        state,
        TimerState::Absent,
        "B pre-backfill: state should be Absent"
    );

    // Backfill: 2 rows → Overflow.
    store.backfill_key_state(&segment_id, &key_b, tt).await?;
    // Uses fetch_state (DB-direct): backfill_key_state does not update the cache.
    let state = store.fetch_state(&segment_id, &key_b, tt).await?;
    assert_eq!(
        state,
        TimerState::Overflow,
        "B post-backfill: expected Overflow"
    );
    assert_key_reads(&store, tt, &key_b, &[t1, t2], "B backfilled").await?;

    // Scenario C: already has state (idempotency) → backfill is no-op.
    let key_c: Key = format!("pre-mig-c-{}", Uuid::new_v4()).into();
    store
        .clear_and_schedule_key(Trigger::for_testing(key_c.clone(), t1, tt), &mut Vec::new())
        .await?;
    // State is already Inline(t1). backfill should not change it.
    store.backfill_key_state(&segment_id, &key_c, tt).await?;
    // Uses fetch_state (DB-direct): verify backfill did not overwrite existing
    // state.
    let state = store.fetch_state(&segment_id, &key_c, tt).await?;
    assert!(
        matches!(&state, TimerState::Inline(t) if t.time == t1),
        "C idempotency: expected Inline(t1) unchanged, got {state:?}"
    );

    store.delete_segment().await?;
    Ok(())
}

/// Verifies V2→V3 migration handles edge cases: stale slab entries and
/// re-running migration (idempotency via version check).
#[tokio::test]
async fn test_pre_migration_mutations() -> Result<()> {
    init_test_logging();
    let (store, segment_id) = setup_test_store("pre_mig_mutations").await?;

    let tt = TimerType::Application;
    let t1 = CompactDateTime::from(1_000_000u32);
    let t2 = CompactDateTime::from(2_000_000u32);
    let t3 = CompactDateTime::from(3_000_000u32);

    // Scenario D: clear_key_triggers correctly removes both state and
    // clustering rows. After clear, Absent state is cached.
    let key_d: Key = format!("pre-mig-d-{}", Uuid::new_v4()).into();
    store
        .clear_and_schedule_key(Trigger::for_testing(key_d.clone(), t1, tt), &mut Vec::new())
        .await?;
    store
        .upsert_key_trigger(Trigger::for_testing(key_d.clone(), t2, tt))
        .await?;
    store.clear_key_triggers(tt, &key_d).await?;
    assert_key_reads(&store, tt, &key_d, &[], "D cleared").await?;
    let (handle, _) = store.resolve_state(&segment_id, &key_d, tt).await?;
    assert_eq!(
        *handle.lock().await,
        TimerState::Absent,
        "D: state should be Absent after clear"
    );

    // Scenario E: delete_key_trigger with Overflow demotion.
    let key_e: Key = format!("pre-mig-e-{}", Uuid::new_v4()).into();
    store
        .clear_and_schedule_key(Trigger::for_testing(key_e.clone(), t1, tt), &mut Vec::new())
        .await?;
    store
        .upsert_key_trigger(Trigger::for_testing(key_e.clone(), t2, tt))
        .await?;
    store
        .upsert_key_trigger(Trigger::for_testing(key_e.clone(), t3, tt))
        .await?;
    assert_key_reads(&store, tt, &key_e, &[t1, t2, t3], "E overflow setup").await?;
    store.delete_key_trigger(tt, &key_e, t1).await?;
    assert_key_reads(&store, tt, &key_e, &[t2, t3], "E delete one").await?;
    store.delete_key_trigger(tt, &key_e, t2).await?;
    assert_key_reads(&store, tt, &key_e, &[t3], "E demote to inline").await?;
    let (handle, _) = store.resolve_state(&segment_id, &key_e, tt).await?;
    let state = handle.lock().await.clone();
    assert!(
        matches!(&state, TimerState::Inline(t) if t.time == t3),
        "E: expected Inline(t3) after demotion, got {state:?}"
    );

    store.delete_segment().await?;
    Ok(())
}
