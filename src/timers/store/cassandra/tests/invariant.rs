//! The timer state invariant over random operation sequences.

use super::super::CassandraTriggerStore;
use super::super::TimerState;
use crate::Key;
use crate::cassandra::CassandraStore;
use crate::test_util::TEST_RUNTIME;
use crate::test_util::{integration_test_count, test_cassandra_config};
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::operations::TriggerOperations;
use crate::timers::store::tests::common::KEY_POOL;
use crate::timers::store::tests::prop_key_triggers::{KeyTriggerOperation, KeyTriggerTestInput};
use crate::timers::test_support::test_segment;
use crate::tracing::init_test_logging;
use color_eyre::Result;
use std::collections::HashMap;
use strum::VariantArray;

/// Property test verifying the timer state invariant:
///
/// - **1 timer** for a `(key, timer_type)` → state must be `Inline` holding it,
///   no clustering rows.
/// - **>1 timer** → state must be `Overflow`, all timers in clustering rows.
/// - **0 timers** → state must be `Absent`.
///
/// Applies a random sequence of operations then inspects every
/// `(key, timer_type)` combination against the reference model.
#[test]
fn test_prop_timer_state_invariant() {
    use quickcheck::{QuickCheck, TestResult};
    use tracing::Instrument;

    fn prop(input: KeyTriggerTestInput) -> TestResult {
        let runtime = &*TEST_RUNTIME;
        let span = tracing::Span::current();

        let slab_size = input.slab_size;
        let store = match runtime.block_on(
            async {
                let config = test_cassandra_config();
                let store = CassandraStore::new(&config).await?;
                let segment = test_segment("", slab_size);
                CassandraTriggerStore::with_store(store, &config.keyspace, segment).await
            }
            .instrument(span.clone()),
        ) {
            Ok(s) => s,
            Err(e) => return TestResult::error(format!("Failed to create store: {e:?}")),
        };

        match runtime
            .block_on(async { prop_timer_state_invariant(&store, input).await }.instrument(span))
        {
            Ok(()) => TestResult::passed(),
            Err(e) => TestResult::error(format!("{e:?}")),
        }
    }

    init_test_logging();
    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(prop as fn(KeyTriggerTestInput) -> TestResult);
}

/// Asserts `current_trigger` matches `expected_tags` for every entry on the
/// given `(key, timer_type)`. Used by the property test to catch any
/// write path that drops or rewrites a tag.
async fn verify_tags_for_key_type(
    store: &CassandraTriggerStore,
    expected_tags: &HashMap<(Key, TimerType, CompactDateTime), i32>,
    key: &Key,
    timer_type: TimerType,
) -> Result<()> {
    for ((k, tt, time), expected_tag) in expected_tags {
        if k != key || *tt != timer_type {
            continue;
        }
        let observed = store
            .current_trigger(key, *time, timer_type)
            .await?
            .map(|trigger| trigger.tag);
        assert_eq!(
            observed,
            Some(*expected_tag),
            "current_trigger mismatch: key={key:?} time={time:?} type={timer_type:?} expected \
             Some({expected_tag}) got {observed:?}",
        );
    }
    Ok(())
}

/// Applies a single property-test operation to `store`, updates
/// `expected_tags`, and re-verifies every known tag on the affected
/// `(key, timer_type)` pair after writes.
///
/// We snapshot the tag the store *actually* holds right after each write
/// (rather than the trigger's constructed tag) so the invariant pins
/// tag-stability between writes — catching any path that silently drops
/// or rewrites the tag of an unrelated, untouched timer (e.g. the OLD
/// inline timer during Inline→Overflow promotion). Recording the
/// trigger-constructed tag instead would over-specify against the
/// production contract: duplicate `(key, time, type)` writes are upserts, so
/// this records the replacement metadata chosen by the store.
async fn apply_op_and_verify_tags(
    store: &CassandraTriggerStore,
    op: &KeyTriggerOperation,
    expected_tags: &mut HashMap<(Key, TimerType, CompactDateTime), i32>,
) -> Result<()> {
    match op {
        KeyTriggerOperation::Insert { trigger } => {
            store.upsert_key_trigger(trigger.clone()).await?;
            snapshot_tag(
                store,
                expected_tags,
                &trigger.key,
                trigger.timer_type,
                trigger.time,
            )
            .await?;
            verify_tags_for_key_type(store, expected_tags, &trigger.key, trigger.timer_type)
                .await?;
        }
        KeyTriggerOperation::Delete {
            timer_type,
            key,
            time,
        } => {
            store.delete_key_trigger(*timer_type, key, *time).await?;
            expected_tags.remove(&(key.clone(), *timer_type, *time));
            verify_tags_for_key_type(store, expected_tags, key, *timer_type).await?;
        }
        KeyTriggerOperation::ClearByType { timer_type, key } => {
            store.clear_key_triggers(*timer_type, key).await?;
            expected_tags.retain(|(k, tt, _), _| !(k == key && *tt == *timer_type));
        }
        KeyTriggerOperation::ClearAllTypes { key } => {
            store.clear_key_triggers_all_types(key).await?;
            expected_tags.retain(|(k, ..), _| k != key);
        }
        KeyTriggerOperation::ClearAndSchedule { trigger } => {
            store.clear_and_schedule_key(trigger.clone()).await?;
            expected_tags.retain(|(k, tt, _), _| !(k == &trigger.key && *tt == trigger.timer_type));
            snapshot_tag(
                store,
                expected_tags,
                &trigger.key,
                trigger.timer_type,
                trigger.time,
            )
            .await?;
            verify_tags_for_key_type(store, expected_tags, &trigger.key, trigger.timer_type)
                .await?;
        }
        KeyTriggerOperation::GetTimes { .. }
        | KeyTriggerOperation::GetTriggers { .. }
        | KeyTriggerOperation::GetAllTypes { .. } => {}
    }
    Ok(())
}

/// Reads the store's current tag for `(key, timer_type, time)` and
/// records it in `expected_tags`. Used immediately after a write so the
/// invariant pins what the store actually has, not what the caller asked
/// for.
async fn snapshot_tag(
    store: &CassandraTriggerStore,
    expected_tags: &mut HashMap<(Key, TimerType, CompactDateTime), i32>,
    key: &Key,
    timer_type: TimerType,
    time: CompactDateTime,
) -> Result<()> {
    let tag = store
        .current_trigger(key, time, timer_type)
        .await?
        .map(|trigger| trigger.tag)
        .ok_or_else(|| {
            color_eyre::eyre::eyre!("current_trigger returned None right after write")
        })?;
    expected_tags.insert((key.clone(), timer_type, time), tag);
    Ok(())
}

/// Applies operations from [`KeyTriggerTestInput`] and verifies the
/// timer state invariant holds for every `(key, timer_type)`.
async fn prop_timer_state_invariant(
    store: &CassandraTriggerStore,
    input: KeyTriggerTestInput,
) -> Result<()> {
    use crate::timers::store::tests::prop_key_triggers::KeyTriggerModel;

    // Clean up before test
    for key_str in &KEY_POOL {
        let key = Key::from(*key_str);
        store.clear_key_triggers_all_types(&key).await?;
    }

    // Apply all operations to both model and store, verifying tags as we go.
    let mut model = KeyTriggerModel::new();
    let mut expected_tags: HashMap<(Key, TimerType, CompactDateTime), i32> = HashMap::new();
    for op in &input.operations {
        model.apply(op);
        apply_op_and_verify_tags(store, op, &mut expected_tags).await?;
    }

    // Verify timer state invariant for every (key, timer_type) against the
    // store's real partition (its own segment).
    for key in &model.all_keys() {
        for &timer_type in TimerType::VARIANTS {
            let expected_count = model.get_times(timer_type, key).len();
            let (handle, _) = store
                .resolve_state(&store.segment.id, key, timer_type)
                .await?;
            let timer_state = handle.lock().await.clone();

            match expected_count {
                0 => {
                    assert!(
                        matches!(timer_state, TimerState::Absent),
                        "Invariant violation: 0 timers for ({key}, {timer_type:?}) but state is \
                         {timer_state:?}"
                    );
                }
                1 => {
                    let expected_time = model.get_times(timer_type, key)[0];
                    assert!(
                        matches!(&timer_state, TimerState::Inline(t) if t.time == expected_time),
                        "Invariant violation: exactly 1 timer (time={expected_time:?}) for \
                         ({key}, {timer_type:?}) but state is {timer_state:?} — expected Inline"
                    );
                }
                n => {
                    assert!(
                        matches!(timer_state, TimerState::Overflow),
                        "Invariant violation: {n} timers for ({key}, {timer_type:?}) but state is \
                         {timer_state:?} — expected Overflow"
                    );
                }
            }
        }
    }

    Ok(())
}
