//! Set membership and stored keyset bytes match the model across commits and
//! recovery.

use super::*;
use crate::state::KeyQuery;
use crate::state::descriptor::{SetHandle, set_state};
use crate::test_util::TEST_RUNTIME;
use quickcheck_macros::quickcheck;
use std::collections::BTreeSet;

#[quickcheck]
fn prop_set_collection(trace: MapTrace, constraints: StreamConstraints) -> Result<bool> {
    TEST_RUNTIME.block_on(run_set_trace(trace, constraints, CommitMode::ReadCommitted))
}

#[quickcheck]
fn prop_set_collection_read_uncommitted(
    trace: MapTrace,
    constraints: StreamConstraints,
) -> Result<bool> {
    TEST_RUNTIME.block_on(run_set_trace(
        trace,
        constraints,
        CommitMode::ReadUncommitted,
    ))
}

async fn run_set_trace(
    trace: MapTrace,
    constraints: StreamConstraints,
    commit_mode: CommitMode,
) -> Result<bool> {
    // Include every trace key, one duplicate and one key outside the pool.
    let mut queries = [i64::MAX; KEY_POOL.len() + 2];
    queries[..KEY_POOL.len()].copy_from_slice(&KEY_POOL);
    queries[KEY_POOL.len()] = KEY_POOL[0];
    for keyset_limit in [0, 3, 8] {
        let passed = run_collection_trace(
            trace.clone(),
            set_state::<I64KeyCodec>("st"),
            "st",
            CollectionDef {
                commit_mode,
                keyset_limit,
                ..CollectionDef::new(None)
            },
            async |handle, op, model: &mut BTreeSet<i64>| {
                let outcome = match op {
                    MapOp::Set(key, _) => {
                        handle.insert(&key).await?;
                        model.insert(key);
                        OpOutcome::Continue
                    }
                    MapOp::Remove(key) => {
                        handle.remove(&key).await?;
                        model.remove(&key);
                        OpOutcome::Continue
                    }
                    MapOp::Get(key) => {
                        return Ok(mismatch_unless(
                            handle.contains(&key).await? == model.contains(&key),
                        ));
                    }
                    MapOp::IsEmpty => {
                        return Ok(mismatch_unless(
                            handle.is_empty().await? == model.is_empty(),
                        ));
                    }
                    MapOp::Clear => {
                        handle.clear().await?;
                        model.clear();
                        OpOutcome::Continue
                    }
                    MapOp::Commit => {
                        handle.commit().await?;
                        OpOutcome::Committed
                    }
                };
                assert_set(handle, model, constraints, &queries).await?;
                Ok(outcome)
            },
            async |handle, model, backing: &Backing<'_>| {
                assert_set(handle, model, constraints, &queries).await?;
                if keyset_limit == 8 {
                    let id = CollectionId::new(
                        backing.state_key.clone(),
                        StateType::Application,
                        StateName::try_new("st")?,
                    );
                    let store = MemoryCellStore::new(backing.cells.clone());
                    let stored = CellRead::<Values>::read(&store, &id, keyset_cell().as_ref())
                        .await?
                        .0
                        .into_inner();
                    let live: Vec<_> = model.iter().copied().collect();
                    assert!(
                        match stored {
                            Some(bytes) => bytes[..] == tracked_frame(&live)[..],
                            None => live.is_empty(),
                        },
                        "keyset bytes must equal committed membership"
                    );
                }
                Ok(true)
            },
        )
        .await?;
        if !passed {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Check duplicates and absent keys in batches that can span storage requests.
#[quickcheck]
fn prop_set_batch(input: MapGetManyInput, constraints: StreamConstraints) -> Result<()> {
    TEST_RUNTIME.block_on(assert_batch(&input, constraints))
}

async fn assert_batch(input: &MapGetManyInput, constraints: StreamConstraints) -> Result<()> {
    let cells = MemoryCells::new();
    let dedup = MemoryDeduplicationStore::default();
    let state_key = StateKey::new(Uuid::new_v4(), Arc::from("batch"));
    let descriptor = set_state::<I64KeyCodec>("st");
    let (registry, collection) =
        registry_and_ref(&descriptor, "st", &state_key, CollectionDef::new(None))?;
    let event = read_event(0);
    let session = make_session(&cells, &dedup, &registry, &state_key, event);
    let handle = descriptor.bind(&session)?;
    let mut model = BTreeSet::new();
    for &(member, _) in &input.entries {
        handle.insert(&member).await?;
        model.insert(member);
    }
    if input.commit {
        stage_and_promote(
            &session,
            &dedup,
            event_dedup(event),
            &cells,
            collection.id(),
        )
        .await?;
    }
    let read = make_session(&cells, &dedup, &registry, &state_key, read_event(1));
    let handle = if input.commit {
        descriptor.bind(&read)?
    } else {
        handle
    };
    assert_set(&handle, &model, constraints, &input.queries).await
}

async fn assert_set<S: StateSession>(
    handle: &SetHandle<S, I64KeyCodec>,
    model: &BTreeSet<i64>,
    constraints: StreamConstraints,
    queries: &[i64],
) -> Result<()> {
    for key in KEY_POOL {
        assert_eq!(handle.contains(&key).await?, model.contains(&key));
    }
    assert_eq!(handle.is_empty().await?, model.is_empty());
    assert_eq!(
        *handle.contains_many(queries).await?,
        queries
            .iter()
            .map(|key| model.contains(key))
            .collect::<Vec<_>>()
    );
    for dir in [Direction::Forward, Direction::Backward] {
        let mut expected: Vec<_> = model.iter().copied().collect();
        if dir == Direction::Backward {
            expected.reverse();
        }
        assert_eq!(
            drain(handle.keys().direction(dir).stream()).await?,
            expected
        );
        expected.retain(|key| constraints.contains(*key, dir));
        expected.truncate(constraints.limit.map_or(usize::MAX, NonZeroUsize::get));
        assert_eq!(
            drain(
                handle
                    .keys()
                    .with_query(constraints.apply(KeyQuery::new().direction(dir)))
                    .stream()
            )
            .await?,
            expected
        );
    }
    Ok(())
}
