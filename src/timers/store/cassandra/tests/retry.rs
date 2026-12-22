//! Interrupt each side of a retry move. Compare the slot and every wakeup
//! after two cold starts against the same history in both stores.

use super::setup_test_store_with_version;
use crate::Key;
use crate::consumer::middleware::defer::timer::store::Next;
use crate::consumer::middleware::defer::timer::store::cassandra::StoredSuccessor;
use crate::state::TimerEventRef;
use crate::state::marker::StageId;
use crate::test_util::{
    TEST_KEYSPACE, TEST_RUNTIME, integration_test_count, sampled_remote_context,
    test_cassandra_store,
};
use crate::timers::retry::{Authority, Completion, RetrySlot, RetryWrite};
use crate::timers::slab::Slab;
use crate::timers::store::adapter::TableAdapter;
use crate::timers::store::cassandra::state::{RawTimerState, StoredCompletion};
use crate::timers::store::cassandra::{CassandraTriggerStoreError, CassandraTriggerStoreProvider};
use crate::timers::store::memory::InMemoryTriggerStoreProvider;
use crate::timers::store::operations::TriggerOperations;
use crate::timers::store::{Segment, SegmentVersion, TriggerStore, TriggerStoreProvider};
use crate::timers::test_support::test_segment;
use crate::timers::{CompactDateTime, TimerType, Trigger};
use color_eyre::Report;
use color_eyre::eyre::{OptionExt, Result};
use futures::TryStreamExt;
use opentelemetry::trace::{SpanId, TraceContextExt, TraceId};
use quickcheck::QuickCheck;
use std::collections::HashMap;
use tokio::sync::OnceCell;
use uuid::Uuid;

const RETRY: TimerType = TimerType::DeferredTimer;
static CASSANDRA: OnceCell<CassandraTriggerStoreProvider> = OnceCell::const_new();

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    wakeups: Vec<(CompactDateTime, i32)>,
    completion: Option<(TimerEventRef, TimerEventRef, Authority)>,
    successor: Option<(i32, TraceId, SpanId)>,
}

/// Seed raw rows so that no writer or cache can validate the instruction
/// before the first read.
#[tokio::test]
async fn retry_slot_rejects_corrupt_completion() -> Result<()> {
    let (store, segment) =
        setup_test_store_with_version("corrupt-retry", SegmentVersion::V7).await?;
    let time = CompactDateTime::from(120_u32);
    let stage = Some(Uuid::new_v4());
    for (key, tag, stage_id, next) in [
        ("retained-kafka", 0_i32, None, None),
        ("retained-successor", 0_i32, stage, Some(0_i32)),
        ("reused-tag", 1_i32, stage, Some(-1_i32)),
    ] {
        let raw = RawTimerState {
            inline: Some(true),
            time: Some(time),
            tag: Some(tag),
            span: Some(HashMap::new()),
            completion: Some(StoredCompletion {
                retry_time: time,
                retry_tag: 0,
                original_time: time,
                original_tag: -1,
                stage_id,
                successor: next.map(|tag| StoredSuccessor {
                    tag,
                    span: HashMap::new(),
                }),
            }),
        };
        store
            .execute_unpaged_discard(
                &store.queries().set_state_inline,
                (120_i32, RETRY, &raw, segment, key),
            )
            .await?;
        let result = store.retry_slot(&Key::from(key)).await;
        assert!(
            matches!(result, Err(CassandraTriggerStoreError::InvalidRetry)),
            "expected an invalid retry for {key}, got {result:?}"
        );
    }
    store.delete_segment().await?;
    Ok(())
}

#[test]
fn prop_retry_slot_store_parity() {
    fn property(at: u32, tag: i32, next: i32, boundary: u8) -> Result<()> {
        TEST_RUNTIME.block_on(async {
            let cassandra = CASSANDRA
                .get_or_try_init(|| async {
                    let store = test_cassandra_store().await?.clone();
                    Ok::<_, Report>(
                        CassandraTriggerStoreProvider::with_store(store, TEST_KEYSPACE).await?,
                    )
                })
                .await?;
            let memory = InMemoryTriggerStoreProvider::new();
            let segment = test_segment("retry", 60_u32);
            let key = Key::from("deferred");
            let first =
                Trigger::restored(key, 120_u32.into(), RETRY, tag, sampled_remote_context());
            let next = if next == tag {
                next.wrapping_add(1)
            } else {
                next
            };
            let work = Completion {
                retry: TimerEventRef::new(RETRY, first.time, first.tag),
                original: TimerEventRef::new(TimerType::Application, at.into(), tag),
                authority: if boundary & 1 == 0 {
                    Authority::Kafka
                } else {
                    Authority::State(StageId::new())
                },
                successor: Some(Next {
                    tag: next,
                    context: sampled_remote_context(),
                }),
            };
            let expected = history(&memory, &segment, &first, &work, boundary).await?;
            let observed = history(cassandra, &segment, &first, &work, boundary).await?;
            assert_eq!(observed, expected, "the two stores disagree after the move");
            Ok(())
        })
    }
    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(property as fn(u32, i32, i32, u8) -> Result<()>);
}

async fn history<T: TriggerOperations, P: TriggerStoreProvider<Store = TableAdapter<T>>>(
    provider: &P,
    segment: &Segment,
    first: &Trigger,
    work: &Completion,
    boundary: u8,
) -> Result<Snapshot> {
    let key = &first.key;
    let store = provider.create_store(segment.clone());
    let original = RetrySlot {
        trigger: first.clone(),
        completion: None,
        expires: store.retry_expiry(first.time)?,
    };
    store
        .write_retry(&original, RetryWrite::Replace(None))
        .await?;
    let at = match boundary % 6 {
        0 => first.time,
        1 | 2 => 179_u32.into(),
        _ => 180_u32.into(),
    };
    let replacement = RetrySlot {
        trigger: Trigger::restored(
            key.clone(),
            at,
            RETRY,
            first.tag.wrapping_add(1),
            sampled_remote_context(),
        ),
        completion: Some(work.clone()),
        expires: store.retry_expiry(at)?,
    };
    let slab = Slab::from_time(segment.slab_size, at);

    // Recreate the durable state at each point where the process can stop.
    let (current, stale) = match boundary % 6 {
        0 | 1 | 3 => {
            store.operations().write_retry_slot(&replacement).await?;
            (&replacement, Some(first.time))
        }
        4 => {
            store
                .operations()
                .move_retry_slab(&replacement, slab, None)
                .await?;
            (&original, Some(at))
        }
        5 => {
            store.operations().write_retry_slot(&replacement).await?;
            store
                .operations()
                .move_retry_slab(&replacement, slab, None)
                .await?;
            (&replacement, Some(first.time))
        }
        _ => {
            store
                .write_retry(&replacement, RetryWrite::Replace(Some(first.time)))
                .await?;
            (&replacement, None)
        }
    };

    let store = provider.create_store(segment.clone());
    let saved = store
        .retry_slot(key)
        .await?
        .ok_or_eyre("missing retry slot")?;
    if let Some(time) = stale {
        store.write_retry(&saved, RetryWrite::Repair(time)).await?;
    }

    let store = provider.create_store(segment.clone());
    let slot = store
        .retry_slot(key)
        .await?
        .ok_or_eyre("repair lost the retry")?;
    let snapshot = check_repair(&store, &slot, current).await?;
    check_drain(&store, original, work, slot.trigger.time).await?;
    Ok(snapshot)
}

async fn check_repair<S: TriggerStore>(
    store: &S,
    slot: &RetrySlot,
    current: &RetrySlot,
) -> Result<Snapshot> {
    assert_eq!(
        slot.trigger.time, current.trigger.time,
        "repair changed the fire time"
    );
    assert_eq!(
        slot.trigger.tag, current.trigger.tag,
        "repair changed the retry tag"
    );
    assert!(
        slot.expires
            .epoch_seconds()
            .abs_diff(current.expires.epoch_seconds())
            <= 2,
        "repair changed the slot expiry"
    );
    let snapshot = inspect(store, slot).await?;
    assert_eq!(
        snapshot.wakeups,
        [(current.trigger.time, current.trigger.tag)],
        "repair must leave exactly the authoritative wakeup"
    );
    assert_eq!(
        snapshot.completion,
        current.completion.as_ref().map(identity),
        "repair changed the instruction"
    );
    assert_eq!(
        snapshot.successor,
        current.completion.as_ref().and_then(successor),
        "repair changed the successor"
    );

    Ok(snapshot)
}

async fn check_drain<S: TriggerStore>(
    store: &S,
    mut drain: RetrySlot,
    work: &Completion,
    from: CompactDateTime,
) -> Result<()> {
    // A new retry without an instruction must erase the previous one.
    let first = &drain.trigger;
    let key = &first.key;
    store
        .write_retry(&drain, RetryWrite::Replace(Some(from)))
        .await?;
    let fresh = store.retry_slot(key).await?.ok_or_eyre("no new retry")?;
    assert!(
        fresh.completion.is_none(),
        "the new retry inherited an old completion"
    );
    drain.completion = Some(Completion {
        authority: Authority::State(StageId::new()),
        successor: None,
        ..work.clone()
    });
    store.write_retry(&drain, RetryWrite::Keep).await?;
    let kept = store
        .retry_slot(key)
        .await?
        .ok_or_eyre("drain lost the retry")?;
    assert_eq!(
        kept.completion.as_ref().map(identity),
        drain.completion.as_ref().map(identity),
        "drain changed the stage"
    );
    assert_eq!(
        inspect(store, &kept).await?.wakeups,
        [(first.time, first.tag)],
        "drain moved the retry"
    );

    store.remove_retry(key, first.time).await?;
    assert!(store.retry_slot(key).await?.is_none(), "drain left a slot");
    assert!(
        inspect(store, &kept).await?.wakeups.is_empty(),
        "drain left a slab row"
    );
    Ok(())
}

fn identity(work: &Completion) -> (TimerEventRef, TimerEventRef, Authority) {
    (work.retry, work.original, work.authority)
}

fn successor(work: &Completion) -> Option<(i32, TraceId, SpanId)> {
    let next = work.successor.as_ref()?;
    let span = next.context.span();
    let context = span.span_context();
    Some((next.tag, context.trace_id(), context.span_id()))
}

async fn inspect<S: TriggerStore>(store: &S, slot: &RetrySlot) -> Result<Snapshot> {
    let rows = |slab| {
        store
            .get_slab_triggers_all_types(slab)
            .map_ok(|trigger| (trigger.time, trigger.tag))
            .try_collect::<Vec<_>>()
    };
    let (mut wakeups, later) = tokio::try_join!(rows(2), rows(3))?;
    wakeups.extend(later);
    Ok(Snapshot {
        wakeups,
        completion: slot.completion.as_ref().map(identity),
        successor: slot.completion.as_ref().and_then(successor),
    })
}
